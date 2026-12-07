// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// A restore serves when its namespace answers real requests: through every
// edge pod of the namespace (the pods traffic enters by,
// nscapture.Config.Edge), GET /v1/models lists a model and a batch of
// completions returns generated text. The OpenAI-compatible HTTP API is a
// protocol many engines and frontends speak, not an engine, so nothing
// here knows which engine runs behind it.
//
// What it proves: each completion went through the whole path a customer
// request takes, frontend, router and the engines that produce tokens
// (prefill and decode, when disaggregated). What it does not: that every
// GPU member did work. A router may send the whole batch to some replicas
// and none to others; the batch (twice the GPU members, distinct prompts)
// makes that unlikely, not impossible. nvsnap has no generic per-member
// evidence of work (docs/design/NAMESPACE-CAPTURE-V2.md, "Verify").

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

var (
	// verifyModelsTimeout bounds one GET /v1/models; verifyRequestTimeout
	// one completion. A restored engine is warm (weights loaded, graphs
	// captured): a 16-token completion takes well under a second, a batch
	// of them a few. A minute covers a first request that sets up what
	// the engine sets up lazily (KV transfer connections) without letting
	// a hung engine hold an attempt for its whole step timeout.
	verifyModelsTimeout  = 10 * time.Second
	verifyRequestTimeout = 60 * time.Second
	// verifyBackoff is the first wait between attempts, doubled up to
	// verifyBackoffMax.
	verifyBackoff    = 2 * time.Second
	verifyBackoffMax = 20 * time.Second
)

const (
	// verifyMaxTokens keeps each completion short: it proves tokens come
	// out, not the model's quality.
	verifyMaxTokens = 16
	// verifyBatchMax bounds the batch: twice the GPU members, up to this
	// many concurrent requests per edge pod.
	verifyBatchMax = 256
	// verifyBodyMax is the most of a response read; verifyReasonBody the
	// most of it quoted in a failure.
	verifyBodyMax    = 1 << 20
	verifyReasonBody = 200
)

// portKind is where a candidate API port of a pod came from.
type portKind int

const (
	portHTTPProbe portKind = iota // an HTTP GET probe: the pod serves HTTP there
	portOther                     // a TCP probe, or a declared container port
)

type apiPort struct {
	port int
	kind portKind
}

// apiPorts are the ports pod p may serve an HTTP API on, in order: its
// containers' HTTP readiness, startup and liveness probe ports, then
// their TCP probe ports, then their declared TCP ports. A named port is
// resolved against its container's ports; a probe of another host, an
// HTTPS probe or a port that does not resolve is left out.
func apiPorts(p *corev1.Pod) []apiPort {
	var out []apiPort
	seen := map[int]bool{}
	add := func(port int, kind portKind) {
		if port > 0 && !seen[port] {
			seen[port] = true
			out = append(out, apiPort{port, kind})
		}
	}
	resolve := func(c *corev1.Container, port intstr.IntOrString) int {
		if port.Type == intstr.Int {
			return int(port.IntVal)
		}
		for _, cp := range c.Ports {
			if cp.Name == port.StrVal {
				return int(cp.ContainerPort)
			}
		}
		return 0
	}
	for i := range p.Spec.Containers {
		c := &p.Spec.Containers[i]
		for _, pr := range []*corev1.Probe{c.ReadinessProbe, c.StartupProbe, c.LivenessProbe} {
			if pr != nil && pr.HTTPGet != nil && pr.HTTPGet.Host == "" && pr.HTTPGet.Scheme != corev1.URISchemeHTTPS {
				add(resolve(c, pr.HTTPGet.Port), portHTTPProbe)
			}
		}
	}
	for i := range p.Spec.Containers {
		c := &p.Spec.Containers[i]
		for _, pr := range []*corev1.Probe{c.ReadinessProbe, c.StartupProbe, c.LivenessProbe} {
			if pr != nil && pr.TCPSocket != nil && pr.TCPSocket.Host == "" {
				add(resolve(c, pr.TCPSocket.Port), portOther)
			}
		}
	}
	for i := range p.Spec.Containers {
		for _, cp := range p.Spec.Containers[i].Ports {
			if cp.Protocol == "" || cp.Protocol == corev1.ProtocolTCP {
				add(int(cp.ContainerPort), portOther)
			}
		}
	}
	return out
}

// edgeVerdict is what one edge pod showed.
type edgeVerdict int

const (
	edgeServed edgeVerdict = iota // listed a model and answered the batch
	edgeNoAPI                     // speaks no OpenAI-compatible API on any port
	edgeFailed                    // has the API and has not served (yet)
)

// servingCheck is one attempt's result over every edge pod.
type servingCheck struct {
	served, noAPI []string // edge pods, by name
	failure       string   // the first edge pod that has not served, and why
}

// verifyBatch is the number of completions sent through each edge pod:
// twice the GPU members, so that a router spreading by load or by prefix
// sends some to each, within verifyBatchMax.
func verifyBatch(gpuMembers int) int {
	return min(max(2*gpuMembers, 2), verifyBatchMax)
}

// checkServing sends one attempt's requests through every edge pod.
func checkServing(ctx context.Context, hc *http.Client, edge []*corev1.Pod, batch int) servingCheck {
	var out servingCheck
	for _, p := range edge {
		v, why := checkEdgePod(ctx, hc, p, batch)
		switch v {
		case edgeServed:
			out.served = append(out.served, p.Name)
		case edgeNoAPI:
			out.noAPI = append(out.noAPI, p.Name)
		case edgeFailed:
			if out.failure == "" {
				out.failure = why
			}
		}
	}
	return out
}

// checkEdgePod finds the port pod p serves the OpenAI-compatible API on
// and sends the batch through it.
func checkEdgePod(ctx context.Context, hc *http.Client, p *corev1.Pod, batch int) (edgeVerdict, string) {
	ports := apiPorts(p)
	if len(ports) == 0 {
		return edgeNoAPI, ""
	}
	ip := p.Status.PodIP
	if ip == "" {
		return edgeFailed, fmt.Sprintf("edge pod %s has no pod IP", p.Name)
	}
	var empty, failed string
	for _, ap := range ports {
		base := "http://" + net.JoinHostPort(ip, strconv.Itoa(ap.port))
		models, v, why := listModels(ctx, hc, base, ap.kind)
		switch {
		case v == edgeFailed && empty == "" && failed == "":
			failed = fmt.Sprintf("edge pod %s: %s", p.Name, why)
		case v != edgeServed:
		case len(models) == 0:
			if empty == "" {
				empty = fmt.Sprintf("edge pod %s lists no model (port %d, GET /v1/models: %s)", p.Name, ap.port, why)
			}
		default:
			if why := completeBatch(ctx, hc, base, models, batch); why != "" {
				return edgeFailed, fmt.Sprintf("edge pod %s (port %d): %s", p.Name, ap.port, why)
			}
			return edgeServed, ""
		}
	}
	switch {
	case empty != "":
		return edgeFailed, empty
	case failed != "":
		return edgeFailed, failed
	}
	return edgeNoAPI, ""
}

// listModels reads GET /v1/models at base: the model IDs (edgeServed,
// maybe none, with the body quoted in why); edgeNoAPI when the port does
// not speak the API (404 or 405, a body that is not a model list, not
// HTTP, or, on a port no HTTP probe names, no answer at all); edgeFailed
// otherwise (another status, or no answer on an HTTP probe's port).
func listModels(ctx context.Context, hc *http.Client, base string, kind portKind) ([]string, edgeVerdict, string) {
	ctx, cancel := context.WithTimeout(ctx, verifyModelsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/models", nil)
	if err != nil {
		return nil, edgeNoAPI, ""
	}
	resp, err := hc.Do(req)
	if err != nil {
		if strings.Contains(err.Error(), "malformed HTTP") || kind != portHTTPProbe {
			return nil, edgeNoAPI, ""
		}
		return nil, edgeFailed, "GET /v1/models: " + err.Error()
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, verifyBodyMax))
	_ = resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
		return nil, edgeNoAPI, ""
	case resp.StatusCode != http.StatusOK:
		return nil, edgeFailed, fmt.Sprintf("GET /v1/models: HTTP %d: %s", resp.StatusCode, quote(body))
	}
	var list struct {
		Data *[]struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &list) != nil || list.Data == nil {
		return nil, edgeNoAPI, ""
	}
	var ids []string
	for _, m := range *list.Data {
		if m.ID != "" {
			ids = append(ids, m.ID)
		}
	}
	return ids, edgeServed, quote(body)
}

// completeBatch sends batch completions through base, spread over models,
// concurrently, with distinct prompts; "" when each returned HTTP 200 with
// generated text. The first goes alone and picks the endpoint: chat, or
// plain completions for a server or model without chat.
func completeBatch(ctx context.Context, hc *http.Client, base string, models []string, batch int) string {
	endpoint := "/v1/chat/completions"
	if why := completeOne(ctx, hc, base, endpoint, models[0], 0); why != "" {
		endpoint = "/v1/completions"
		if why2 := completeOne(ctx, hc, base, endpoint, models[0], 0); why2 != "" {
			return why + "; " + why2
		}
	}
	errs := make([]string, batch)
	var wg sync.WaitGroup
	for i := 1; i < batch; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = completeOne(ctx, hc, base, endpoint, models[i%len(models)], i)
		}(i)
	}
	wg.Wait()
	failed, first := 0, ""
	for _, e := range errs {
		if e != "" {
			if failed++; first == "" {
				first = e
			}
		}
	}
	if failed > 0 {
		return fmt.Sprintf("%d of %d requests failed; first: %s", failed, batch, first)
	}
	return ""
}

// verifyPrompt is request i's prompt. The part that differs comes first,
// so that no two prompts share a prefix a KV-aware router would route by.
func verifyPrompt(i int) string {
	return fmt.Sprintf("%d. Write one short sentence about the number %d.", i+1, 7*(i+1))
}

// completeOne sends completion i of model to endpoint at base; "" when it
// returned HTTP 200 with generated text.
func completeOne(ctx context.Context, hc *http.Client, base, endpoint, model string, i int) string {
	ctx, cancel := context.WithTimeout(ctx, verifyRequestTimeout)
	defer cancel()
	body := map[string]any{"model": model, "max_tokens": verifyMaxTokens, "stream": false}
	if endpoint == "/v1/chat/completions" {
		body["messages"] = []map[string]string{{"role": "user", "content": verifyPrompt(i)}}
	} else {
		body["prompt"] = verifyPrompt(i)
	}
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+endpoint, bytes.NewReader(b))
	if err != nil {
		return fmt.Sprintf("POST %s: %v", endpoint, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fmt.Sprintf("POST %s (model %s): no answer within %s", endpoint, model, verifyRequestTimeout)
		}
		return fmt.Sprintf("POST %s (model %s): %v", endpoint, model, err)
	}
	out, _ := io.ReadAll(io.LimitReader(resp.Body, verifyBodyMax))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Sprintf("POST %s (model %s): HTTP %d: %s", endpoint, model, resp.StatusCode, quote(out))
	}
	if !generated(out) {
		return fmt.Sprintf("POST %s (model %s): HTTP 200 with no generated text: %s", endpoint, model, quote(out))
	}
	return ""
}

// generated reports whether a completion response carries generated
// text: a choice's message content (or, from a reasoning model, its
// reasoning, where short answers end up), or its text.
func generated(body []byte) bool {
	var r struct {
		Choices []struct {
			Text    string `json:"text"`
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				Reasoning        string `json:"reasoning"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(body, &r) != nil {
		return false
	}
	for _, c := range r.Choices {
		if c.Text != "" || c.Message.Content != "" || c.Message.ReasoningContent != "" || c.Message.Reasoning != "" {
			return true
		}
	}
	return false
}

// quote is body for a failure reason: trimmed, at most verifyReasonBody
// bytes.
func quote(body []byte) string {
	s := strings.TrimSpace(string(body))
	if len(s) > verifyReasonBody {
		s = s[:verifyReasonBody] + "..."
	}
	if s == "" {
		return "(empty body)"
	}
	return s
}
