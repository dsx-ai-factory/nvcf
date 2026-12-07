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
// GPU member did work. The agent measures that where the connections it
// already samples can tell (engineReach), and records it; it does not gate
// on it (docs/design/NAMESPACE-CAPTURE-V2.md, "Verify").
//
// The models path is the protocol's, /v1/models. A frontend configured to
// serve it elsewhere (an engine's own setting, such as Dynamo's
// DYN_HTTP_SVC_MODELS_PATH) is not read: that would be one engine's knob
// in nvsnap. Such an edge answers 404 there and is verified by readiness.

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

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

var (
	// verifyModelsTimeout bounds one GET /v1/models; verifyRequestTimeout
	// one completion. A restored engine is warm (weights loaded, graphs
	// captured): a 16-token completion takes well under a second, a batch
	// of them a few. 30 s covers a first request that sets up what the
	// engine sets up lazily (KV transfer connections), and keeps the
	// attempts past the deadline short (restoreServing).
	verifyModelsTimeout  = 10 * time.Second
	verifyRequestTimeout = 30 * time.Second
	// verifyBackoff is the first wait between attempts, doubled up to
	// verifyBackoffMax.
	verifyBackoff    = 2 * time.Second
	verifyBackoffMax = 20 * time.Second
	// verifyDialTimeout bounds a dial from a pod's network namespace
	// before the agent's own network is tried.
	verifyDialTimeout = 5 * time.Second
)

const (
	// verifyMaxTokens keeps each completion short: it proves tokens come
	// out, not the model's quality.
	verifyMaxTokens = 16
	// verifyBatchMax bounds the completions sent through one edge pod in
	// one attempt: the batch, and the batches sent on to reach every
	// engine (engineReach).
	verifyBatchMax = 256
	// verifyModelsMax bounds the models a first request is sent to.
	verifyModelsMax = 32
	// verifyBodyMax is the most of a response read; verifyReasonBody the
	// most of it quoted in a failure.
	verifyBodyMax    = 1 << 20
	verifyReasonBody = 200
)

// apiPorts are the ports pod p may serve an HTTP API on, in order: its
// containers' HTTP probe ports (readiness, startup, liveness, and those of
// the probes a restore placeholder lost,
// webhook.CRIURestoreProbePortsAnnotation), then their TCP probe ports,
// then their declared TCP ports. A named port is resolved against its
// container's ports; a probe of another host, an HTTPS probe or a port
// that does not resolve is left out.
func apiPorts(p *corev1.Pod) []int {
	ports, _ := apiPortsProbed(p)
	return ports
}

// apiPortsProbed is apiPorts, and how many of them, first, a probe names
// (the rest are only declared).
func apiPortsProbed(p *corev1.Pod) ([]int, int) {
	var out []int
	seen := map[int]bool{}
	add := func(port int) {
		if port > 0 && !seen[port] {
			seen[port] = true
			out = append(out, port)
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
	stripped := func(kind string) {
		for _, e := range strings.Split(p.Annotations[webhook.CRIURestoreProbePortsAnnotation], ",") {
			if k, v, ok := strings.Cut(e, ":"); ok && k == kind {
				n, _ := strconv.Atoi(v)
				add(n)
			}
		}
	}
	for i := range p.Spec.Containers {
		c := &p.Spec.Containers[i]
		for _, pr := range []*corev1.Probe{c.ReadinessProbe, c.StartupProbe, c.LivenessProbe} {
			if pr != nil && pr.HTTPGet != nil && pr.HTTPGet.Host == "" && pr.HTTPGet.Scheme != corev1.URISchemeHTTPS {
				add(resolve(c, pr.HTTPGet.Port))
			}
		}
	}
	stripped("http")
	for i := range p.Spec.Containers {
		c := &p.Spec.Containers[i]
		for _, pr := range []*corev1.Probe{c.ReadinessProbe, c.StartupProbe, c.LivenessProbe} {
			if pr != nil && pr.TCPSocket != nil && pr.TCPSocket.Host == "" {
				add(resolve(c, pr.TCPSocket.Port))
			}
		}
	}
	stripped("tcp")
	probed := len(out)
	for i := range p.Spec.Containers {
		for _, cp := range p.Spec.Containers[i].Ports {
			if cp.Protocol == "" || cp.Protocol == corev1.ProtocolTCP {
				add(int(cp.ContainerPort))
			}
		}
	}
	return out, probed
}

// edgeVerdict is what one edge pod showed.
type edgeVerdict int

const (
	edgeServed edgeVerdict = iota // listed a model and answered the batch
	edgeNoAPI                     // a definite HTTP answer that it speaks no OpenAI-compatible API
	edgeAuth                      // the API asks for credentials (401, 403)
	edgeNoGen                     // the API lists models, none of which generates (embedding, reranker)
	edgeBusy                      // Ready but saturated: 429, 503, or no answer within the timeout
	edgeDown                      // the connection refused or reset
	edgeFailed                    // has not served (yet), definitely: a 5xx but 503, no model listed, no text
)

// Reasons a restore is verified by readiness alone (the verified
// outcome's reason).
const (
	readinessNoAPI = "readiness-only"
	readinessAuth  = "auth"
	readinessNoGen = "no-generating-model"
	// readinessBusy: every attempt that did not serve found the edge busy
	// (429, 503, a request past its timeout) while its pods stayed Ready.
	// Under customer load that is a full queue, not a failed restore.
	readinessBusy = "busy"
)

// edgeUse is how an edge pod that served is asked again: its base URL, its
// client, and the endpoint of each model that generated.
type edgeUse struct {
	pod      string
	base     string
	hc       *http.Client
	release  func()
	models   []string
	endpoint map[string]string
	skipped  []string // models listed that did not generate on their first request, and why
}

// servingCheck is one attempt's result over every edge pod.
type servingCheck struct {
	served   []edgeUse
	readyOn  map[string][]string // readiness-only reason -> edge pods
	failure  string              // the first edge pod that definitely has not served, and why
	busy     string              // the first edge pod that was busy, and why
	requests int                 // completions sent
}

// release releases the clients of the edge pods that served.
func (s servingCheck) release() {
	for _, u := range s.served {
		if u.release != nil {
			u.release()
		}
	}
}

// verifyBatch is the number of completions sent through each edge pod:
// twice the GPU members, so that a router spreading by load or by prefix
// sends some to each, within verifyBatchMax.
func verifyBatch(gpuMembers int) int {
	return min(max(2*gpuMembers, 2), verifyBatchMax)
}

// edgeClient returns the HTTP client edge pod p is asked by, and its
// release.
type edgeClient func(p *corev1.Pod) (*http.Client, func())

// checkServing sends one attempt's requests through every edge pod;
// restored tells the pods the restore made. The clients of the pods that
// served stay open for more batches; the caller releases them
// (servingCheck.release).
func checkServing(ctx context.Context, clients edgeClient, edge []*corev1.Pod, batch int, restored func(*corev1.Pod) bool, known bool) servingCheck {
	out := servingCheck{readyOn: map[string][]string{}}
	for _, p := range edge {
		hc, release := clients(p)
		v, why, use, n := checkEdgePod(ctx, hc, p, batch, restored != nil && restored(p), known)
		out.requests += n
		switch v {
		case edgeServed:
			use.hc, use.release = hc, release
			out.served = append(out.served, use)
			continue
		case edgeNoAPI:
			out.readyOn[readinessNoAPI] = append(out.readyOn[readinessNoAPI], p.Name)
		case edgeAuth:
			out.readyOn[readinessAuth] = append(out.readyOn[readinessAuth], p.Name)
		case edgeNoGen:
			out.readyOn[readinessNoGen] = append(out.readyOn[readinessNoGen], p.Name)
		case edgeBusy:
			if out.busy == "" {
				out.busy = why
			}
		case edgeFailed:
			if out.failure == "" {
				out.failure = why
			}
		}
		release()
	}
	return out
}

// checkEdgePod finds the port pod p serves the OpenAI-compatible API on
// and sends the batch through it. It returns the completions it sent. A
// connection refused or reset is a failure from a pod the restore made
// (restored), and busy from one it did not (a frontend restarting). With
// the edge unknown (known false: every restored pod is asked), one on a
// port no probe names is no API there: a side channel the pod declares,
// not an HTTP API.
func checkEdgePod(ctx context.Context, hc *http.Client, p *corev1.Pod, batch int, restored, known bool) (edgeVerdict, string, edgeUse, int) {
	ports, probed := apiPortsProbed(p)
	if len(ports) == 0 {
		return edgeNoAPI, "", edgeUse{}, 0
	}
	ip := p.Status.PodIP
	if ip == "" {
		return edgeFailed, fmt.Sprintf("edge pod %s has no pod IP", p.Name), edgeUse{}, 0
	}
	var empty, auth, failed, busy string
	for i, port := range ports {
		base := "http://" + net.JoinHostPort(ip, strconv.Itoa(port))
		models, v, why := listModels(ctx, hc, base)
		if v == edgeDown {
			switch {
			case !known && i >= probed:
				v = edgeNoAPI
			case restored:
				v = edgeFailed
			default:
				v = edgeBusy
			}
		}
		switch v {
		case edgeServed:
			if len(models) > 0 {
				use, v, why, n := completeBatch(ctx, hc, base, models, batch)
				use.pod = p.Name
				if why != "" {
					why = fmt.Sprintf("edge pod %s (port %d): %s", p.Name, port, why)
				}
				return v, why, use, n
			}
			if empty == "" {
				empty = fmt.Sprintf("edge pod %s lists no model (port %d, GET /v1/models: %s)", p.Name, port, why)
			}
		case edgeAuth:
			if auth == "" {
				auth = fmt.Sprintf("edge pod %s (port %d): %s", p.Name, port, why)
			}
		case edgeFailed:
			if failed == "" {
				failed = fmt.Sprintf("edge pod %s (port %d): %s", p.Name, port, why)
			}
		case edgeBusy:
			if busy == "" {
				busy = fmt.Sprintf("edge pod %s (port %d): %s", p.Name, port, why)
			}
		}
	}
	switch {
	case empty != "":
		return edgeFailed, empty, edgeUse{}, 0
	case auth != "":
		return edgeAuth, auth, edgeUse{}, 0
	case failed != "":
		return edgeFailed, failed, edgeUse{}, 0
	case busy != "":
		return edgeBusy, busy, edgeUse{}, 0
	}
	return edgeNoAPI, "", edgeUse{}, 0
}

// listModels reads GET /v1/models at base: the model IDs (edgeServed,
// maybe none, with the body quoted in why). Only a definite HTTP answer
// says the port speaks no API (edgeNoAPI): 400, 404, 405 or 501, a body
// that is not a model list, or a reply that is not HTTP. 401 or 403 is edgeAuth. 429,
// 503 or no answer within the timeout is edgeBusy (a hung server does not
// pass as one without an API); a connection refused or reset is edgeDown;
// any other answer is edgeFailed.
func listModels(ctx context.Context, hc *http.Client, base string) ([]string, edgeVerdict, string) {
	ctx, cancel := context.WithTimeout(ctx, verifyModelsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/models", nil)
	if err != nil {
		return nil, edgeNoAPI, ""
	}
	resp, err := hc.Do(req)
	if err != nil {
		if strings.Contains(err.Error(), "malformed HTTP") {
			return nil, edgeNoAPI, ""
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, edgeBusy, fmt.Sprintf("GET /v1/models: no answer within %s", verifyModelsTimeout)
		}
		return nil, edgeDown, "GET /v1/models: " + err.Error()
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, verifyBodyMax))
	_ = resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed ||
		resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotImplemented:
		// No route for the path, or a server that does not implement it.
		return nil, edgeNoAPI, ""
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return nil, edgeAuth, fmt.Sprintf("GET /v1/models: HTTP %d: %s", resp.StatusCode, quote(body))
	case busyStatus(resp.StatusCode):
		return nil, edgeBusy, fmt.Sprintf("GET /v1/models: HTTP %d: %s", resp.StatusCode, quote(body))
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

// answer classes a completion's outcome.
type answer int

const (
	answerOK     answer = iota // HTTP 200 with generated text
	answerClient               // 400, 404, 405, 422: the request does not fit this endpoint or model
	answerAuth                 // 401, 403
	answerBusy                 // 429, 503, or no answer within the timeout: a full queue
	answerFailed               // a 5xx but 503, any other status, a broken connection, or 200 without text
)

// busyStatus reports an HTTP status that says the server is saturated,
// not broken: 429 or 503.
func busyStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable
}

// completeBatch sends batch completions through base. Each listed model
// (up to verifyModelsMax) is first asked once, by chat and, on a client
// error only, by plain completions: a model both refuse as a client error
// does not generate (an embedding or reranking model). The rest of the
// batch goes concurrently, distinct prompts, over the models that
// generated; a model that failed or was busy on its first request is left
// out (edgeUse.skipped, logged), as long as one generates. It returns
// edgeServed with how to ask again, edgeNoGen when no listed model
// generates, edgeAuth, edgeBusy when only a saturated edge kept it from
// serving, or edgeFailed with why; and the completions it sent.
func completeBatch(ctx context.Context, hc *http.Client, base string, models []string, batch int) (edgeUse, edgeVerdict, string, int) {
	if len(models) > verifyModelsMax {
		models = models[:verifyModelsMax]
	}
	type first struct {
		endpoint string
		a        answer
		why      string
	}
	firsts := make([]first, len(models))
	var wg sync.WaitGroup
	for i, m := range models {
		wg.Add(1)
		go func(i int, m string) {
			defer wg.Done()
			endpoint := "/v1/chat/completions"
			a, why := completeOne(ctx, hc, base, endpoint, m, i)
			if a == answerClient {
				a2, why2 := completeOne(ctx, hc, base, "/v1/completions", m, i)
				if a2 == answerClient {
					why = why + "; " + why2
				} else {
					a, why, endpoint = a2, why2, "/v1/completions"
				}
			}
			firsts[i] = first{endpoint, a, why}
		}(i, m)
	}
	wg.Wait()
	use := edgeUse{base: base, endpoint: map[string]string{}}
	auth, busy, failed := "", "", ""
	for i, f := range firsts {
		switch f.a {
		case answerOK:
			use.models = append(use.models, models[i])
			use.endpoint[models[i]] = f.endpoint
		case answerFailed:
			if failed == "" {
				failed = f.why
			}
			use.skipped = append(use.skipped, f.why)
		case answerBusy:
			busy = f.why
			use.skipped = append(use.skipped, f.why)
		case answerAuth:
			auth = f.why
		}
	}
	switch {
	case len(use.models) > 0:
	case failed != "":
		return use, edgeFailed, failed, len(models)
	case busy != "":
		return use, edgeBusy, busy, len(models)
	case auth != "":
		return use, edgeAuth, auth, len(models)
	default:
		return use, edgeNoGen, "", len(models)
	}
	n := max(batch-len(use.models), 0)
	if why, busy := sendBatch(ctx, hc, use, len(models), n); why != "" {
		if busy {
			return use, edgeBusy, why, len(models) + n
		}
		return use, edgeFailed, why, len(models) + n
	}
	return use, edgeServed, "", len(models) + n
}

// sendBatch sends n more completions through use, concurrently, numbered
// from offset on; "" when each generated text, else why, busy when every
// request that did not was busy (answerBusy).
func sendBatch(ctx context.Context, hc *http.Client, use edgeUse, offset, n int) (string, bool) {
	errs := make([]string, n)
	busy := make([]bool, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			m := use.models[i%len(use.models)]
			if a, why := completeOne(ctx, hc, use.base, use.endpoint[m], m, offset+i); a != answerOK {
				errs[i], busy[i] = why, a == answerBusy
			}
		}(i)
	}
	wg.Wait()
	failed, first, allBusy := 0, "", true
	for i, e := range errs {
		if e == "" {
			continue
		}
		if failed++; first == "" || (allBusy && !busy[i]) {
			first = e // a definite failure named over a busy one
		}
		allBusy = allBusy && busy[i]
	}
	if failed > 0 {
		return fmt.Sprintf("%d of %d requests failed; first: %s", failed, n, first), allBusy
	}
	return "", false
}

// verifyPrompt is request i's prompt. The part that differs comes first,
// so that no two prompts share a prefix a KV-aware router would route by.
func verifyPrompt(i int) string {
	return fmt.Sprintf("%d. Write one short sentence about the number %d.", i+1, 7*(i+1))
}

// completeOne sends completion i of model to endpoint at base.
func completeOne(ctx context.Context, hc *http.Client, base, endpoint, model string, i int) (answer, string) {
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
		return answerFailed, fmt.Sprintf("POST %s: %v", endpoint, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return answerBusy, fmt.Sprintf("POST %s (model %s): no answer within %s", endpoint, model, verifyRequestTimeout)
		}
		return answerFailed, fmt.Sprintf("POST %s (model %s): %v", endpoint, model, err)
	}
	out, _ := io.ReadAll(io.LimitReader(resp.Body, verifyBodyMax))
	_ = resp.Body.Close()
	why := fmt.Sprintf("POST %s (model %s): HTTP %d: %s", endpoint, model, resp.StatusCode, quote(out))
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusUnprocessableEntity:
		return answerClient, why
	case http.StatusUnauthorized, http.StatusForbidden:
		return answerAuth, why
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return answerBusy, why
	default:
		return answerFailed, why
	}
	if !generated(out) {
		return answerFailed, fmt.Sprintf("POST %s (model %s): HTTP 200 with no generated text: %s", endpoint, model, quote(out))
	}
	return answerOK, ""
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

// heldDialer dials from a network namespace whose handle is released only
// once no dial runs in it: the HTTP transport may still be dialing after
// the request that asked for the connection gave up.
type heldDialer struct {
	dial    func(context.Context, string, string) (net.Conn, error)
	release func()
	mu      sync.Mutex
	closed  bool
	running sync.WaitGroup
}

func (h *heldDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, errors.New("the network namespace is released")
	}
	h.running.Add(1)
	h.mu.Unlock()
	defer h.running.Done()
	ctx, cancel := context.WithTimeout(ctx, verifyDialTimeout)
	defer cancel()
	return h.dial(ctx, network, addr)
}

// close waits for the dials running in the namespace, then releases it.
func (h *heldDialer) close() {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.running.Wait()
	h.release()
}

// netnsThenHost dials from the namespace held by h, and from the agent's
// own network when that fails (the dial timed out, or the namespace is
// gone).
func netnsThenHost(h *heldDialer) func(context.Context, string, string) (net.Conn, error) {
	host := &net.Dialer{Timeout: verifyDialTimeout}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := h.DialContext(ctx, network, addr)
		if err == nil || ctx.Err() != nil {
			return conn, err
		}
		return host.DialContext(ctx, network, addr)
	}
}

// engineReach is what the connections nvsnap samples show of the GPU
// members during the requests: reached (an inbound connection from a pod
// of the namespace carried data between two samples), or unknown (its
// connections could not be sampled).
type engineReach struct {
	total, reached, unknown int
}

func (r engineReach) String() string {
	s := fmt.Sprintf("%d/%d", r.reached, r.total)
	if r.unknown > 0 {
		s += fmt.Sprintf(" (%d unknown)", r.unknown)
	}
	return s
}

// reachedBetween reports whether, between samples before and after, a
// connection into the pod from one of peers (pod IPs of the namespace)
// carried data: new and with bytes received or queued, or with more bytes
// received than before.
func reachedBetween(before, after []nscapture.Conn, peers map[string]bool) bool {
	prev := map[string]uint64{}
	for _, c := range before {
		prev[c.Local+"|"+c.Remote] = c.BytesReceived
	}
	for _, c := range after {
		if !c.Inbound {
			continue
		}
		host, _, err := net.SplitHostPort(c.Remote)
		if err != nil || !peers[host] {
			continue
		}
		was, seen := prev[c.Local+"|"+c.Remote]
		if c.RecvQ > 0 || (seen && c.BytesReceived > was) || (!seen && c.BytesReceived > 0) {
			return true
		}
	}
	return false
}
