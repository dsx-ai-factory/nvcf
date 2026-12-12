// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/tracing"
)

// A restore marker is node-local: only a rank's own node's agent knows
// whether the rank's earlier restore did not finish. A group restore's
// leader asks each other rank's node (GET /v1/restore/unsettled/{pod-uid})
// before it writes any rank's registration or claims its identity.

// restoreUnsettledTimeout bounds one question to a peer agent. A peer that
// does not answer in time is asked again on the leader's next event.
const restoreUnsettledTimeout = 10 * time.Second

// restoreUnsettledHandler answers GET /v1/restore/unsettled/{pod-uid}:
// whether a marker on this node leaves the pod's restore unsettled
// (restoreUnsettled).
func (a *Agent) restoreUnsettledHandler(w http.ResponseWriter, r *http.Request) {
	uid := mux.Vars(r)["pod-uid"]
	log := a.log.WithFields(logrus.Fields{"op": "restore-unsettled", "podUID": uid, "node": a.config.NodeName, "remote": r.RemoteAddr})
	if err := validPathSegment("pod-uid", uid); err != nil {
		log.WithFields(logrus.Fields{"result": "error", "reason": err.Error()}).Warn("restore-unsettled query refused")
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	unsettled := a.restoreUnsettled(types.UID(uid))
	if unsettled {
		log.WithFields(logrus.Fields{"result": "unsettled", "reason": "a restore marker on this node names the pod and is not done"}).Warn("restore-unsettled query answered")
	} else {
		log.WithField("result", "settled").Info("restore-unsettled query answered")
	}
	respondJSON(w, http.StatusOK, map[string]bool{"unsettled": unsettled})
}

// getRestoreUnsettled asks the agent at base whether pod uid's restore is
// unsettled on its node. Any answer but a well-formed 200 is an error:
// the caller does not take silence for settled.
func getRestoreUnsettled(ctx context.Context, client *http.Client, base, uid string) (unsettled bool, err error) {
	ctx, span := tracing.Tracer().Start(ctx, "restore.unsettled_query", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("nvsnap.pod_uid", uid), attribute.String("nvsnap.peer", base)))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		} else {
			span.SetAttributes(attribute.Bool("nvsnap.unsettled", unsettled))
		}
		span.End()
	}()
	ctx, cancel := context.WithTimeout(ctx, restoreUnsettledTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/restore/unsettled/"+url.PathEscape(uid), http.NoBody)
	if err != nil {
		return false, err
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return false, err
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var v struct {
		Unsettled *bool `json:"unsettled"`
	}
	if err := json.Unmarshal(b, &v); err != nil || v.Unsettled == nil {
		return false, fmt.Errorf("unreadable answer %q", strings.TrimSpace(string(b)))
	}
	return *v.Unsettled, nil
}

// remoteRestoreUnsettled asks node's agent whether pod uid's restore is
// unsettled there; a hook for tests.
var remoteRestoreUnsettled = func(ctx context.Context, a *Agent, node, uid string) (bool, error) {
	base, err := a.peerAgentURL(ctx, node)
	if err != nil {
		return false, err
	}
	return getRestoreUnsettled(ctx, fabricHTTPClient, base, uid)
}

// rankRestoreUnsettled reports whether rank p's earlier restore is
// unsettled: by this node's markers, and, for a rank on another node, by
// that node's agent.
func (a *Agent) rankRestoreUnsettled(ctx context.Context, p *corev1.Pod) (bool, error) {
	if a.restoreUnsettled(p.UID) {
		return true, nil
	}
	if p.Spec.NodeName == "" || p.Spec.NodeName == a.config.NodeName {
		return false, nil
	}
	return remoteRestoreUnsettled(ctx, a, p.Spec.NodeName, string(p.UID))
}

// peerAgentAnswerWindow is how long a group restore waits for a rank's
// node's agent that does not answer (unreachable, or an older agent
// without the endpoint) before it refuses the restore: about an agent
// restart (image pull, start, ready). Past it the instance starts cold, as
// it would without the check, rather than hold GPU placeholders idle
// through a long rollout.
var peerAgentAnswerWindow = 3 * time.Minute

// errPeerAgentUnanswered is a group restore refused because a rank's
// node's agent did not answer for peerAgentAnswerWindow: a node refusal
// (recordFailure), not a stall.
var errPeerAgentUnanswered = errors.New("a rank's node's agent did not answer whether its earlier restore finished")

// unansweredKey keys the first time a rank's node's agent did not answer.
func unansweredKey(uid types.UID) string { return "unanswered/" + string(uid) }
