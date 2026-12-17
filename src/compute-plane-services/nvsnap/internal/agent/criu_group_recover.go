// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// An agent that stops during an instance capture (a rollout sends it
// SIGTERM) takes the GPU suspend it was running with it: the instance's
// ranks may be left suspended, holding no GPU memory and serving nothing,
// while their pods read Ready. An agent that starts and finds a capture
// in progress with a rank on its node was part of it: it fails the capture
// and deletes the instance's pods, so their controllers replace them.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/report"
)

const (
	captureMembersKey = "captureMembers"
	captureCleanupKey = "captureCleanup"
)

// pendingCaptureCleanup distinguishes a failed capture with unfinished
// UID cleanup from a failed capture that another bundle can replace.
func pendingCaptureCleanup(d map[string]string) bool {
	return d["state"] == criuGroupStateFailed && d[nsClaimKey] != "" && d[captureCleanupKey] == d[nsClaimKey]
}

// captureMember is the original pod, even when another pod has taken
// its place by the time a restarted agent reads the claim.
type captureMember struct {
	Name string
	UID  types.UID
	Node string
}

// claimCapture writes the recovery identities in the claim itself,
// before either capture path can stop any process.
func (c *criuAutoRestorer) claimCapture(ctx context.Context, key string, drv int, members []*corev1.Pod, replaceIf ...func(map[string]string) bool) (*corev1.ConfigMap, error) {
	if len(members) == 0 {
		return nil, errors.New("no capture members")
	}
	ids := make([]captureMember, len(members))
	for i, p := range members {
		ids[i] = captureMember{Name: p.Name, UID: p.UID, Node: p.Spec.NodeName}
	}
	b, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	return c.takeGroupRecord(ctx, key, drv, members[0], len(members), func(d, _ map[string]string) { d[captureMembersKey] = string(b) }, replaceIf...)
}

func (c *criuAutoRestorer) recoverInterruptedCaptures(ctx context.Context, started time.Time) {
	a := c.a
	var cms *corev1.ConfigMapList
	// The records must be read, however long the API server takes to answer.
	if err := retryUntil(ctx, recoverRetry.first, recoverRetry.max, recoverRetry.total, func() (bool, error) {
		var err error
		cms, err = a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/managed-by=nvsnap"})
		if err != nil {
			a.log.WithError(err).Warn("CRIU group capture: cannot list the group records to recover interrupted captures yet; retrying")
		}
		return err == nil, err
	}); err != nil {
		return
	}
	for _, cm := range cms.Items {
		key, ok := strings.CutPrefix(cm.Name, criuGroupConfigMapPrefix)
		claim, raw := cm.Data[nsClaimKey], cm.Data[captureMembersKey]
		if !ok || claim == "" || raw == "" || (cm.Data["state"] != criuGroupStateCapturing && !pendingCaptureCleanup(cm.Data)) {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, cm.Data["startedAt"])
		if err != nil || !at.Before(started) {
			continue
		}
		ns, _, ok := strings.Cut(cm.Data["source"], "/")
		var members []captureMember
		if !ok || ns == "" || json.Unmarshal([]byte(raw), &members) != nil {
			continue
		}
		here := false
		for _, m := range members {
			if m.Node != "" && m.Node == a.config.NodeName && m.UID != "" {
				here = true
				break
			}
		}
		if !here {
			continue
		}
		log := a.log.WithFields(logrus.Fields{"criuGroup": key, "pod": cm.Data["source"]})
		// Persist the pending cleanup with the failure. A second restart
		// after a partial deletion can finish this exact claim.
		same := func(d map[string]string) bool {
			return d[nsClaimKey] == claim && d[captureMembersKey] == raw && d["source"] == cm.Data["source"]
		}
		cleanup := false
		if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
			cleanup = same(d) && (d["state"] == criuGroupStateCapturing || pendingCaptureCleanup(d))
			if !cleanup || pendingCaptureCleanup(d) {
				return false
			}
			d["state"] = criuGroupStateFailed
			d[captureCleanupKey] = claim
			setFailure(d, "reason", report.Join(codeCaptureAbandoned.Safe(), report.Msg("the capturing agent restarted during the capture")))
			return true
		}); err != nil {
			log.WithError(err).Warn("CRIU group capture: cannot fail the interrupted capture's record")
			continue
		}
		if !cleanup {
			continue
		}
		log.Error("CRIU group capture was interrupted by this agent's restart; replacing its original members")
		done := true
		for _, m := range members {
			if m.UID == "" || m.Name == "" {
				continue
			}
			if err := a.replaceCaptureMember(ctx, ns, m); err != nil {
				done = false
				log.WithError(err).WithField("rank", m.Name).Error("cannot replace an interrupted capture member")
			}
		}
		if done {
			if err := c.updateGroupRecord(ctx, key, func(d map[string]string) bool {
				if !same(d) || !pendingCaptureCleanup(d) {
					return false
				}
				delete(d, captureCleanupKey)
				delete(d, captureMembersKey)
				return true
			}); err != nil {
				log.WithError(err).Warn("CRIU group capture: cannot clear the recovery marker")
			}
		}
	}
}

// A replacement never inherits its predecessor's cleanup. Check both
// at read time and in the delete precondition.
func (a *Agent) replaceCaptureMember(ctx context.Context, ns string, m captureMember) error {
	b := deleteRetryBounds()
	ctx, cancel := context.WithTimeout(ctx, b.total)
	defer cancel()
	var p *corev1.Pod
	var getErr error
	if err := retryUntil(ctx, b.first, b.max, b.total, func() (bool, error) {
		p, getErr = a.kubeClient.CoreV1().Pods(ns).Get(ctx, m.Name, metav1.GetOptions{})
		return getErr == nil || !retriableAPIError(getErr), getErr
	}); err != nil {
		return err
	}
	// retryUntil returns nil for a terminal read as well as success.
	if apierrors.IsNotFound(getErr) {
		return nil
	}
	if getErr != nil {
		return getErr
	}
	if p.UID != m.UID || p.DeletionTimestamp != nil {
		return nil
	}
	return a.deletePodRetrying(ctx, ns, m.Name, m.UID)
}
