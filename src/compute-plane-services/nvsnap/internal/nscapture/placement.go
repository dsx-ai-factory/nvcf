// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// AgentPlacement is a CaptureEngine that tells the nodes the node agent
// runs on: its DaemonSet's placement (node selector, affinity and
// tolerations), read from the node's labels and taints, never from
// whether an agent pod is there now. Every agent answers the same for a
// node, so every agent picks the same leader (leaderNode). An engine
// without it places an agent on every node.
type AgentPlacement interface {
	AgentPlaced(ctx context.Context, node string) (bool, error)
}

// placement answers AgentPlacement for an attempt, each node read once.
type placement struct {
	ctx  context.Context
	eng  AgentPlacement
	seen map[string]bool
}

func (c *Capturer) placement(ctx context.Context) *placement {
	eng, _ := c.Engine.(AgentPlacement)
	return &placement{ctx: ctx, eng: eng, seen: map[string]bool{}}
}

func (p *placement) placed(node string) (bool, error) {
	if p.eng == nil {
		return true, nil
	}
	if v, ok := p.seen[node]; ok {
		return v, nil
	}
	v, err := p.eng.AgentPlaced(p.ctx, node)
	if err != nil {
		return false, fmt.Errorf("whether an nvsnap agent runs on node %s: %w", node, err)
	}
	p.seen[node] = v
	return v, nil
}

// leaderNode is the node whose agent decides a namespace of members (slot
// order): that of the first member on a node the agent runs on. A member
// on a node outside the placement has no agent to decide, and is passed
// over: were it first, nothing would ever decide the namespace, and its
// held edge would stay held. A member not scheduled yet before the first
// placed one leaves the choice open (""), as before: nothing is decided
// until it is, so the leader does not move once chosen.
func leaderNode(p *placement, members []*corev1.Pod) (string, error) {
	for _, m := range members {
		if m.Spec.NodeName == "" {
			return "", nil
		}
		ok, err := p.placed(m.Spec.NodeName)
		if err != nil {
			return "", err
		}
		if ok {
			return m.Spec.NodeName, nil
		}
	}
	return "", nil
}

// offPlacement names a member on a node outside the agent's placement
// ("" for none): no agent can capture it, and none will come, so the
// namespace is refused (ReasonNoNodeAgent) before the warm wait, not held
// for a capture that cannot happen.
func offPlacement(p *placement, members []*corev1.Pod) (string, error) {
	for _, m := range members {
		if m.Spec.NodeName == "" {
			continue
		}
		ok, err := p.placed(m.Spec.NodeName)
		if err != nil {
			return "", err
		}
		if !ok {
			return fmt.Sprintf("member %s runs on node %s, where no nvsnap agent runs", m.Name, m.Spec.NodeName), nil
		}
	}
	return "", nil
}
