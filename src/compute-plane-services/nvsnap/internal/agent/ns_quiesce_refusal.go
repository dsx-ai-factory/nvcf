// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

// Refusals at the quiesce (docs/design/NAMESPACE-CAPTURE-V2.md, "Refusals
// at the quiesce"). The shim refuses some quiesces by name, for what the
// workload's code holds, before anything is frozen; nvsnap-gpu-suspend
// prints the reply as "pid=<n> quiesce: err <why>" and resumes every
// process. A reply in structuralQuiesceReplies is a property of the image
// and its configuration: the same pod set refuses again on every
// instance. Every other reply (busy, a failed read, the memory guard, one
// this agent does not know) is transient: a reworded reply costs at most
// the configuration's attempts, never a refusal for good.

// quiesceReply is a process's refusal at the quiesce: the reply, up to the
// clause the agent adds after it (a count, the next failure line, the
// command) or the end of the line.
var quiesceReply = regexp.MustCompile(`pid=\d+ quiesce: err (.*?)(?: \(\d+ times\))?(?: \(command:| \| |\n|$)`)

// structuralQuiesceReplies are the shim's quiesce refusals that name what
// the workload's code holds (TestStructuralQuiesceRepliesAreTheShims pins
// each to a reply in the shim's sources).
var structuralQuiesceReplies = []*regexp.Regexp{
	// UCX used in a way the release does not handle: a library calling a
	// UCX entry the shim does not wrap (Open MPI's UCX PML), a context,
	// worker or mapping made with options it does not keep. Not "this
	// process's epoll sets cannot be read": a read that failed.
	regexp.MustCompile(`^UCX cannot be released: (?:.+ calls \S+, which this library does not handle|a UCX (?:context|worker) |UCX memory was mapped )`),
	regexp.MustCompile(`^UCX's GPU-device API is in use`),
	// NCCL GIN (GDAKI), RMA, a GIN or RMA plugin whose contexts are not counted,
	// DEVX objects of NCCL or of another library, NIC doorbells mapped
	// for the GPU, a net plugin's RDMA.
	regexp.MustCompile(`^NCCL (?:GIN|RMA) is in use`),
	regexp.MustCompile(`^NCCL (?:GIN|RMA) plugin .+ is loaded and its contexts are not counted`),
	regexp.MustCompile(`^DEVX objects made through dlsym are not all counted`),
	regexp.MustCompile(`^NCCL net plugin .+ holds RDMA`),
	regexp.MustCompile(`^\d+ DEVX object\(s\) made by .+ are live`),
	regexp.MustCompile(`^\d+ NIC doorbell page\(s\) registered for GPU access`),
	// RDMA device files outside NCCL's verbs library (no pause of this
	// build releases them), CUDA IPC of memory the shim did not allocate.
	regexp.MustCompile(`^\d+ RDMA device file\(s\) open, \d+ mapped`),
	regexp.MustCompile(`^\d+ CUDA IPC import\(s\) of memory not allocated through`),
}

// racyQuiesceReplies are the structural quiesce refusals that report a
// count a scan took at one moment, not a property read from the code:
// RDMA device files the shim found in the process's file table. The shim
// takes its scan again while NCCL's list of its own files changes, but
// one that opens between two of NCCL's updates of its list still counts
// as another user's. Such a refusal is the configuration's only when the
// next attempt refuses the same way (nsEngine.Checkpoint); the first is a
// failed capture, counted and tried again.
var racyQuiesceReplies = []*regexp.Regexp{
	regexp.MustCompile(`^\d+ RDMA device file\(s\) open, \d+ mapped`),
}

// scanChurnReply is the shim's busy reply when NCCL's list of its own RDMA
// files changed through every scan: a moment's, not what the process
// holds, and not a refusal of any kind (nsScanChurnKey). Any verb's reply
// (the quiesce's, a pause's).
var scanChurnReply = regexp.MustCompile(`pid=\d+ [a-z-]+: err busy \(NCCL RDMA files changed`)

// scanChurned reports a group checkpoint's failure, by member, in which a
// member's shim answered busy for scan churn (scanChurnReply), and no
// member was left needing replacement (sourceMustBeReplacedText).
func scanChurned(members []GroupMemberResult) bool {
	churn := false
	for _, m := range members {
		if sourceMustBeReplacedText(m.Error) {
			return false
		}
		churn = churn || scanChurnReply.MatchString(m.Error)
	}
	return churn
}

// racyQuiesceKind names refusal r's racy reply (racyQuiesceReplies), ""
// when r is not one: the same kind on two attempts in a row is stable.
func racyQuiesceKind(r *nscapture.Refusal) string {
	if r == nil || r.Reason != nscapture.ReasonQuiesceRefused {
		return ""
	}
	for i, re := range racyQuiesceReplies {
		if re.MatchString(r.Detail) {
			return "racy-" + strconv.Itoa(i)
		}
	}
	return ""
}

// structuralQuiesceReply returns the reply in member error s that is a
// structural quiesce refusal, "" when there is none: the first definitive
// one, else the first racy one (racyQuiesceReplies).
func structuralQuiesceReply(s string) string {
	reply, _ := structuralQuiesceReplyRacy(s)
	return reply
}

// structuralQuiesceReplyRacy is structuralQuiesceReply, and whether the
// reply is racy.
func structuralQuiesceReplyRacy(s string) (string, bool) {
	first, firstRacy := "", false
	for _, m := range quiesceReply.FindAllStringSubmatch(s, -1) {
		reply := strings.TrimSpace(m[1])
		for _, re := range structuralQuiesceReplies {
			if !re.MatchString(reply) {
				continue
			}
			racy := isRacyQuiesceReply(reply)
			if !racy {
				return reply, false
			}
			if first == "" {
				first, firstRacy = reply, true
			}
			break
		}
	}
	return first, firstRacy
}

// isRacyQuiesceReply reports whether reply is one of racyQuiesceReplies.
func isRacyQuiesceReply(reply string) bool {
	for _, re := range racyQuiesceReplies {
		if re.MatchString(reply) {
			return true
		}
	}
	return false
}

// quiesceRefusal is a group checkpoint's failure, by member, as a
// structural quiesce refusal (nscapture.ReasonQuiesceRefused): a member
// whose quiesce the shim refused by name, naming what holds it first (the
// function status keeps 300 bytes) and the member. A definitive refusal
// outranks a racy one (racyQuiesceReplies) whatever the member order, so
// the attempt's class does not depend on it; among equals, the first
// member's. nil when no member's error is one, or when any member was left
// needing replacement (sourceMustBeReplacedText): that is not a refusal
// that froze nothing. The caller also requires that the checkpoint did not
// stop the members.
func quiesceRefusal(members []GroupMemberResult) *nscapture.Refusal {
	var r *nscapture.Refusal
	racy := false
	for _, m := range members {
		if m.Error == "" {
			continue
		}
		if sourceMustBeReplacedText(m.Error) {
			return nil
		}
		reply, replyRacy := structuralQuiesceReplyRacy(m.Error)
		if reply != "" && (r == nil || (racy && !replyRacy)) {
			r = &nscapture.Refusal{Reason: nscapture.ReasonQuiesceRefused, Detail: reply + " (pod " + m.Namespace + "/" + m.PodName + ")"}
			racy = replyRacy
		}
	}
	return r
}
