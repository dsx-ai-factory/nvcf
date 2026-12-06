// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// Class says whether a refusal holds for the configuration or only for
// this pod set.
type Class string

const (
	// Transient: this pod set or moment; the next pod set retries.
	Transient Class = "transient"
	// Structural: the configuration (with this bundle and these shim
	// flags) cannot be captured; recorded, not retried until one of those
	// changes (StickyKey).
	Structural Class = "structural"
)

// Refusal reasons. Each is a reason a capture attempt does not start, or
// stops before the dump; the namespace serves cold either way.
const (
	ReasonNoController  = "no-controller"
	ReasonNoFingerprint = "no-fingerprint"
	ReasonNoScale       = "no-scale"
	ReasonMemberChanged = "member-changed"
	ReasonEdgeNotHeld   = "edge-not-held"
	ReasonEdgeDepends   = "edge-dependency"
	ReasonTransport     = "transport"
	ReasonPreflight     = "preflight"
	ReasonNotWarm       = "not-warm"
	ReasonCaptureFailed = "capture-failed"
)

var reasonClass = map[string]Class{
	ReasonNoController:  Structural,
	ReasonNoScale:       Structural,
	ReasonTransport:     Structural,
	ReasonNoFingerprint: Transient,
	ReasonMemberChanged: Transient,
	ReasonEdgeNotHeld:   Transient,
	ReasonEdgeDepends:   Transient,
	ReasonPreflight:     Transient,
	ReasonNotWarm:       Transient,
	ReasonCaptureFailed: Transient,
}

// ClassOf is the class of a reason; an unknown reason is transient (it
// does not shut the configuration out for good).
func ClassOf(reason string) Class {
	if c, ok := reasonClass[reason]; ok {
		return c
	}
	return Transient
}

// Refusal is why a namespace is not captured.
type Refusal struct {
	Reason string
	Detail string
}

// Class is the refusal's class.
func (r *Refusal) Class() Class { return ClassOf(r.Reason) }

func (r *Refusal) Error() string {
	if r.Detail == "" {
		return r.Reason
	}
	return r.Reason + ": " + r.Detail
}

func refuse(reason, format string, args ...any) *Refusal {
	return &Refusal{Reason: reason, Detail: fmt.Sprintf(format, args...)}
}

// StickyKey keys a structural refusal: the configuration (record key),
// the node bundle version, and the shim flags it was found under. A
// change of any of them retries (rev 9, R7-7).
func StickyKey(recordKey, bundle string, shimFlags map[string]string) string {
	flags := make([]string, 0, len(shimFlags))
	for k, v := range shimFlags {
		flags = append(flags, k+"="+v)
	}
	sort.Strings(flags)
	sum := sha256.Sum256([]byte(recordKey + "\x00" + bundle + "\x00" + strings.Join(flags, ",")))
	return hex.EncodeToString(sum[:8])
}

// ForeignRDMA returns the RDMA device files (/dev/infiniband/uverbs*) a
// process holds that the shim did not open: a transport the shim does not
// release, which would be dumped half-open. Libraries a process maps but
// does not use never count; only the device files do (rev 9, R7-7).
// shimFDs are the shim's own, as it reports them.
func ForeignRDMA(processFDs map[string]string, shimFDs []string) []string {
	own := map[string]bool{}
	for _, fd := range shimFDs {
		own[fd] = true
	}
	var out []string
	for fd, target := range processFDs {
		if !strings.HasPrefix(target, "/dev/infiniband/uverbs") || own[fd] {
			continue
		}
		out = append(out, fd+"->"+target)
	}
	sort.Strings(out)
	return out
}
