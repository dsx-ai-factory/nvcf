// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"strings"
)

// sameRestoreTenant reports whether pods in namespace podNS may restore a
// capture taken in namespace captureNS: the same namespace, the same
// tenant (--tenant-label), or the same function version (the label the
// platform puts on each function namespace). Both labels are on the
// namespace, which the platform writes and its workloads cannot.
func (a *Agent) sameRestoreTenant(ctx context.Context, podNS, captureNS string) (bool, error) {
	if podNS == "" || captureNS == "" {
		return false, nil
	}
	if podNS == captureNS {
		return true, nil
	}
	if a.tenantScope(podNS) == a.tenantScope(captureNS) {
		return true, nil
	}
	podScope, err := a.criuGroupScope(ctx, podNS)
	if err != nil {
		return false, err
	}
	captureScope, err := a.criuGroupScope(ctx, captureNS)
	if err != nil {
		return false, err
	}
	return strings.HasPrefix(podScope, "function-version/") && podScope == captureScope, nil
}
