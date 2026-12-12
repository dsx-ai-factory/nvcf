// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"strings"
	"testing"
)

// scanAddresses stays linear on runs of near-address units: four times
// the input costs at most five times the walk steps and the parses.
func TestScanAddressesLinearOnRepeatedUnits(t *testing.T) {
	units := []string{"1:", "1::", ":", "1.", "1::1:1:1:1:1:1:", "ffff:ffff:ffff:ffff:ffff:ffff:255.255.255.", "a:b:c:d:e:f:1:2:3:", "1::1.2.3.4:", "::ffff:1.2.3.4:"}
	for _, u := range units {
		var costs [2]scanCost
		for i, n := range []int{20000, 80000} {
			_, costs[i] = scanAddresses(strings.Repeat(u, n/len(u)))
		}
		if costs[1].steps > 5*costs[0].steps || costs[1].parses > 5*max(costs[0].parses, 1) {
			t.Errorf("%q: steps %d->%d, parses %d->%d: superlinear", u, costs[0].steps, costs[1].steps, costs[0].parses, costs[1].parses)
		}
	}
}
