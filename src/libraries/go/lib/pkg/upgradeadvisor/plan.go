/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package upgradeadvisor

import (
	"fmt"
	"slices"

	"github.com/Masterminds/semver/v3"
)

const (
	Planned      = "planned"
	NoChange     = "no-change"
	InvalidInput = "invalid-input"
	NoPath       = "no-path"
)

type Request struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type Result struct {
	Status          string       `json:"status"`
	Message         string       `json:"message"`
	CatalogVersion  string       `json:"catalog_version"`
	CatalogOverride bool         `json:"catalog_override,omitempty"`
	Digest          string       `json:"digest"`
	Request         Request      `json:"request"`
	Path            []Release    `json:"path"`
	RequiredStops   []StopRule   `json:"required_stops"`
	Legs            []Transition `json:"legs"`
}

func (c *Catalog) Versions() []string {
	versions := make([]string, 0, len(c.Releases))
	for v := range c.Releases {
		versions = append(versions, v)
	}
	slices.SortFunc(versions, compare)
	return versions
}

func (c *Catalog) requiredStops(r Request) []StopRule {
	stops := []StopRule{}
	from, to := semver.MustParse(r.From), semver.MustParse(r.To)
	for _, rule := range c.Stops {
		if compare(r.From, rule.Version) < 0 && compare(rule.Version, r.To) < 0 && rule.fromRange.Check(from) && rule.toRange.Check(to) {
			stops = append(stops, rule)
		}
	}
	return stops
}

// Forward-only transitions cannot return to a skipped stop. Prune those
// edges before breadth-first search. Outgoing edges are in priority order.
func (c *Catalog) route(r Request, stops []StopRule) []Transition {
	queue := []string{r.From}
	via := make(map[string]Transition)
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, t := range c.Transitions {
			if t.From != current || compare(t.To, r.To) > 0 {
				continue
			}
			if _, seen := via[t.To]; seen {
				continue
			}
			if slices.ContainsFunc(stops, func(s StopRule) bool {
				return compare(t.From, s.Version) < 0 && compare(s.Version, t.To) < 0
			}) {
				continue
			}
			via[t.To] = t
			if t.To == r.To {
				var legs []Transition
				for v := r.To; v != r.From; v = via[v].From {
					legs = append(legs, via[v])
				}
				slices.Reverse(legs)
				return legs
			}
			queue = append(queue, t.To)
		}
	}
	return nil
}

// Plan reports all four outcomes as data. It does not inspect a deployment.
func Plan(c *Catalog, r Request) Result {
	out := Result{Status: InvalidInput, CatalogVersion: c.Version, Digest: c.Digest, Request: r,
		Path: []Release{}, RequiredStops: []StopRule{}, Legs: []Transition{}}
	for _, v := range []string{r.From, r.To} {
		if _, ok := c.Releases[v]; !ok {
			out.Message = fmt.Sprintf("Catalog %s does not include %q. Use a newer nvcf-cli or the Web planner.", c.Version, v)
			return out
		}
	}
	if r.From == r.To {
		out.Status = NoChange
		out.Message = "No upgrade is necessary."
		out.Path = append(out.Path, c.Releases[r.From])
		return out
	}
	if compare(r.From, r.To) > 0 {
		out.Message = "The target release precedes the source release. Select a later target."
		return out
	}
	out.RequiredStops = c.requiredStops(r)
	legs := c.route(r, out.RequiredStops)
	if legs == nil {
		out.Status = NoPath
		out.Message = "No declared upgrade path exists for these releases."
		if len(out.RequiredStops) > 0 {
			out.Message = "No declared path includes all required upgrade stops."
		}
		return out
	}
	out.Status = Planned
	out.Message = "The planner selected a path. It did not run any checks."
	out.Legs = legs
	out.Path = append(out.Path, c.Releases[r.From])
	for _, leg := range legs {
		out.Path = append(out.Path, c.Releases[leg.To])
	}
	return out
}
