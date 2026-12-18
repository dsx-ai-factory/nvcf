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

package upgradepreflight

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
)

func computeReady(ctx context.Context, e *Env, c Compute) report.Result {
	const id = "compute-ready"
	loc := e.Loc.ComputePlane
	var issues findings
	snapshot := readNodes(ctx, c.Kube)
	nodes, total, err := snapshot.items, len(snapshot.items), snapshot.err
	switch {
	case err != nil:
		issues.missing("nodes could not be listed: %v", shortErr(err))
	case total == 0:
		issues.missing("no compute nodes found")
	default:
		notReady := 0
		for _, n := range nodes {
			if n.cordoned || n.ready == report.Failed {
				notReady++
			} else if n.ready == report.Unknown || n.missingSpec {
				issues.missing("missing readiness or scheduling evidence for node %s", n.name)
			}
		}
		if notReady > 0 {
			issues.failed("%d of %d nodes are not Ready or are cordoned", notReady, total)
		}
	}

	var backends kube.List
	if err := c.Kube.Read(ctx, &backends, "nvcfbackends", loc.Namespace, "", ""); err != nil {
		issues.missing("NVCFBackends could not be listed: %v", shortErr(err))
	} else if len(backends.Items) == 0 {
		issues.missing("no NVCFBackend in %s", loc.Namespace)
	}
	var installed, agents []string
	for _, b := range backends.Items {
		var st struct {
			AgentStatus string `json:"agentStatus"`
			Version     string `json:"version"`
		}
		if json.Unmarshal(b.Status, &st) != nil {
			issues.missing("cannot read backend status for %s", b.Metadata.Name)
			continue
		}
		if st.Version == "" {
			issues.missing("no NVCA version for backend %s", b.Metadata.Name)
		} else {
			installed = append(installed, "NVCA "+st.Version)
			agents = append(agents, st.Version)
		}
		issues.observed("backend %s: %s, NVCA %s", b.Metadata.Name, orText(st.AgentStatus, "unknown"), orText(st.Version, "unknown"))
		if st.AgentStatus == "" {
			issues.missing("cannot read backend status for %s", b.Metadata.Name)
		} else if !strings.EqualFold(st.AgentStatus, "healthy") {
			issues.failed("backend %s is not healthy", b.Metadata.Name)
		}
	}

	// A chart can ship with more than one Compute Plane release.
	chart, err := operatorChart(ctx, c.Kube, loc.Namespace, loc.ChartPrefix)
	if err != nil {
		issues.missing("%v", err)
	} else {
		installed = append(installed, "chart "+chart)
		issues.observed("NVCA operator chart %s", chart)
	}
	if len(installed) > 0 {
		e.Installed["compute/"+c.Name] = strings.Join(installed, ", ")
	}
	var versions []string
	supported, anyAgent := false, false
	for _, s := range e.Rules.Sources {
		if chart != "" && s.NVCAOperatorChart != chart {
			continue
		}
		supported = true
		if s.NVCAVersion == "" {
			anyAgent = true
		} else {
			versions = append(versions, s.NVCAVersion)
		}
	}
	if chart != "" && !supported {
		issues.failed("NVCA operator chart %s is not a starting point of this upgrade", chart)
	} else if supported && !anyAgent {
		for _, version := range agents {
			if !containsString(versions, version) {
				issues.failed("NVCA %s with chart %s is not a starting point of this upgrade; expected %s", version, orText(chart, "unknown"), strings.Join(versions, " or "))
			}
		}
	}
	res := issues.result(e, id, GroupCompute, "%d nodes Ready, backend healthy, a supported starting release", total)
	if chart != "" && !supported {
		res.Remedy = strings.TrimSpace(e.Rules.DefaultAdvice)
		if e.Release.ShipsChart(strings.TrimSuffix(loc.ChartPrefix, "-"), chart) {
			res.Remedy = fmt.Sprintf("This compute cluster already runs the NVCA operator chart NVCF %s ships.", e.Release.Version)
		}
	}
	return res
}

func operatorChart(ctx context.Context, reader kube.Reader, ns, prefix string) (string, error) {
	var deployments kube.List
	if err := reader.Read(ctx, &deployments, "deployments", ns, "", ""); err != nil {
		return "", fmt.Errorf("the NVCA operator could not be read: %w", err)
	}
	chart := ""
	for _, d := range deployments.Items {
		if v := d.Metadata.Labels["helm.sh/chart"]; strings.HasPrefix(v, prefix) {
			version := strings.TrimPrefix(v, prefix)
			if chart != "" && chart != version {
				return "", fmt.Errorf("conflicting NVCA operator chart labels")
			}
			chart = version
		}
	}
	if chart == "" {
		return "", fmt.Errorf("no NVCA operator chart label in %s; the installed Compute Plane release cannot be identified", ns)
	}
	return chart, nil
}

func orText(s, alt string) string {
	if s == "" {
		return alt
	}
	return s
}

// registrationKeys maps the registration file's keys to the identity the
// cluster holds.
var registrationKeys = map[string]string{
	"clusterID": "clusterId", "clusterGroupID": "clusterGroupId", "clusterName": "clusterName", "ncaID": "ncaID",
}

func registrationFile(ctx context.Context, e *Env, c Compute) report.Result {
	const id = "registration-file"
	if e.RegistrationDir == "" {
		return e.res(id, GroupCompute, report.Unknown, "no registration directory given (--registration-dir)")
	}
	path := e.registrationPath(c.Name)
	if _, err := os.Stat(path); err != nil {
		if !os.IsNotExist(err) {
			return e.res(id, GroupCompute, report.Unknown, "cannot inspect the registration file")
		}
		return e.res(id, GroupCompute, report.Failed, "no registration file %s in the registration directory", filepath.Base(path))
	}
	file, err := loadRegistration(path)
	if err != nil {
		return e.res(id, GroupCompute, fileStatus(err), "the registration file is not usable: %v", shortErr(err))
	}
	loc := e.Loc.ComputePlane
	var cm kube.Object
	err = c.Kube.Read(ctx, &cm, "configmaps", loc.Namespace, loc.IdentityMap, "")
	if err != nil || len(cm.Data) == 0 {
		return e.res(id, GroupCompute, report.Unknown, "the cluster identity %s/%s could not be read", loc.Namespace, loc.IdentityMap)
	}
	var live map[string]any
	if err := yaml.Unmarshal([]byte(cm.Data[loc.IdentityKey]), &live); err != nil {
		return e.res(id, GroupCompute, report.Unknown, "the cluster identity could not be decoded")
	}
	var diff, missing []string
	for fileKey, liveKey := range registrationKeys {
		got, _ := live[liveKey].(string)
		got = strings.TrimSpace(got)
		if file[fileKey] == "" || got == "" {
			if fileKey == "clusterID" || fileKey == "clusterGroupID" || fileKey == "ncaID" {
				missing = append(missing, "cannot compare "+fileKey)
			}
			continue
		}
		if file[fileKey] != got {
			diff = append(diff, fmt.Sprintf("%s differs between the file and the cluster", fileKey))
		}
	}
	sort.Strings(diff)
	sort.Strings(missing)
	if len(diff) > 0 {
		return with(e.res(id, GroupCompute, report.Failed, "the registration file does not match the cluster identity"), append(diff, missing...)...)
	}
	if len(missing) > 0 {
		return with(e.res(id, GroupCompute, report.Unknown, "incomplete cluster identity"), missing...)
	}
	return e.res(id, GroupCompute, report.Satisfied, "the registration file matches the cluster identity")
}
