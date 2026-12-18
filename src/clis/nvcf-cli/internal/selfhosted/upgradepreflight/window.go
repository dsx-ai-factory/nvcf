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
	"strings"

	"nvcf-cli/internal/selfhosted/upgradepreflight/kube"
	"nvcf-cli/internal/selfhosted/upgradepreflight/report"
)

// backupsPresent checks that the guide's backup step left what it should:
// a Cassandra snapshot with the expected tag on every member, and the
// OpenBao snapshot and credential copies in the backup directory.
func backupsPresent(ctx context.Context, e *Env) report.Result {
	const id = "backups-present"
	b := e.Rules.Backup
	st := report.Satisfied
	var obs []string

	pods, err := e.cassandraPods(ctx)
	if err != nil {
		st = report.Unknown
		obs = append(obs, shortErr(err))
	}
	l := e.Loc.Cassandra
	for _, p := range pods {
		out, err := e.Control.Snapshots(kube.Pod{Context: ctx, Namespace: l.Namespace, Name: p, Container: l.Container})
		if err != nil {
			st = worst(st, report.Unknown)
			obs = append(obs, fmt.Sprintf("%s: snapshots could not be listed: %v", p, shortErr(err)))
			continue
		}
		if !strings.Contains(string(out), "Snapshot name") && !strings.Contains(string(out), "There are no snapshots") {
			st = worst(st, report.Unknown)
			obs = append(obs, p+": cannot parse the snapshot list")
			continue
		}
		tables := 0
		for _, line := range strings.Split(string(out), "\n") {
			if f := strings.Fields(line); len(f) > 0 && f[0] == b.CassandraSnapshotTag {
				tables++
			}
		}
		if tables == 0 {
			st = report.Failed
			obs = append(obs, fmt.Sprintf("%s has no Cassandra snapshot %s", p, b.CassandraSnapshotTag))
		} else {
			obs = append(obs, fmt.Sprintf("%s: snapshot %s covers %d tables", p, b.CassandraSnapshotTag, tables))
		}
	}

	if e.BackupDir == "" {
		st = worst(st, report.Unknown)
		obs = append(obs, "no backup directory given (--backup-dir); the OpenBao snapshot was not checked")
	} else {
		for _, name := range b.Files {
			info, err := os.Stat(filepath.Join(e.BackupDir, name))
			switch {
			case err != nil && !os.IsNotExist(err):
				st = worst(st, report.Unknown)
				obs = append(obs, "cannot inspect "+name)
			case err != nil:
				st = report.Failed
				obs = append(obs, "missing in the backup directory: "+name)
			case !info.Mode().IsRegular() || info.Size() == 0:
				st = report.Failed
				obs = append(obs, "empty in the backup directory: "+name)
			default:
				obs = append(obs, fmt.Sprintf("%s: %d bytes", name, info.Size()))
			}
		}
	}
	switch st {
	case report.Failed:
		return with(e.res(id, GroupWindow, st, "the backups are not complete"), obs...)
	case report.Unknown:
		return with(e.res(id, GroupWindow, st, "the backups could not all be checked"), obs...)
	}
	return with(e.res(id, GroupWindow, st, "Cassandra snapshots on %d members and %d backup files are present", len(pods), len(b.Files)), obs...)
}

type jsz struct {
	Streams        *int `json:"streams"`
	AccountDetails []struct {
		Streams      *int   `json:"streams"`
		Name         string `json:"name"`
		StreamDetail []struct {
			Name   string `json:"name"`
			Config struct {
				Storage string `json:"storage"`
			} `json:"config"`
			State struct {
				Messages *int64 `json:"messages"`
			} `json:"state"`
		} `json:"stream_detail"`
	} `json:"account_details"`
}

// natsDrained reads every NATS server's JetStream monitoring endpoint
// through the API server proxy, which needs no port-forward.
func natsDrained(ctx context.Context, e *Env) report.Result {
	const id = "nats-drained"
	l := e.Loc.NATS
	pods, err := runningPods(ctx, e.Control, l.Namespace, "", l.Container)
	if err != nil {
		return e.res(id, GroupWindow, report.Unknown, "NATS pods could not be listed: %v", shortErr(err))
	}
	if len(pods) == 0 {
		return e.res(id, GroupWindow, report.Unknown, "no running NATS server pod in %s", l.Namespace)
	}
	memory := 0
	var issues findings
	for _, p := range pods {
		raw, err := e.Control.Streams(kube.Pod{Context: ctx, Namespace: l.Namespace, Name: p}, l.MonitorPort)
		if err != nil {
			issues.missing("%s: JetStream monitoring could not be read: %v", p, shortErr(err))
			continue
		}
		var j jsz
		if err := json.Unmarshal(raw, &j); err != nil || j.AccountDetails == nil {
			issues.missing("%s: the monitoring answer has no account details", p)
			continue
		}
		total := 0
		for _, a := range j.AccountDetails {
			count := len(a.StreamDetail)
			total += count
			if a.Streams != nil && *a.Streams != count {
				issues.missing("%s account %s: %d of %d stream details returned", p, a.Name, count, *a.Streams)
			} else if a.Streams == nil && a.StreamDetail == nil {
				issues.missing("%s account %s: missing stream details", p, a.Name)
			}
			for _, s := range a.StreamDetail {
				if s.Config.Storage != "memory" && s.Config.Storage != "file" || s.State.Messages == nil || *s.State.Messages < 0 {
					issues.missing("%s: stream %s has no valid storage type or message count", p, s.Name)
					continue
				}
				if s.Config.Storage != "memory" {
					continue
				}
				memory++
				if *s.State.Messages > 0 {
					issues.failed("%s on %s: %d messages; do not roll NATS", s.Name, p, *s.State.Messages)
				}
			}
		}
		if j.Streams != nil && *j.Streams != total {
			issues.missing("%s: %d of %d stream details returned", p, total, *j.Streams)
		}
		issues.observed("%s: %d stream details", p, total)
	}
	if memory == 0 {
		issues.missing("no memory streams found on %d servers; check the NATS monitoring endpoint", len(pods))
	}
	return issues.result(e, id, GroupWindow, "%d memory stream copies on %d servers hold no messages", memory, len(pods))
}

// applicableSections decides which conditional sections of the guide apply.
func applicableSections(ctx context.Context, e *Env) []report.Applies {
	mode, modeErr := e.haMode()
	var out []report.Applies
	for _, s := range e.Rules.ConditionalSections {
		a := report.Applies{ID: s.ID, Title: s.Title, Guide: s.Guide}
		switch {
		case s.ID == "openbao-member-replacement":
			a.Answer, a.Reason = "later", "decide after the dependency stage, from the StatefulSet's updated replicas"
		case modeErr != nil:
			a.Answer, a.Reason = "unknown", "the HA mode could not be read"
		case s.ID == "enforced-preparation":
			a.Answer, a.Reason = yesNo(mode == "enforced"), "highAvailability.mode is "+mode
		case s.ID == "ha-replication":
			a.Answer, a.Reason = yesNo(mode != "none"), "highAvailability.mode is "+mode
		case s.ID == "cassandra-expansion":
			replicas, err := e.cassandraReplicas(ctx)
			if err != nil {
				a.Answer, a.Reason = "unknown", "the Cassandra member count could not be read"
				break
			}
			r := e.rendered(ctx)
			if target, ok := r.statefulSets[e.Loc.Cassandra.StatefulSet]; ok {
				a.Answer = yesNo(replicas == 1 && target > 1)
				a.Reason = fmt.Sprintf("Cassandra runs %d member(s) and the render sets %d (highAvailability.mode %s)", replicas, target, mode)
				break
			}
			a.Answer, a.Reason = "unknown", "no render confirmed the target size"
		default:
			a.Answer, a.Reason = "unknown", "this tool has no rule for the section"
		}
		out = append(out, a)
	}
	return out
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func (e *Env) cassandraReplicas(ctx context.Context) (int, error) {
	var sts kube.Object
	l := e.Loc.Cassandra
	if err := e.Control.Read(ctx, &sts, "statefulsets", l.Namespace, l.StatefulSet, ""); err != nil {
		return 0, err
	}
	var spec struct {
		Replicas *int `json:"replicas"`
	}
	_ = json.Unmarshal(sts.Spec, &spec)
	if spec.Replicas == nil {
		return 1, nil
	}
	return *spec.Replicas, nil
}
