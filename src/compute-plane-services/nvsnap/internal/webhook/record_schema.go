// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

import (
	"sync"

	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

// foreignCaptureRecords holds the capture records of a schema this build
// does not read that admission logged, so each is logged once.
var foreignCaptureRecords sync.Map

// foreignCaptureRecord reports whether man, the capture record of hash, is
// of a schema this build does not read (a newer agent's), and logs it once
// per record and version. Admission restores nothing from such a record:
// the pod starts cold.
func (m *Mutator) foreignCaptureRecord(hash string, man checkpointstore.Manifest) bool {
	if man.SchemaVersion.Known() {
		return false
	}
	name, v := checkpointstore.CMNameFor(hash), man.SchemaVersion.Display()
	if _, seen := foreignCaptureRecords.LoadOrStore(name+"\x00"+v, struct{}{}); !seen {
		m.logger().WithFields(logrus.Fields{"record": name, "schemaVersion": v, "knownMax": checkpointstore.RecordSchemaMax}).
			Warn("record schema: the capture record is of a schema this agent does not read (a newer agent's); its pods start cold")
	}
	return true
}
