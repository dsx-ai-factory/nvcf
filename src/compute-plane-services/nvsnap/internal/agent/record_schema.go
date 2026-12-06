// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Record schema versions. A newer agent may write group records, restore
// records and capture records in a schema this agent cannot read. Such a
// record is a newer agent's: this agent never restores from it, never
// changes it, and never retires it or the checkpoints it names. A pod it
// would have restored starts cold (fail open: a cold start is slow, a
// restore from a record read wrong is an outage).
//
// A record with no schema version is version 1, the schema this agent
// writes, and so is one that names exactly 1. Any other value (2, "01",
// "two", empty) is foreign.

import (
	"github.com/sirupsen/logrus"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

const (
	// recordSchemaKey names a group record's schema version in its data.
	recordSchemaKey = "schemaVersion"
	// recordSchemaMax is the newest record schema version this agent
	// reads. A record of a higher version is a newer agent's.
	recordSchemaMax = checkpointstore.RecordSchemaMax
)

// recordSchema returns the schema version group record data d names ("1"
// when it names none) and whether this agent reads it.
func recordSchema(d map[string]string) (string, bool) {
	v, ok := d[recordSchemaKey]
	if !ok {
		return "1", true
	}
	if v == "" {
		return `""`, false // present but empty: not a version
	}
	return v, checkpointstore.RecordSchemaKnown(v, true)
}

// recordForeign reports whether group record data d is of a schema this
// agent does not read.
func recordForeign(d map[string]string) bool {
	_, ok := recordSchema(d)
	return !ok
}

// foreignRecord reports whether record name, with data d, is of a schema
// this agent does not read, and logs it once per record and version.
func (a *Agent) foreignRecord(name string, d map[string]string) bool {
	v, ok := recordSchema(d)
	if ok {
		return false
	}
	a.noteForeignRecord(name, v)
	return true
}

// noteForeignRecord logs, once per record and version, that record name
// is of schema version v, which this agent does not read.
func (a *Agent) noteForeignRecord(name, v string) {
	if _, seen := a.foreignRecords.LoadOrStore(name+"\x00"+v, struct{}{}); seen {
		return
	}
	log := a.log
	if log == nil {
		log = logrus.StandardLogger()
	}
	log.WithFields(logrus.Fields{"record": name, "schemaVersion": v, "knownMax": recordSchemaMax}).
		Warn("record schema: the record is of a schema this agent does not read (a newer agent's); not restoring from it, changing it or retiring it; pods it would restore start cold")
}
