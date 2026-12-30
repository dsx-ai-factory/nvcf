/*
SPDX-FileCopyrightText: Copyright (c) HashiCorp, Inc.
SPDX-License-Identifier: MPL-2.0
*/
package template

import (
	"sync"

	dep "github.com/hashicorp/consul-template/dependency"
)

// Brain is what Template uses to determine the values that are
// available for template parsing.
type Brain struct {
	sync.RWMutex

	// data is the map of individual dependencies and the most recent data for
	// that dependency.
	data map[string]interface{}

	// receivedData is an internal tracker of which dependencies have stored data
	// in the brain.
	receivedData map[string]struct{}

	// forced tracks keys whose current value was set by ForceSet from shared
	// de-duplication data rather than fetched by this process.
	forced map[string]struct{}

	// private tracks keys this process fetched for dependencies that cannot
	// be shared. ForceSet never overwrites them.
	private map[string]struct{}
}

// NewBrain creates a new Brain with empty values for each
// of the key structs.
func NewBrain() *Brain {
	return &Brain{
		data:         make(map[string]interface{}),
		receivedData: make(map[string]struct{}),
		forced:       make(map[string]struct{}),
		private:      make(map[string]struct{}),
	}
}

// Remember accepts a dependency and the data to store associated with that
// dep. This function converts the given data to a proper type and stores
// it internally.
func (b *Brain) Remember(d dep.Dependency, data interface{}) {
	b.Lock()
	defer b.Unlock()

	key := d.String()
	b.data[key] = data
	b.receivedData[key] = struct{}{}
	delete(b.forced, key)
	if !d.CanShare() {
		b.private[key] = struct{}{}
	}
}

// Recall gets the current value for the given dependency in the Brain.
func (b *Brain) Recall(d dep.Dependency) (interface{}, bool) {
	b.RLock()
	defer b.RUnlock()

	// If we have not received data for this dependency, return now.
	if _, ok := b.receivedData[d.String()]; !ok {
		return nil, false
	}

	// Shared data only ever carries shareable dependencies, so a forced
	// value for any other dependency is not trusted.
	if _, ok := b.forced[d.String()]; ok && !d.CanShare() {
		return nil, false
	}

	return b.data[d.String()], true
}

// ForceSet is used to force set the value of a dependency
// for a given hash code. It does not overwrite values this process fetched
// for dependencies that cannot be shared.
func (b *Brain) ForceSet(hashCode string, data interface{}) {
	b.Lock()
	defer b.Unlock()

	if _, ok := b.private[hashCode]; ok {
		return
	}
	b.data[hashCode] = data
	b.receivedData[hashCode] = struct{}{}
	b.forced[hashCode] = struct{}{}
}

// Forget accepts a dependency and removes all associated data with this
// dependency. It also resets the "receivedData" internal map.
func (b *Brain) Forget(d dep.Dependency) {
	b.Lock()
	defer b.Unlock()

	delete(b.data, d.String())
	delete(b.receivedData, d.String())
	delete(b.forced, d.String())
	delete(b.private, d.String())
}
