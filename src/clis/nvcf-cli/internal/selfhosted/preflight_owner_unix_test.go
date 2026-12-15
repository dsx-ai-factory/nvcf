//go:build !windows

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

package selfhosted

import (
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// ownerInfo is an os.FileInfo whose Sys value is set by the test, so the real
// owner check can see a foreign owner without a privileged chown.
type ownerInfo struct{ sys any }

func (ownerInfo) Name() string       { return "tool" }
func (ownerInfo) Size() int64        { return 0 }
func (ownerInfo) Mode() os.FileMode  { return 0o755 }
func (ownerInfo) ModTime() time.Time { return time.Time{} }
func (ownerInfo) IsDir() bool        { return false }
func (i ownerInfo) Sys() any         { return i.sys }

func TestOwnedBySelfOrRoot_RejectsOtherOwners(t *testing.T) {
	self := uint32(os.Getuid())
	other := self + 1
	if other == 0 {
		other = 1
	}
	assert.True(t, ownedBySelfOrRoot(ownerInfo{&syscall.Stat_t{Uid: self}}), "current user")
	assert.True(t, ownedBySelfOrRoot(ownerInfo{&syscall.Stat_t{Uid: 0}}), "root")
	assert.False(t, ownedBySelfOrRoot(ownerInfo{&syscall.Stat_t{Uid: other}}), "another user")
	assert.False(t, ownedBySelfOrRoot(ownerInfo{nil}), "no owner information")
}
