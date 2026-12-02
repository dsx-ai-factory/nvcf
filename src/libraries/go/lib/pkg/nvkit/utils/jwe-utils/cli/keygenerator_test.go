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

package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/encrypt"
)

func runKeyGenerator(t *testing.T, args ...string) {
	t.Helper()
	cmd := makeEncryptionKeyGeneratorCmd()
	cmd.SetArgs(args)
	require.NoError(t, cmd.Execute())
}

func TestEncryptionKeyGeneratorWritesOwnerOnlyKeyFile(t *testing.T) {
	oldUmask := syscall.Umask(0o022)
	t.Cleanup(func() { syscall.Umask(oldUmask) })

	outFile := filepath.Join(t.TempDir(), "keys.json")
	runKeyGenerator(t, "--key-name", "test-key", "--out-file", outFile)

	info, err := os.Stat(outFile)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	data, err := os.ReadFile(outFile)
	require.NoError(t, err)
	var keySet encrypt.Keys
	require.NoError(t, json.Unmarshal(data, &keySet))
	assert.Equal(t, "test-key", keySet.ActiveKeyId)
	require.Len(t, keySet.Keys, 1)
	assert.NotEmpty(t, keySet.Keys[0].K)
}

func TestEncryptionKeyGeneratorTightensExistingKeyFile(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "keys.json")
	require.NoError(t, os.WriteFile(outFile, []byte("{}"), 0o644))
	require.NoError(t, os.Chmod(outFile, 0o644))

	runKeyGenerator(t, "--in-file", outFile, "--out-file", outFile)

	info, err := os.Stat(outFile)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}
