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

package credentials

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestBearerTokenCredentials(t *testing.T) {
	logger, _ := zap.NewDevelopmentConfig().Build()
	zap.ReplaceGlobals(logger)

	// Create a temporary file with test credentials
	dir := t.TempDir()

	secretsPath := filepath.Join(dir, "test-secrets.json")
	tokenKey := "test_api_token"
	initialToken := "initial-token-value"

	// Write initial token
	err := writeSecretsFile(secretsPath, tokenKey, initialToken)
	require.NoError(t, err)

	// Create credentials
	creds, err := NewBearerTokenCredentials(secretsPath, tokenKey, true)
	require.NoError(t, err)
	defer creds.Close()

	// Test initial token
	metadata, err := creds.GetRequestMetadata(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "Bearer "+initialToken, metadata["authorization"])

	// Test security setting
	assert.False(t, creds.RequireTransportSecurity())

	// Test token update
	updatedToken := "updated-token-value"
	err = writeSecretsFile(secretsPath, tokenKey, updatedToken)
	require.NoError(t, err)

	// Wait for the watcher to detect changes
	time.Sleep(100 * time.Millisecond)

	// Verify token was updated
	metadata, err = creds.GetRequestMetadata(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "Bearer "+updatedToken, metadata["authorization"])
}

func TestBearerTokenCredentialsRemoveAndRecreate(t *testing.T) {
	dir := t.TempDir()
	secretsPath := filepath.Join(dir, "test-secrets.json")
	tokenKey := "test_api_token"

	err := writeSecretsFile(secretsPath, tokenKey, "initial-token-value")
	require.NoError(t, err)

	creds, err := NewBearerTokenCredentials(secretsPath, tokenKey, true)
	require.NoError(t, err)
	defer creds.Close()

	// Remove the file, then recreate it with a new token
	require.NoError(t, os.Remove(secretsPath))

	err = writeSecretsFile(secretsPath, tokenKey, "recreated-token-value")
	require.NoError(t, err)
	requireEventualToken(t, creds, "recreated-token-value")

	// Later rotations must still be picked up
	err = writeSecretsFile(secretsPath, tokenKey, "rotated-token-value")
	require.NoError(t, err)
	requireEventualToken(t, creds, "rotated-token-value")
}

func TestBearerTokenCredentialsSymlinkTargetWrite(t *testing.T) {
	tests := []struct {
		name      string
		targetDir func(t *testing.T, linkDir string) string
	}{
		{"target in same directory", func(t *testing.T, linkDir string) string { return linkDir }},
		{"target in another directory", func(t *testing.T, linkDir string) string { return t.TempDir() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			linkDir := t.TempDir()
			targetPath := filepath.Join(tt.targetDir(t, linkDir), "current.json")
			secretsPath := filepath.Join(linkDir, "test-secrets.json")
			tokenKey := "test_api_token"

			require.NoError(t, writeSecretsFile(targetPath, tokenKey, "initial-token-value"))
			require.NoError(t, os.Symlink(targetPath, secretsPath))

			creds, err := NewBearerTokenCredentials(secretsPath, tokenKey, true)
			require.NoError(t, err)
			defer creds.Close()

			// Writing the target in place must reload the token
			require.NoError(t, writeSecretsFile(targetPath, tokenKey, "updated-token-value"))
			requireEventualToken(t, creds, "updated-token-value")
		})
	}
}

func TestBearerTokenCredentialsSymlinkTargetRecreate(t *testing.T) {
	linkDir := t.TempDir()
	targetPath := filepath.Join(t.TempDir(), "current.json")
	secretsPath := filepath.Join(linkDir, "test-secrets.json")
	tokenKey := "test_api_token"

	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "initial-token-value"))
	require.NoError(t, os.Symlink(targetPath, secretsPath))

	resolvedTarget, err := filepath.EvalSymlinks(targetPath)
	require.NoError(t, err)

	creds, handled := newTestCredentials(t, secretsPath, tokenKey)

	// Let the watcher handle the deletion before the target comes back
	require.NoError(t, os.Remove(targetPath))
	waitForHandledEvent(t, handled, resolvedTarget)

	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "recreated-token-value"))
	requireEventualToken(t, creds, "recreated-token-value")
}

func TestBearerTokenCredentialsSymlinkRetargetToMissing(t *testing.T) {
	linkDir := t.TempDir()
	targetA := filepath.Join(t.TempDir(), "current.json")
	targetB := filepath.Join(t.TempDir(), "current.json")
	secretsPath := filepath.Join(linkDir, "test-secrets.json")
	tokenKey := "test_api_token"

	require.NoError(t, writeSecretsFile(targetA, tokenKey, "token-a"))
	require.NoError(t, os.Symlink(targetA, secretsPath))

	creds, handled := newTestCredentials(t, secretsPath, tokenKey)

	// Point the link at a target that does not exist yet and let the watcher see it
	tmpLink := filepath.Join(linkDir, "next-link")
	require.NoError(t, os.Symlink(targetB, tmpLink))
	require.NoError(t, os.Rename(tmpLink, secretsPath))
	waitForHandledEvent(t, handled, secretsPath)

	// Creating the new target in a directory that is not watched yet must still be picked up
	require.NoError(t, writeSecretsFile(targetB, tokenKey, "token-b"))
	requireEventualToken(t, creds, "token-b")

	require.NoError(t, writeSecretsFile(targetB, tokenKey, "updated-token-b"))
	requireEventualToken(t, creds, "updated-token-b")
}

func TestBearerTokenCredentialsSymlinkTargetDirRecreate(t *testing.T) {
	linkDir := t.TempDir()
	targetDir := filepath.Join(t.TempDir(), "tokens")
	targetPath := filepath.Join(targetDir, "current.json")
	secretsPath := filepath.Join(linkDir, "test-secrets.json")
	tokenKey := "test_api_token"

	require.NoError(t, os.Mkdir(targetDir, 0700))
	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "initial-token-value"))
	require.NoError(t, os.Symlink(targetPath, secretsPath))
	resolvedDir, err := filepath.EvalSymlinks(targetDir)
	require.NoError(t, err)

	creds, handled := newTestCredentials(t, secretsPath, tokenKey)

	// Remove the whole target directory and let the watcher see it go
	require.NoError(t, os.RemoveAll(targetDir))
	waitForHandledEvent(t, handled, resolvedDir)

	require.NoError(t, os.Mkdir(targetDir, 0700))
	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "recreated-token-value"))
	requireEventualToken(t, creds, "recreated-token-value")

	// Later writes in the recreated directory must still be picked up
	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "rotated-token-value"))
	requireEventualToken(t, creds, "rotated-token-value")
}

func TestBearerTokenCredentialsSymlinkTargetMissingAtWatchStart(t *testing.T) {
	linkDir := t.TempDir()
	targetPath := filepath.Join(t.TempDir(), "current.json")
	secretsPath := filepath.Join(linkDir, "test-secrets.json")
	tokenKey := "test_api_token"

	require.NoError(t, os.Symlink(targetPath, secretsPath))

	// The token was read before the target went away, so the watcher starts on a link that does not resolve
	creds := &BearerTokenCredentials{
		skipSecurity: true,
		secretsPath:  secretsPath,
		tokenKey:     tokenKey,
		watcherDone:  make(chan struct{}),
	}
	initialToken := "initial-token-value"
	creds.token.Store(&initialToken)
	require.NoError(t, creds.startFileWatcher())
	t.Cleanup(func() { _ = creds.Close() })

	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "recreated-token-value"))
	requireEventualToken(t, creds, "recreated-token-value")

	// Later writes to the target must still be picked up
	require.NoError(t, writeSecretsFile(targetPath, tokenKey, "rotated-token-value"))
	requireEventualToken(t, creds, "rotated-token-value")
}

// newTestCredentials creates credentials whose watcher reports the path of every event it has handled
func newTestCredentials(t *testing.T, secretsPath, tokenKey string) (*BearerTokenCredentials, <-chan string) {
	t.Helper()
	handled := make(chan string, 1024)
	creds, err := newBearerTokenCredentials(secretsPath, tokenKey, true, func(path string) {
		select {
		case handled <- filepath.Clean(path):
		default:
		}
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = creds.Close() })
	return creds, handled
}

func waitForHandledEvent(t *testing.T, handled <-chan string, path string) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case got := <-handled:
			if got == path {
				return
			}
		case <-timeout:
			t.Fatalf("watcher did not handle an event for %s", path)
		}
	}
}

func TestBearerTokenCredentialsSymlinkRetarget(t *testing.T) {
	linkDir := t.TempDir()
	targetA := filepath.Join(t.TempDir(), "current.json")
	targetB := filepath.Join(t.TempDir(), "current.json")
	secretsPath := filepath.Join(linkDir, "test-secrets.json")
	tokenKey := "test_api_token"

	require.NoError(t, writeSecretsFile(targetA, tokenKey, "token-a"))
	require.NoError(t, writeSecretsFile(targetB, tokenKey, "token-b"))
	require.NoError(t, os.Symlink(targetA, secretsPath))

	creds, err := NewBearerTokenCredentials(secretsPath, tokenKey, true)
	require.NoError(t, err)
	defer creds.Close()

	// Point the link at a target in another directory
	require.NoError(t, os.Remove(secretsPath))
	require.NoError(t, os.Symlink(targetB, secretsPath))
	requireEventualToken(t, creds, "token-b")

	// Writing the new target in place must reload the token
	require.NoError(t, writeSecretsFile(targetB, tokenKey, "updated-token-b"))
	requireEventualToken(t, creds, "updated-token-b")
}

func requireEventualToken(t *testing.T, creds *BearerTokenCredentials, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		metadata, err := creds.GetRequestMetadata(context.Background())
		return err == nil && metadata["authorization"] == "Bearer "+want
	}, 5*time.Second, 10*time.Millisecond)
}

func TestNewBearerTokenCredentialsError(t *testing.T) {
	// Test with non-existent file
	_, err := NewBearerTokenCredentials("/non/existent/path.json", "token_key", false)
	assert.Error(t, err)

	// Create a temporary file with invalid token
	dir := t.TempDir()

	secretsPath := filepath.Join(dir, "test-secrets.json")

	// Write file with missing token
	err = writeSecretsFile(secretsPath, "different_key", "some-value")
	require.NoError(t, err)

	// Should error because token key doesn't exist
	_, err = NewBearerTokenCredentials(secretsPath, "token_key", false)
	assert.Error(t, err)
}

func TestCloseTwice(t *testing.T) {
	dir := t.TempDir()
	secretsPath := filepath.Join(dir, "test-secrets.json")
	tokenKey := "test_api_token"

	err := writeSecretsFile(secretsPath, tokenKey, "token-value")
	require.NoError(t, err)

	creds, err := NewBearerTokenCredentials(secretsPath, tokenKey, true)
	require.NoError(t, err)

	assert.NoError(t, creds.Close())
	assert.NoError(t, creds.Close())
}

func writeSecretsFile(path, tokenKey, tokenValue string) error {
	secrets := map[string]any{
		tokenKey: tokenValue,
	}
	data, err := json.Marshal(secrets)
	if err != nil {
		return err
	}
	err = os.WriteFile(path, data, 0600)
	if err != nil {
		return err
	}
	return SyncFS()
}
