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
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"go.uber.org/zap"
)

// targetWatchRetryInterval is how long the watcher waits before resolving the secrets path
// again or retrying a failed directory watch
const targetWatchRetryInterval = time.Second

// BearerTokenCredentials is a custom implementation of grpc.PerRPCCredentials
// that adds a bearer token to each request and automatically refreshes from a secrets file
type BearerTokenCredentials struct {
	token        atomic.Pointer[string]
	skipSecurity bool
	secretsPath  string
	tokenKey     string
	watcherDone  chan struct{}
	closeOnce    sync.Once
	// eventHandled, when set, is called with the event path after the watcher has handled an event
	eventHandled func(path string)
}

// NewBearerTokenCredentials creates a new BearerTokenCredentials that reads the token
// from the specified key in the secrets file
func NewBearerTokenCredentials(secretsPath, tokenKey string, skipSecurity bool) (*BearerTokenCredentials, error) {
	return newBearerTokenCredentials(secretsPath, tokenKey, skipSecurity, nil)
}

func newBearerTokenCredentials(secretsPath, tokenKey string, skipSecurity bool, eventHandled func(path string)) (*BearerTokenCredentials, error) {
	// Read the initial token
	token, err := ReadTokenFromFile(secretsPath, tokenKey)
	if err != nil {
		return nil, err
	}

	creds := &BearerTokenCredentials{
		skipSecurity: skipSecurity,
		secretsPath:  secretsPath,
		tokenKey:     tokenKey,
		watcherDone:  make(chan struct{}),
		eventHandled: eventHandled,
	}

	// Store initial token
	creds.token.Store(&token)
	zap.L().Debug("Initial token loaded", zap.String("token_key", tokenKey))

	// Start watching the file for changes
	if err := creds.startFileWatcher(); err != nil {
		return nil, err
	}

	return creds, nil
}

// GetRequestMetadata implements the grpc.PerRPCCredentials interface
func (c *BearerTokenCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + *c.token.Load(),
	}, nil
}

// RequireTransportSecurity implements the grpc.PerRPCCredentials interface
func (c *BearerTokenCredentials) RequireTransportSecurity() bool {
	return !c.skipSecurity
}

// updateToken updates the bearer token
func (c *BearerTokenCredentials) updateToken(token string) {
	c.token.Store(&token)
}

// Close stops the file watcher
func (c *BearerTokenCredentials) Close() error {
	c.closeOnce.Do(func() {
		close(c.watcherDone)
	})
	return nil
}

// startFileWatcher sets up a file watcher that monitors changes to the secrets file
// and updates the bearer token when it changes
func (c *BearerTokenCredentials) startFileWatcher() error {
	if c.secretsPath == "" {
		zap.L().Info("Skipping bearer token file watch setup - no path provided")
		return nil
	}

	// creates a new file watcher
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		zap.L().Error("Error setting up file watcher for bearer token",
			zap.String("secrets-file", c.secretsPath),
			zap.Error(err))
		return err
	}

	// Watch the parent directory so the watch survives the file (or its symlink target) being replaced
	secretsPath := filepath.Clean(c.secretsPath)
	secretsDir := filepath.Dir(secretsPath)
	// The target can be removed after the initial read, in which case the watcher retries until it resolves
	realPath, resolveErr := filepath.EvalSymlinks(secretsPath)
	if err := watcher.Add(secretsDir); err != nil {
		zap.L().Error("Bearer token file watch failed",
			zap.String("secrets-file", c.secretsPath),
			zap.Error(err))
		watcher.Close()
		return err
	}

	// Also watch the directory of the resolved file so in-place writes to a symlink target
	// outside the configured directory are seen. Only the watcher goroutine calls this after setup.
	targetDir := ""
	watchTargetDir := func(path string) error {
		dir := ""
		if path != "" && filepath.Dir(path) != secretsDir {
			dir = filepath.Dir(path)
		}
		if dir == targetDir {
			return nil
		}
		if targetDir != "" {
			_ = watcher.Remove(targetDir)
		}
		targetDir = ""
		if dir == "" {
			return nil
		}
		if err := watcher.Add(dir); err != nil {
			zap.L().Error("Bearer token target directory watch failed",
				zap.String("secrets-file", c.secretsPath),
				zap.String("target-dir", dir),
				zap.Error(err))
			return err
		}
		targetDir = dir
		return nil
	}
	if err := watchTargetDir(realPath); err != nil {
		watcher.Close()
		return err
	}

	zap.L().Info("Bearer token file watcher setup complete",
		zap.String("secrets-file", c.secretsPath),
		zap.String("token-key", c.tokenKey),
	)
	go func() {
		defer watcher.Close()
		// secretsDirWatched is false once the configured directory was removed or renamed with its watch
		secretsDirWatched := true
		// retry fires while the configured path does not resolve or a directory watch must be added again
		var retry <-chan time.Time
		if resolveErr != nil {
			retry = time.After(targetWatchRetryInterval)
		}
		reload := func() {
			if token, err := ReadTokenFromFile(c.secretsPath, c.tokenKey); err == nil {
				c.updateToken(token)
			} else {
				zap.L().Error("Error reading updated token", zap.Error(err))
			}
		}
		// track restores the directory watches and follows the configured path to its current target.
		// It reports false when it has to be tried again later.
		track := func() bool {
			if !secretsDirWatched {
				if err := watcher.Add(secretsDir); err != nil {
					return false
				}
				secretsDirWatched = true
			}
			currentPath, err := filepath.EvalSymlinks(secretsPath)
			if err != nil {
				// Keep the last target and its directory watch while the path does not resolve,
				// so a target that is deleted and then recreated in place is still seen
				return false
			}
			realPath = currentPath
			return watchTargetDir(currentPath) == nil
		}
		handle := func(event fsnotify.Event) {
			eventPath := filepath.Clean(event.Name)
			// A directory that is removed or renamed takes its watch with it
			dirGone := false
			if event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename) {
				if eventPath == secretsDir {
					secretsDirWatched = false
					dirGone = true
				}
				if targetDir != "" && eventPath == targetDir {
					targetDir = ""
					dirGone = true
				}
			}
			// Reload on events for the configured path or its resolved target, or when the target changed
			currentPath, err := filepath.EvalSymlinks(secretsPath)
			if err != nil {
				currentPath = ""
			}
			targetChanged := currentPath != "" && currentPath != realPath
			if eventPath != secretsPath && eventPath != realPath && !targetChanged && !dirGone {
				return
			}
			retry = nil
			if !track() {
				retry = time.After(targetWatchRetryInterval)
			}
			zap.L().Debug("File write detected, updating token")
			reload()
		}
		for {
			select {
			// watch for events
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				zap.L().Debug("Received file watcher event",
					zap.String("secrets-file", event.Name),
					zap.Any("op", event.Op.String()))
				handle(event)
				if c.eventHandled != nil {
					c.eventHandled(event.Name)
				}
			case <-retry:
				retry = nil
				if !track() {
					retry = time.After(targetWatchRetryInterval)
					continue
				}
				// Changes made while the path did not resolve or a directory was not watched were missed
				reload()
			// watch for errors
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				zap.L().Error("Error from watcher",
					zap.String("secrets-file", c.secretsPath),
					zap.Error(err))
			case <-c.watcherDone:
				zap.L().Info("Bearer token file watcher shutting down")
				return
			}
		}
	}()
	return nil
}

// readTokenFromFile reads the token from the specified key in the secrets file
func ReadTokenFromFile(secretsPath, tokenKey string) (string, error) {
	zap.L().Debug("Reading token from file",
		zap.String("path", secretsPath),
		zap.String("key", tokenKey))

	secrets, err := os.ReadFile(secretsPath)
	if err != nil {
		return "", fmt.Errorf("failed to read secrets file: %w", err)
	}

	var secretsMap map[string]any
	if err := json.Unmarshal(secrets, &secretsMap); err != nil {
		return "", fmt.Errorf("failed to unmarshal secrets: %w", err)
	}

	token, ok := secretsMap[tokenKey].(string)
	if !ok || token == "" {
		return "", fmt.Errorf("%s not found in secrets file or is empty", tokenKey)
	}

	return token, nil
}
