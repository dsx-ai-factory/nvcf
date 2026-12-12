/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

// Package token provides token caching and refresh utilities for worker clients.
package token

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"
	"golang.org/x/oauth2"
)

// MountedTokenPathEnvKey is the environment variable that may override the mounted JWT path.
const MountedTokenPathEnvKey = "NVCF_TOKEN_FILE_PATH"

// DefaultMountedTokenPath is where the cluster agent projects the worker ServiceAccount token.
const DefaultMountedTokenPath = "/var/run/secrets/tokens/token"

// MountedTokenRoot is the only directory a mounted JWT may be read from. A token path (the
// MountedTokenPathEnvKey override or the default) that resolves outside this directory is
// ignored. Tests may replace it.
var MountedTokenRoot = "/var/run/secrets/tokens/"

// ErrNoMountedToken is returned by NewMountedJWTSource when no usable mounted JWT exists:
// the file is missing, is not a regular file under MountedTokenRoot, or does not contain a JWS.
// Callers should fall back to the bootstrap token.
var ErrNoMountedToken = errors.New("no mounted JWT token available")

// MountedJWTTokenSource reads a projected ServiceAccount Token (PSAT) from a fixed mount
// path. It implements oauth2.TokenSource.
//
// The file is re-read on every Token() call so that kubelet token rotation is
// picked up automatically without a process restart.
type MountedJWTTokenSource struct {
	path string
}

// NewMountedJWTSource returns a MountedJWTTokenSource for the mounted JWT, or
// ErrNoMountedToken when none is usable. Any other error is an I/O failure on an
// otherwise valid path and should not be treated as "no token mounted".
//
// The kubelet rotates a projected token by pointing the ..data link at a new timestamped
// directory and then deleting the old one, so a lookup that overlaps a rotation can see a
// missing file. A missing file is looked up again a few times before it counts as absent.
func NewMountedJWTSource() (*MountedJWTTokenSource, error) {
	override := os.Getenv(MountedTokenPathEnvKey)
	for trial := 1; ; trial++ {
		src, err := loadMountedJWTSource(override)
		if !errors.Is(err, errMountedTokenMissing) {
			return src, err
		}
		if trial >= mountedTokenResolveTrials {
			return nil, ErrNoMountedToken
		}
		time.Sleep(mountedTokenResolveDelay)
	}
}

// errMountedTokenMissing marks a lookup that found no file; NewMountedJWTSource retries it.
var errMountedTokenMissing = errors.New("mounted JWT file missing")

// Tests may replace these.
var (
	evalSymlinks              = filepath.EvalSymlinks
	statFile                  = os.Stat
	readFile                  = os.ReadFile
	mountedTokenResolveDelay  = 50 * time.Millisecond
	mountedTokenResolveTrials = 3
)

func loadMountedJWTSource(override string) (*MountedJWTTokenSource, error) {
	path, err := resolveMountedTokenPath(override)
	if err != nil {
		return nil, err
	}
	info, err := statFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errMountedTokenMissing
		}
		return nil, fmt.Errorf("stat mounted JWT: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, ErrNoMountedToken
	}
	raw, err := readContainedToken(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errMountedTokenMissing
		}
		if errors.Is(err, errMountedTokenOutsideRoot) {
			return nil, ErrNoMountedToken
		}
		return nil, fmt.Errorf("read mounted JWT: %w", err)
	}
	if _, err := parseJWTExpiry(strings.TrimSpace(string(raw))); err != nil {
		zap.L().Warn("mounted token file does not contain a JWT; treating as not mounted",
			zap.String("path", path), zap.Error(err))
		return nil, ErrNoMountedToken
	}
	return &MountedJWTTokenSource{path: path}, nil
}

// defaultMountedTokenPath is DefaultMountedTokenPath; tests may replace it.
var defaultMountedTokenPath = DefaultMountedTokenPath

// resolveMountedTokenPath returns the path to read, enforcing that the override, or the
// default path when there is none, stays within MountedTokenRoot after symlink resolution.
func resolveMountedTokenPath(override string) (string, error) {
	candidate := override
	if candidate == "" {
		candidate = defaultMountedTokenPath
	}
	// An absolute path keeps the containment check valid for a relative override; filepath.Abs also cleans it.
	cleaned, err := filepath.Abs(candidate)
	if err != nil {
		return "", fmt.Errorf("resolve mounted JWT path: %w", err)
	}
	resolved, err := evalSymlinks(cleaned)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", errMountedTokenMissing
		}
		return "", fmt.Errorf("resolve mounted JWT path: %w", err)
	}
	if !withinMountedTokenRoot(resolved) {
		zap.L().Warn("ignoring mounted token path outside the allowed directory",
			zap.String("path", candidate), zap.String("allowedRoot", MountedTokenRoot))
		return "", ErrNoMountedToken
	}
	// Return the path as given, not the resolved one: kubelet rotates a projected token by
	// swapping a timestamped directory behind the ..data symlink and deleting the old one, so a
	// resolved path stops existing after the first rotation.
	return cleaned, nil
}

// withinMountedTokenRoot reports whether resolved, a symlink-free path, lies under MountedTokenRoot.
func withinMountedTokenRoot(resolved string) bool {
	root, err := filepath.EvalSymlinks(filepath.Clean(MountedTokenRoot))
	if err != nil {
		root = filepath.Clean(MountedTokenRoot)
	}
	return strings.HasPrefix(resolved, strings.TrimSuffix(root, "/")+"/")
}

// errMountedTokenOutsideRoot is returned by Token when the token path no longer resolves under MountedTokenRoot.
var errMountedTokenOutsideRoot = errors.New("mounted JWT path resolves outside the allowed directory")

// readContainedToken resolves path again before each read, so a symlink retargeted after construction cannot lead
// the read outside MountedTokenRoot. It resolves the path as given, which keeps kubelet ..data rotation working.
func readContainedToken(path string) ([]byte, error) {
	resolved, err := evalSymlinks(path)
	if err != nil {
		return nil, err
	}
	if !withinMountedTokenRoot(resolved) {
		return nil, errMountedTokenOutsideRoot
	}
	return readFile(resolved)
}

// Token reads the mounted JWT and returns it as an oauth2.Token.
// The expiry is parsed from the JWT exp claim so the token source signals
// rotation at the right time. Content that is not a JWT is an error. A read that overlaps a
// kubelet rotation and finds no file is retried like the lookup in NewMountedJWTSource.
func (s *MountedJWTTokenSource) Token() (*oauth2.Token, error) {
	raw, err := readContainedToken(s.path)
	for trial := 1; errors.Is(err, os.ErrNotExist) && trial < mountedTokenResolveTrials; trial++ {
		time.Sleep(mountedTokenResolveDelay)
		raw, err = readContainedToken(s.path)
	}
	if err != nil {
		return nil, fmt.Errorf("read mounted JWT: %w", err)
	}
	jwtStr := strings.TrimSpace(string(raw))

	expiry, err := parseJWTExpiry(jwtStr)
	if err != nil {
		return nil, fmt.Errorf("mounted JWT is not a valid token: %w", err)
	}

	return &oauth2.Token{
		AccessToken: jwtStr,
		Expiry:      expiry,
	}, nil
}

// parseJWTExpiry checks compact JWS syntax and extracts the exp claim without verifying the
// signature: three base64url segments (no padding, CR or LF; header and signature non-empty), a
// JSON object header and a payload with exp.
func parseJWTExpiry(jwtStr string) (time.Time, error) {
	parts := strings.Split(jwtStr, ".")
	if len(parts) != 3 {
		return time.Time{}, fmt.Errorf("not a JWT: expected 3 parts, got %d", len(parts))
	}
	// The base64 decoder skips CR and LF, so check the alphabet before decoding.
	for _, part := range parts {
		if !isBase64URL(part) {
			return time.Time{}, errors.New("not a JWT: segment is not base64url")
		}
	}
	header, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return time.Time{}, fmt.Errorf("decode JWT header: %w", err)
	}
	var headerFields map[string]json.RawMessage
	if err := json.Unmarshal(header, &headerFields); err != nil {
		return time.Time{}, fmt.Errorf("unmarshal JWT header: %w", err)
	}
	if headerFields == nil {
		return time.Time{}, errors.New("JWT header is not a JSON object")
	}
	if parts[0] == "" || parts[2] == "" {
		return time.Time{}, errors.New("JWT has an empty header or signature")
	}
	if _, err := base64.RawURLEncoding.DecodeString(parts[2]); err != nil {
		return time.Time{}, fmt.Errorf("decode JWT signature: %w", err)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, fmt.Errorf("decode JWT payload: %w", err)
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return time.Time{}, fmt.Errorf("unmarshal JWT claims: %w", err)
	}
	if claims.Exp == 0 {
		return time.Time{}, fmt.Errorf("JWT has no exp claim")
	}
	return time.Unix(claims.Exp, 0), nil
}

// isBase64URL reports whether s uses only the unpadded base64url alphabet.
func isBase64URL(s string) bool {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}
