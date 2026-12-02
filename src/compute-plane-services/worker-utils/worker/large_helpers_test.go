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

// White-box unit tests for the pure helpers in large.go that do not require an
// S3 client or NVCF gRPC client.
package worker

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/zip"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/metering"
)

func TestFinishedLargeResponse(t *testing.T) {
	t.Run("happy path returns 302 with location", func(t *testing.T) {
		ch := make(chan lo.Tuple2[string, error], 1)
		ch <- lo.T2("http://example/download", error(nil))
		resp, err := finishedLargeResponse(ch)
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusFound, resp.StatusCode)
		assert.Equal(t, "http://example/download", resp.Header.Get("Location"))
		assert.Equal(t, http.NoBody, resp.Body)
	})

	t.Run("error from download url channel is propagated", func(t *testing.T) {
		wantErr := errors.New("download url failed")
		ch := make(chan lo.Tuple2[string, error], 1)
		ch <- lo.T2("", wantErr)
		resp, err := finishedLargeResponse(ch)
		assert.Nil(t, resp)
		assert.ErrorIs(t, err, wantErr)
	})
}

func TestRecordUploadStats(t *testing.T) {
	meteringEvent := metering.New(&metering.Config{}, "req", "sub", "nca", nil)
	meteringEvent.InferenceSize = 100
	recordUploadStats(time.Now().Add(-1*time.Second), meteringEvent, 250)
	// Stats accumulate onto the metering event's inference size.
	assert.Equal(t, int64(350), meteringEvent.InferenceSize)
}

// readZip returns the archive members of data keyed by name.
func readZip(t *testing.T, data []byte) map[string]string {
	t.Helper()

	reader, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	require.NoError(t, err)

	members := map[string]string{}
	for _, f := range reader.File {
		rc, err := f.Open()
		require.NoError(t, err)
		content, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		members[f.Name] = string(content)
	}
	return members
}

func TestWriteResponseZip(t *testing.T) {
	t.Run("includes response and regular artifacts", func(t *testing.T) {
		responseDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(responseDir, "a.txt"), []byte("a"), 0600))
		require.NoError(t, os.Mkdir(filepath.Join(responseDir, "sub"), 0700))
		require.NoError(t, os.WriteFile(filepath.Join(responseDir, "sub", "b.txt"), []byte("b"), 0600))

		var out bytes.Buffer
		err := writeResponseZip(&out, "req-1", strings.NewReader("body"), responseDir, []string{
			filepath.Join(responseDir, "a.txt"),
			filepath.Join(responseDir, "sub", "b.txt"),
		})
		require.NoError(t, err)

		assert.Equal(t, map[string]string{
			"req-1.response": "body",
			"a.txt":          "a",
			"sub/b.txt":      "b",
		}, readZip(t, out.Bytes()))
	})

	t.Run("does not follow artifact symlinks", func(t *testing.T) {
		outside := t.TempDir()
		secretFile := filepath.Join(outside, "secret")
		require.NoError(t, os.WriteFile(secretFile, []byte("secret"), 0600))

		responseDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(responseDir, "a.txt"), []byte("a"), 0600))
		require.NoError(t, os.Symlink(secretFile, filepath.Join(responseDir, "leak")))

		// The symlink is passed in directly to cover a file swapped after the
		// artifact scan.
		var out bytes.Buffer
		err := writeResponseZip(&out, "req-1", strings.NewReader("body"), responseDir, []string{
			filepath.Join(responseDir, "a.txt"),
			filepath.Join(responseDir, "leak"),
		})
		require.Error(t, err)
		assert.NotContains(t, out.String(), "secret")
	})

	t.Run("skips non-regular artifacts", func(t *testing.T) {
		responseDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(responseDir, "a.txt"), []byte("a"), 0600))
		require.NoError(t, syscall.Mkfifo(filepath.Join(responseDir, "pipe"), 0600))

		var out bytes.Buffer
		err := writeResponseZip(&out, "req-1", strings.NewReader("body"), responseDir, []string{
			filepath.Join(responseDir, "a.txt"),
			filepath.Join(responseDir, "pipe"),
		})
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			"req-1.response": "body",
			"a.txt":          "a",
		}, readZip(t, out.Bytes()))
	})

	t.Run("rejects a symlinked response directory", func(t *testing.T) {
		outside := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0600))

		linked := filepath.Join(t.TempDir(), "req-1")
		require.NoError(t, os.Symlink(outside, linked))

		var out bytes.Buffer
		err := writeResponseZip(&out, "req-1", strings.NewReader("body"), linked, []string{
			filepath.Join(linked, "secret"),
		})
		require.Error(t, err)
		assert.NotContains(t, out.String(), "secret")
	})
}
