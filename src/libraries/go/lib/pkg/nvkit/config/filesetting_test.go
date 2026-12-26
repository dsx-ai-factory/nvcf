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

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fileEnvTestConfig struct {
	Token  string `mapstructure:"NVCF_WORKER_TOKEN"`
	Region string `mapstructure:"REGION"`
}

// loadFileEnvTestConfig wires a command the way the NVCF workers do: flags
// named after their environment variables, bound with no prefix, then
// ApplyFileEnvs, then Unmarshal.
func loadFileEnvTestConfig(t *testing.T, setFlags map[string]string) (fileEnvTestConfig, error) {
	t.Helper()
	cmd := &cobra.Command{Use: "worker"}
	cmd.Flags().String("NVCF_WORKER_TOKEN", "", "")
	cmd.Flags().String("REGION", "", "")
	for k, val := range setFlags {
		require.NoError(t, cmd.Flags().Set(k, val))
	}
	v, err := InitConfig(cmd, "", filepath.Join(t.TempDir(), "nvkit"), "")
	require.NoError(t, err)
	cmd.Flags().VisitAll(func(f *pflag.Flag) { v.MustBindEnv(f.Name) })
	if err := ApplyFileEnvs(v, cmd.Flags()); err != nil {
		return fileEnvTestConfig{}, err
	}
	var cfg fileEnvTestConfig
	require.NoError(t, v.Unmarshal(&cfg))
	return cfg, nil
}

func writeSettingFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "setting")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o400))
	return path
}

func TestApplyFileEnvsReadsSettingFromFile(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{name: "plain", content: "token-from-file", want: "token-from-file"},
		{name: "trailing newline", content: "token-from-file\n", want: "token-from-file"},
		{name: "trailing CRLF", content: "token-from-file\r\n", want: "token-from-file"},
		{name: "only one newline removed", content: "token\n\n", want: "token\n"},
		{name: "bare trailing carriage return kept", content: "token\r", want: "token\r"},
		{name: "only the CRLF removed", content: "token\r\r\n", want: "token\r"},
		{name: "carriage return after newline kept", content: "token\n\r", want: "token\n\r"},
		{name: "inner newline kept", content: "line1\nline2", want: "line1\nline2"},
		{name: "empty", content: "", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("NVCF_WORKER_TOKEN_FILE", writeSettingFile(t, tt.content))
			t.Setenv("REGION", "us-west-2")
			cfg, err := loadFileEnvTestConfig(t, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Token)
			assert.Equal(t, "us-west-2", cfg.Region, "settings without a file are unchanged")
		})
	}
}

func TestApplyFileEnvsWithoutFileUsesEnvironment(t *testing.T) {
	t.Setenv("NVCF_WORKER_TOKEN", "token-from-env")
	cfg, err := loadFileEnvTestConfig(t, nil)
	require.NoError(t, err)
	assert.Equal(t, "token-from-env", cfg.Token)
}

// TestApplyFileEnvsErrors checks that a setting given a file that cannot be
// used stops the process instead of starting without it, and that no error
// reveals a value.
func TestApplyFileEnvsErrors(t *testing.T) {
	const secret = "secret-value-0123456789"
	tests := []struct {
		name     string
		env      map[string]string
		flags    map[string]string
		fileBody *string
		wantErr  string
	}{
		{
			name:     "also set in the environment",
			env:      map[string]string{"NVCF_WORKER_TOKEN": secret},
			fileBody: func() *string { s := secret; return &s }(),
			wantErr:  "NVCF_WORKER_TOKEN and NVCF_WORKER_TOKEN_FILE are both set",
		},
		{
			name:     "also set on the command line",
			flags:    map[string]string{"NVCF_WORKER_TOKEN": secret},
			fileBody: func() *string { s := secret; return &s }(),
			wantErr:  "are both set",
		},
		{
			name:    "missing file",
			env:     map[string]string{"NVCF_WORKER_TOKEN_FILE": "/nonexistent/nvcf/credential"},
			wantErr: "NVCF_WORKER_TOKEN_FILE: open setting file",
		},
		{
			name:    "empty path",
			env:     map[string]string{"NVCF_WORKER_TOKEN_FILE": ""},
			wantErr: "NVCF_WORKER_TOKEN_FILE: empty file path",
		},
		{
			name:     "too large",
			fileBody: func() *string { s := strings.Repeat("a", maxSettingFileSize+1); return &s }(),
			wantErr:  "larger than",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, val := range tt.env {
				t.Setenv(k, val)
			}
			if tt.fileBody != nil {
				t.Setenv("NVCF_WORKER_TOKEN_FILE", writeSettingFile(t, *tt.fileBody))
			}
			_, err := loadFileEnvTestConfig(t, tt.flags)
			require.ErrorContains(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), secret, "errors must not contain the value")
		})
	}
}

func TestApplyFileEnvsReportsEverySetting(t *testing.T) {
	t.Setenv("NVCF_WORKER_TOKEN_FILE", "/nonexistent/token")
	t.Setenv("REGION_FILE", "/nonexistent/region")
	_, err := loadFileEnvTestConfig(t, nil)
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN_FILE")
	require.ErrorContains(t, err, "REGION_FILE")
}

func TestApplyFileEnvsMapsFlagNamesToEnvironment(t *testing.T) {
	cmd := &cobra.Command{Use: "svc"}
	cmd.Flags().String("db.password-key", "", "")
	v, err := InitConfig(cmd, "", filepath.Join(t.TempDir(), "nvkit"), "")
	require.NoError(t, err)
	t.Setenv("DB_PASSWORD_KEY_FILE", writeSettingFile(t, "pw"))
	require.NoError(t, ApplyFileEnvs(v, cmd.Flags()))
	assert.Equal(t, "pw", v.GetString("db.password-key"))
}
