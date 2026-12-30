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

package service

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-init/configs"

	"github.com/stretchr/testify/require"
)

func TestNewRootCommandShape(t *testing.T) {
	cmd := NewRootCommand(context.Background())

	if cmd.Use != "init" {
		t.Errorf("expected Use %q, got %q", "init", cmd.Use)
	}
	if !cmd.SilenceUsage {
		t.Error("expected SilenceUsage to be true")
	}
}

func TestNewRootCommandConfigFlag(t *testing.T) {
	cmd := NewRootCommand(context.Background())

	if cmd.PersistentFlags().Lookup("config") == nil {
		t.Error("expected --config persistent flag to be registered")
	}
}

func TestNewRootCommandInitConfigFields(t *testing.T) {
	cmd := NewRootCommand(context.Background())

	configType := reflect.TypeOf(configs.InitConfig{})
	for i := 0; i < configType.NumField(); i++ {
		field := configType.Field(i)
		if field.Type.Kind() == reflect.Struct {
			embedType := field.Type
			for j := 0; j < embedType.NumField(); j++ {
				envName := embedType.Field(j).Tag.Get("mapstructure")
				if envName == "" {
					continue
				}
				if cmd.Flags().Lookup(envName) == nil {
					t.Errorf("expected flag %q for field %s.%s to be registered",
						envName, field.Name, embedType.Field(j).Name)
				}
			}
			continue
		}
		envName := field.Tag.Get("mapstructure")
		if envName == "" {
			continue
		}
		if cmd.Flags().Lookup(envName) == nil {
			t.Errorf("expected flag %q for field %s to be registered", envName, field.Name)
		}
	}
}

// TestPersistentPreRunEReadsCredentialFiles checks that the worker reads settings named by
// NAME_FILE: a credential set both directly and through a file, or through a
// file that cannot be read, stops startup with an error that names the
// variable and never the value.
func TestPersistentPreRunEReadsCredentialFiles(t *testing.T) {
	const secret = "secret-value-0123456789"
	path := filepath.Join(t.TempDir(), "NVCF_WORKER_TOKEN")
	require.NoError(t, os.WriteFile(path, []byte(secret), 0o400))

	t.Setenv("NVCF_WORKER_TOKEN", secret)
	t.Setenv("NVCF_WORKER_TOKEN_FILE", path)
	cmd := NewRootCommand(context.Background())
	err := cmd.PersistentPreRunE(cmd, nil)
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN and NVCF_WORKER_TOKEN_FILE are both set")
	require.NotContains(t, err.Error(), secret)

	os.Unsetenv("NVCF_WORKER_TOKEN")
	t.Setenv("NVCF_WORKER_TOKEN_FILE", filepath.Join(t.TempDir(), "missing"))
	cmd = NewRootCommand(context.Background())
	err = cmd.PersistentPreRunE(cmd, nil)
	require.ErrorContains(t, err, "NVCF_WORKER_TOKEN_FILE")
}
