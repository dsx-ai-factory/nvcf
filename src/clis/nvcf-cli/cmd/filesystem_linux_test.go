//go:build linux

// SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cmd

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"nvcf-cli/internal/selfhosted/progress"
)

func TestStatusSelectsOneShotRendererForTerminal(t *testing.T) {
	terminal, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, terminal.Close()) })
	previousPlain, previousAccessible := selfHostedPlain, selfHostedAccessible
	t.Cleanup(func() { selfHostedPlain, selfHostedAccessible = previousPlain, previousAccessible })
	selfHostedPlain, selfHostedAccessible = false, false
	require.True(t, isWriterTTY(terminal))
	renderer := selectStatusRenderer(terminal, false)
	require.IsType(t, &progress.StatusOneShotRenderer{}, renderer)
	require.NoError(t, renderer.Close())
}

func TestRelativePathsFailSafelyWhenWorkingDirectoryIsRemoved(t *testing.T) {
	stack := writeComputePlaneStack(t)
	removed := t.TempDir()
	previousStack, previousOutput := selfHostedComputePlaneStack, computePlaneRegisterOutput
	t.Cleanup(func() { selfHostedComputePlaneStack, computePlaneRegisterOutput = previousStack, previousOutput })
	selfHostedComputePlaneStack, computePlaneRegisterOutput = stack, "values.yaml"
	t.Chdir(removed)
	require.NoError(t, os.Remove(removed))
	require.Empty(t, checkoutStackDirs("fixture"))
	require.Empty(t, localStackBinDir("relative-stack"))
	require.Equal(t, filepath.Clean("relative.yaml"), resolveConfigFilePath("relative.yaml"))
	command := &cobra.Command{}
	command.SetContext(context.Background())
	_, err := prepareComputePlaneRegisterHandoff(command, "fixture")
	require.ErrorContains(t, err, "resolving output path")
	require.ErrorIs(t, err, os.ErrNotExist)
}
