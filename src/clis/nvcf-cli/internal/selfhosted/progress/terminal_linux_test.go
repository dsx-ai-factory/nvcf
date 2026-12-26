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

package progress

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func newSizedTestTerminal(t *testing.T, columns, rows uint16) *os.File {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, master.Close()) })
	require.NoError(t, unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0))
	number, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	require.NoError(t, err)
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", number), os.O_RDWR|unix.O_NOCTTY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, slave.Close()) })
	require.NoError(t, unix.IoctlSetWinsize(int(slave.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Col: columns, Row: rows}))
	return slave
}

func TestTerminalRenderersUseActualTerminalDimensions(t *testing.T) {
	terminal := newSizedTestTerminal(t, 93, 31)
	require.True(t, isWriterTTY(terminal))
	require.Equal(t, &Size{Cols: 93, Rows: 31}, detectTerminalSize(terminal))
	status := NewStatusOneShotRenderer(terminal, ModelOpts{})
	require.Equal(t, 93, status.model.width)
	require.Equal(t, 31, status.model.height)
	check := NewCheckOneShotRenderer(terminal, ModelOpts{})
	require.Equal(t, 93, check.model.width)
	require.Equal(t, 31, check.model.height)
	sink, kind, err := SelectRenderer(terminal, RenderOpts{Env: map[string]string{"TERM": "xterm-256color"}})
	require.NoError(t, err)
	require.Equal(t, RendererTTYCompact, kind)
	require.NoError(t, sink.Close(), "unstarted terminal renderer must close without starting a UI")
}
