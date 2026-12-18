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

// Package secretinput takes a secret from the operator for one run. The
// secret comes from the terminal with echo off, or from standard input. It
// is never read from a file or from the environment, so nothing is left on
// the workstation when the run ends.
package secretinput

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"golang.org/x/term"
)

// ErrNoTerminal reports that the process has no terminal to ask on.
var ErrNoTerminal = errors.New("no terminal")

// maxLine bounds what Line reads.
const maxLine = 4096

// Line returns the first line of r without its line ending.
func Line(r io.Reader) ([]byte, error) {
	line, err := bufio.NewReader(io.LimitReader(r, maxLine+2)).ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	line = bytes.TrimRight(line, "\r\n")
	if len(line) > maxLine {
		return nil, fmt.Errorf("the first line is longer than %d bytes", maxLine)
	}
	return line, nil
}

// IsTerminal reports whether f is a terminal.
func IsTerminal(f *os.File) bool { return term.IsTerminal(int(f.Fd())) }

// Prompt writes prompt to the controlling terminal and reads one line from
// it with echo off. It uses the terminal and not the standard streams, so
// the prompt shows when output is redirected and never ends up in a report
// or a pipe. An interrupt puts the terminal back before the process exits
// with status 130.
func Prompt(prompt string) ([]byte, error) {
	input, output := "/dev/tty", "/dev/tty"
	if runtime.GOOS == "windows" {
		input, output = "CONIN$", "CONOUT$"
	}
	tty, err := os.OpenFile(input, os.O_RDWR, 0)
	if err != nil {
		return nil, ErrNoTerminal
	}
	defer func() { _ = tty.Close() }()
	display := tty
	if input != output {
		display, err = os.OpenFile(output, os.O_WRONLY, 0)
		if err != nil {
			return nil, ErrNoTerminal
		}
		defer func() { _ = display.Close() }()
	}
	fd := int(tty.Fd())
	state, err := term.GetState(fd)
	if err != nil {
		return nil, ErrNoTerminal
	}

	interrupted := make(chan os.Signal, 1)
	answered := make(chan struct{})
	signal.Notify(interrupted, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case <-interrupted:
			_ = term.Restore(fd, state)
			_, _ = fmt.Fprintln(display)
			os.Exit(130)
		case <-answered:
		}
	}()

	defer signal.Stop(interrupted)
	defer close(answered)
	// The caller can send a password as soon as it sees the prompt.
	// Keep signals enabled so Ctrl-C also works before ReadPassword starts.
	if err := disableEcho(fd); err != nil {
		return nil, err
	}
	defer func() { _ = term.Restore(fd, state) }()
	if _, err := fmt.Fprint(display, prompt); err != nil {
		return nil, fmt.Errorf("write terminal prompt: %w", err)
	}
	secret, err := term.ReadPassword(fd)
	_, _ = fmt.Fprintln(display)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read from the terminal: %w", err)
	}
	return secret, nil
}
