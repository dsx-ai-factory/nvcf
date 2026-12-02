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

package clusterdump

import (
	"os"
	"path/filepath"
)

// RenderDirectory writes the deep dump as a directory tree rooted at dir. Files
// are written 0600 because a dump may contain sensitive material even after
// redaction. Every write is resolved beneath dir, so neither object names
// from the cluster nor symlinks inside dir can place files outside it.
func RenderDirectory(dir string, d Dump) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	return writeDumpTree(d, func(rel string, body []byte) error {
		name := filepath.FromSlash(rel)
		if parent := filepath.Dir(name); parent != "." {
			if err := root.MkdirAll(parent, 0o755); err != nil {
				return err
			}
		}
		return root.WriteFile(name, body, 0o600)
	})
}
