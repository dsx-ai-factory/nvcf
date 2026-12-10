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
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// RenderDirectory writes the deep dump as a directory tree rooted at dir. Files
// are written 0600 because a dump may contain sensitive material even after
// redaction.
func RenderDirectory(dir string, d Dump) error {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}

	return writeDumpTree(d, func(rel string, body []byte) error {
		full := filepath.Join(absDir, filepath.FromSlash(rel))
		cleanFull := filepath.Clean(full)

		if cleanFull != absDir && !strings.HasPrefix(cleanFull, absDir+string(filepath.Separator)) {
			return fmt.Errorf("path escapes dump directory: %s", rel)
		}

		if err := os.MkdirAll(filepath.Dir(cleanFull), 0o755); err != nil {
			return err
		}
		return os.WriteFile(cleanFull, body, 0o600)
	})
}
