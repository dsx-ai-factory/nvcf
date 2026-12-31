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

// Package embedded holds the reviewed inputs shared by the CLI and Web planner.
package embedded

import "embed"

// Files contains the original bytes at their repository-relative paths.
// Regenerate with go run -C tools/upgrade-paths . from the repository root.
//
//go:embed docs/upgrade-paths.yaml deploy/releases/*/manifest.json docs/upgrade-paths/editions/*.json
var Files embed.FS
