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

// Command wasm exposes the shared planner to a browser or Node.js.
package main

import (
	"encoding/json"
	"io"
	"strings"
	"syscall/js"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor/embedded"
)

func main() {
	c, err := advisor.Load(embedded.Files)
	if err != nil {
		js.Global().Set("upgradeError", err.Error())
		return
	}
	catalog, err := json.Marshal(struct {
		Versions []string `json:"versions"`
		Version  string   `json:"catalog_version"`
		Digest   string   `json:"digest"`
	}{c.Versions(), c.Version, c.Digest})
	if err != nil {
		js.Global().Set("upgradeError", err.Error())
		return
	}
	js.Global().Set("upgradeCatalog", js.FuncOf(func(js.Value, []js.Value) any { return string(catalog) }))
	js.Global().Set("upgradePlan", renderer(c, func(r advisor.Result) string {
		raw, err := json.Marshal(r)
		if err != nil {
			return ""
		}
		return string(raw)
	}))
	js.Global().Set("upgradeMarkdown", renderer(c, advisor.Markdown))
	select {}
}

// A malformed call to the bridge returns null. Unknown release names
// are valid requests and return the planner's full invalid-input result.
func renderer(c *advisor.Catalog, render func(advisor.Result) string) js.Func {
	return js.FuncOf(func(_ js.Value, args []js.Value) any {
		if len(args) != 1 || args[0].Type() != js.TypeString {
			return nil
		}
		var request advisor.Request
		decoder := json.NewDecoder(strings.NewReader(args[0].String()))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF || request.From == "" || request.To == "" {
			return nil
		}
		return render(advisor.Plan(c, request))
	})
}
