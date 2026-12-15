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

package httpsafe

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// TestEveryHTTPClientIsGuarded scans the CLI's non-test Go sources, including
// the e2e helper packages, and fails when a function builds an http.Client
// without the redirect guard or uses the unguarded package-level helpers of
// net/http. _test.go files are not scanned: they only talk to local test
// servers with test credentials. bazel test cannot place the sources of the
// CLI's other packages in the runfiles, so the test skips there; the
// build-test workflow runs it with go test.
func TestEveryHTTPClientIsGuarded(t *testing.T) {
	if os.Getenv("TEST_SRCDIR") != "" {
		t.Skip("module sources are not in Bazel runfiles; the build-test workflow runs this with go test")
	}
	_, self, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(self), "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Skipf("module root not found at %s", root)
	}

	var violations []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			switch rel {
			case "vendor", "testdata", filepath.Join("internal", "httpsafe"):
				return filepath.SkipDir
			}
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		violations = append(violations, unguardedClients(fset, rel, file)...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range violations {
		t.Error(v)
	}
}

func unguardedClients(fset *token.FileSet, rel string, file *ast.File) []string {
	var out []string
	pos := func(n ast.Node) string { return rel + ":" + strconv.Itoa(fset.Position(n.Pos()).Line) }

	// Package-level helpers that always use the unguarded default client.
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "http" {
			switch sel.Sel.Name {
			case "DefaultClient", "Get", "Post", "Head", "PostForm":
				out = append(out, pos(sel)+": uses http."+sel.Sel.Name+"; use httpsafe.NewClient")
			}
		}
		return true
	})

	// Every declaration that builds an http.Client must also apply the guard.
	for _, decl := range file.Decls {
		if !buildsHTTPClient(decl) || callsGuard(decl) {
			continue
		}
		out = append(out, pos(decl)+": builds an http.Client without httpsafe.NewTransport or httpsafe.NewClient")
	}
	return out
}

func buildsHTTPClient(n ast.Node) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		lit, ok := n.(*ast.CompositeLit)
		if !ok {
			return true
		}
		if sel, ok := lit.Type.(*ast.SelectorExpr); ok && sel.Sel.Name == "Client" {
			if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "http" {
				found = true
			}
		}
		return !found
	})
	return found
}

func callsGuard(n ast.Node) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "httpsafe" &&
			(sel.Sel.Name == "NewTransport" || sel.Sel.Name == "NewClient") {
			found = true
		}
		return !found
	})
	return found
}
