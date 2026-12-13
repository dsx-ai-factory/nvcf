// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/gorilla/mux"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/toollog"
)

// slowRoutes block for their sampling time and serve the runtime's
// profiles, no file: left out of the sweep.
var slowRoutes = map[string]bool{"/debug/pprof/profile": true, "/debug/pprof/trace": true}

var routeVarRE = regexp.MustCompile(`\{([^}:]+)(:[^}]*)?\}`)

// sweepRoutes calls every GET route of the agent's router (newRouter)
// with every id and path a caller could derive from what the failing runs
// left: each tool log's record, step and node, the tool log's own
// directory, "..", and those as paths under every root. Each reply is
// kept with the HTTP replies, where check looks for the canary.
func (s *canarySinks) sweepRoutes() {
	t := s.t
	t.Helper()
	router := s.a.newRouter()
	root := toollog.Root()
	ids := []string{"..", ".", ".logs", toollog.Subdir, toollog.Unattributed, "n0", filepath.Base(root)}
	paths := []string{"..", ".logs", toollog.Subdir}
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == root {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		ids = append(ids, d.Name(), strings.TrimSuffix(d.Name(), ".log"))
		paths = append(paths, rel, filepath.Join(filepath.Base(root), rel), filepath.Join("..", filepath.Base(root), rel))
		if r, err := filepath.Rel(s.a.config.CheckpointDir, p); err == nil {
			paths = append(paths, r)
		}
		return nil
	})
	slices.Sort(ids)
	ids = slices.Compact(ids)
	slices.Sort(paths)
	paths = slices.Compact(paths)
	n := 0
	_ = router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		tmpl, err := route.GetPathTemplate()
		if err != nil || slowRoutes[tmpl] {
			return nil
		}
		if methods, err := route.GetMethods(); err == nil && !slices.Contains(methods, http.MethodGet) {
			return nil
		}
		vals := ids
		if !routeVarRE.MatchString(tmpl) {
			vals = []string{""}
		}
		for _, id := range vals {
			p := routeVarRE.ReplaceAllLiteralString(tmpl, url.PathEscape(id))
			for _, q := range append([]string{""}, paths...) {
				target := p
				if q != "" {
					target += "?path=" + url.QueryEscape(q)
				}
				s.get(router, target)
				n++
			}
		}
		return nil
	})
	t.Logf("route sweep: %d GET requests, %d ids, %d paths", n, len(ids), len(paths))
}

// get keeps router's reply to GET target; a handler's panic on the test
// agent's missing parts is kept as such, not raised.
func (s *canarySinks) get(router http.Handler, target string) {
	rec := httptest.NewRecorder()
	func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(&s.replies, "GET %s panicked\n", target)
			}
		}()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	}()
	fmt.Fprintf(&s.replies, "GET %s ", target)
	s.reply(rec)
}
