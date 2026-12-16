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

package reval

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// Hostname limits checked on the raw host string, before net/http converts it
// with IDNA. The Punycode encoders in golang.org/x/net/idna and the standard
// library do quadratic work on long Unicode labels
// (https://github.com/golang/go/issues/82374,
// https://github.com/golang/go/issues/83033), and net/http runs them before
// the safe dialer and before CheckRedirect. The checks below are linear.
const (
	// maxHostnameBytes is the DNS limit for a name in text form, without the
	// optional trailing root dot.
	maxHostnameBytes = 253
	// maxLabelBytes is the DNS limit for one label. It applies to the raw
	// UTF-8 bytes, so it is also the cap for a non-ASCII label that IDNA must
	// convert with Punycode. A Punycode label must fit in 63 bytes including
	// the "xn--" prefix, so it encodes at most 59 code points, and each
	// non-ASCII code point takes at least 2 UTF-8 bytes. 63 bytes keeps
	// realistic IDN labels (21 CJK or 31 accented Latin characters) and bounds
	// encoder work per label to a few dozen code points. Rare labels whose
	// UTF-8 form is longer than their Punycode form are rejected; the "xn--"
	// form of those labels still works.
	maxLabelBytes = 63
)

// errInvalidHostname marks a host that fails the length checks. Its messages
// never include the host, which may be large or carry user data.
var errInvalidHostname = errors.New("invalid hostname")

// validateHostname checks the raw host from url.URL.Hostname against the DNS
// length limits. Labels are split on ASCII dots only. IDNA also treats some
// Unicode full stops as separators, so this split never yields labels shorter
// than the ones IDNA sees, and the check errs on the side of rejection.
func validateHostname(host string) error {
	name := strings.TrimSuffix(host, ".")
	if len(name) > maxHostnameBytes {
		return fmt.Errorf("%w: %d bytes exceeds the %d-byte limit",
			errInvalidHostname, len(name), maxHostnameBytes)
	}
	for i := 0; ; i++ {
		label, rest, more := strings.Cut(name, ".")
		if len(label) > maxLabelBytes {
			return fmt.Errorf("%w: label %d is %d bytes, exceeds the %d-byte limit",
				errInvalidHostname, i+1, len(label), maxLabelBytes)
		}
		if !more {
			return nil
		}
		name = rest
	}
}

// hostValidatingTransport rejects requests and redirects to hosts that fail
// validateHostname before net/http converts them with IDNA. net/http converts
// a redirect target while it copies headers, before CheckRedirect runs, so the
// Location header is checked here on the response that carries it.
type hostValidatingTransport struct {
	next http.RoundTripper
}

func (t hostValidatingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := validateHostname(req.URL.Hostname()); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, fmt.Errorf("request host: %w", err)
	}
	resp, err := t.next.RoundTrip(req)
	if err != nil || !isFollowedRedirect(resp.StatusCode) {
		return resp, err
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		return resp, nil
	}
	target, err := req.URL.Parse(loc)
	if err != nil {
		// net/http reports the parse error itself without converting the host.
		return resp, nil
	}
	if err := validateHostname(target.Hostname()); err != nil {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("redirect host: %w", err)
	}
	return resp, nil
}

// isFollowedRedirect reports whether net/http's Client follows a response with
// this status code.
func isFollowedRedirect(code int) bool {
	switch code {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	}
	return false
}
