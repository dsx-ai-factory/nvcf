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
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

// urlSchemeRe finds the start of an http or https URL in error text.
var urlSchemeRe = regexp.MustCompile(`(?i)https?://`)

// locationHeaderRe finds the Location header value that net/http quotes with
// %q when it cannot parse a redirect target. The parse error is formatted with
// %v, so it is not in the error chain, and a relative value has no scheme.
var locationHeaderRe = regexp.MustCompile(`Location header ("(?:[^"\\]|\\.)*")`)

// unquotedURLTrailer holds punctuation that is left after an unquoted URL
// when it ends the URL's whitespace-delimited run, such as the closing
// parenthesis or the colon before an error cause.
const unquotedURLTrailer = `.,:;!)]}>'"`

// redactedError keeps the error chain for errors.Is and errors.As while its
// text has URL query strings removed.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// redactURLQueries returns err with every URL query string in its text
// replaced, or err itself when its text has none.
func redactURLQueries(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := redactURLQueryText(redactLocationHeaderQueries(redactURLErrorQueries(msg, err)))
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}

// redactURLErrorQueries replaces the query of each *url.Error URL in the
// chain of err where msg quotes it. When a CheckRedirect function fails,
// net/http reports the raw Location header, which can be relative and so
// lack the scheme that redactURLQueryText looks for.
func redactURLErrorQueries(msg string, err error) string {
	if err == nil {
		return msg
	}
	if uerr, ok := err.(*url.Error); ok {
		if i := strings.IndexByte(uerr.URL, '?'); i >= 0 {
			msg = strings.ReplaceAll(msg, strconv.Quote(uerr.URL), strconv.Quote(uerr.URL[:i]+"?REDACTED"))
		}
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		msg = redactURLErrorQueries(msg, e.Unwrap())
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			msg = redactURLErrorQueries(msg, inner)
		}
	}
	return msg
}

// redactLocationHeaderQueries replaces the query of each Location header value
// that net/http failed to parse, everywhere msg quotes that value. The
// url.Parse error repeats the value without its fragment.
func redactLocationHeaderQueries(msg string) string {
	for _, m := range locationHeaderRe.FindAllStringSubmatch(msg, -1) {
		loc, err := strconv.Unquote(m[1])
		if err != nil {
			continue
		}
		withoutFragment, _, _ := strings.Cut(loc, "#")
		for _, v := range []string{loc, withoutFragment} {
			if i := strings.IndexByte(v, '?'); i >= 0 {
				msg = strings.ReplaceAll(msg, strconv.Quote(v), strconv.Quote(v[:i]+"?REDACTED"))
			}
		}
	}
	return msg
}

// redactURLQueryText replaces everything from the first "?" of each http or
// https URL in s to the end of that URL with "?REDACTED". The fragment goes
// with the query. The end of a URL depends on the character before it, so a
// query that holds quotes or apostrophes is never cut short:
//
//   - After a double quote, as in a *url.Error or an ORAS error, which both
//     quote with %q, the URL ends at the next double quote that is not
//     escaped with a backslash.
//   - Otherwise the URL ends at the next whitespace, less any trailing
//     punctuation from unquotedURLTrailer.
//
// A URL without an end runs to the end of s.
func redactURLQueryText(s string) string {
	var b strings.Builder
	pos := 0
	for pos < len(s) {
		loc := urlSchemeRe.FindStringIndex(s[pos:])
		if loc == nil {
			break
		}
		start := pos + loc[0]
		end := urlEnd(s, start, pos+loc[1])
		q := strings.IndexByte(s[start:end], '?')
		if q < 0 {
			b.WriteString(s[pos:end])
		} else {
			b.WriteString(s[pos : start+q])
			b.WriteString("?REDACTED")
		}
		pos = end
	}
	if pos == 0 {
		return s
	}
	b.WriteString(s[pos:])
	return b.String()
}

// urlEnd returns the index just past the URL that starts at start in s. The
// scheme ends at from.
func urlEnd(s string, start, from int) int {
	if start > 0 && s[start-1] == '"' {
		for i := from; i < len(s); i++ {
			switch s[i] {
			case '\\':
				i++
			case '"':
				return i
			}
		}
		return len(s)
	}
	end := len(s)
	if i := strings.IndexFunc(s[from:], unicode.IsSpace); i >= 0 {
		end = from + i
	}
	for end > from && strings.IndexByte(unquotedURLTrailer, s[end-1]) >= 0 {
		end--
	}
	return end
}

// redactingTransport removes URL query strings from the errors that a
// RoundTrip or a response body read returns. It sits directly below otelhttp,
// which records those errors as span status. A body read can fail with the
// cancellation cause of the request context, and ORAS cancels a copy with an
// error that names another request's URL, such as a presigned redirect.
type redactingTransport struct {
	next http.RoundTripper
}

func (t redactingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil {
		return resp, redactURLQueries(err)
	}
	if _, ok := resp.Body.(io.Writer); !ok && resp.Body != nil {
		resp.Body = redactingBody{resp.Body}
	}
	return resp, nil
}

type redactingBody struct {
	io.ReadCloser
}

func (b redactingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	return n, redactURLQueries(err)
}

func (b redactingBody) Close() error {
	return redactURLQueries(b.ReadCloser.Close())
}
