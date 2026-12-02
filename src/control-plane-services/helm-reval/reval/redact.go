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
	"regexp"
)

// urlQueryRe matches the query string of an http or https URL in error text.
var urlQueryRe = regexp.MustCompile(`(?i)(https?://[^\s"'?#]*)\?[^\s"'#]*`)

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
	redacted := urlQueryRe.ReplaceAllString(msg, "${1}?REDACTED")
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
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
