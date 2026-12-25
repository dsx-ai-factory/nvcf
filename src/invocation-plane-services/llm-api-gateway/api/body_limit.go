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

package api

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net/http"

	echo "github.com/labstack/echo/v4"
)

// errBodyTooLargeUnread is the 413 for a declared length over the limit,
// returned before any body byte is read. Clients get the same reply as for a
// body that passes the limit while it is read.
var errBodyTooLargeUnread = echo.NewHTTPError(http.StatusRequestEntityTooLarge)

// bufferRequestBody reads the request body up to limit bytes and replaces it
// with the buffered copy, so later readers never see more than limit bytes. It
// returns 413 for larger bodies. A limit of zero or less disables the size check,
// but the body is still read here so a read failure is handled in one place.
// Read failures keep the cause internal; a timed-out read returns 408.
func bufferRequestBody(req *http.Request, limit int64) error {
	if req == nil || req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	if limit <= 0 {
		_, err := captureRequestBody(req)
		return err
	}
	if req.ContentLength > limit {
		return errBodyTooLargeUnread
	}

	body, over, err := readUpTo(req.Body, limit)
	_ = req.Body.Close()
	if over {
		return echo.ErrStatusRequestEntityTooLarge
	}
	if err != nil {
		return requestBodyReadError(err)
	}

	setBufferedBody(req, body)
	return nil
}

// readUpTo reads r up to limit bytes. When r has more, over is true and data
// ends with the one byte past the limit. It probes for that byte instead of
// reading limit+1, which overflows at math.MaxInt64.
func readUpTo(r io.Reader, limit int64) (data []byte, over bool, err error) {
	data, err = io.ReadAll(io.LimitReader(r, limit))
	if err != nil || int64(len(data)) < limit {
		return data, false, err
	}
	var extra [1]byte
	n, err := io.ReadFull(r, extra[:])
	if n > 0 {
		return append(data, extra[0]), true, nil
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return data, false, err
}

// bufferedBody is a request body the gateway holds in memory.
// captureRequestBody returns its bytes to each caller instead of reading the
// body again into a new copy.
type bufferedBody struct {
	*bytes.Reader
	data []byte
}

func (bufferedBody) Close() error { return nil }

// setBufferedBody makes data the request body, readable from the start.
func setBufferedBody(req *http.Request, data []byte) {
	req.Body = bufferedBody{Reader: bytes.NewReader(data), data: data}
	req.ContentLength = int64(len(data))
}

// outboundBodyMargin is how much larger than the inbound limit a body may be
// after the gateway re-encodes it: room for the fields the gateway sets and for
// escapes Go writes, such as \u2028 in a member name.
const outboundBodyMargin = 1 << 20

// outboundBodyLimit returns the largest body the gateway forwards when inbound
// bodies are limited to inbound bytes. 0 means no limit, as for inbound.
func outboundBodyLimit(inbound int64) int64 {
	if inbound <= 0 {
		return 0
	}
	if inbound > math.MaxInt64-outboundBodyMargin {
		return math.MaxInt64
	}
	return inbound + outboundBodyMargin
}
