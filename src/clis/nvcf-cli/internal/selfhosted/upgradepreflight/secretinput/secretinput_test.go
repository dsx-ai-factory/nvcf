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

package secretinput

import (
	"strings"
	"testing"
)

func TestLine(t *testing.T) {
	cases := map[string]struct{ in, want string }{
		"a line":                  {"pw\n", "pw"},
		"a line ending in CR LF":  {"pw\r\n", "pw"},
		"no line ending":          {"pw", "pw"},
		"only the first line":     {"first\nsecond\n", "first"},
		"spaces are kept":         {" p w \n", " p w "},
		"an empty line":           {"\n", ""},
		"nothing":                 {"", ""},
		"the longest line":        {strings.Repeat("x", maxLine) + "\n", strings.Repeat("x", maxLine)},
		"the longest line, CR LF": {strings.Repeat("x", maxLine) + "\r\n", strings.Repeat("x", maxLine)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := Line(strings.NewReader(c.in))
			if err != nil || string(got) != c.want {
				t.Errorf("got %d bytes, %v; want %d bytes", len(got), err, len(c.want))
			}
		})
	}
	if _, err := Line(strings.NewReader(strings.Repeat("x", maxLine+1) + "\n")); err == nil {
		t.Error("a line over the limit was accepted")
	}
}
