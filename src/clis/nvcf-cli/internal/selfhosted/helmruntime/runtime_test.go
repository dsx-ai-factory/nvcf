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

package helmruntime

import (
	"testing"

	"github.com/Masterminds/semver/v3"
)

func TestSelectModeRejectsUnsupportedToolVersions(t *testing.T) {
	for _, row := range []struct {
		helm, helmfile string
		want           Mode
		invalid        bool
	}{
		{"", "1.0.0", "", true}, {"3.18.0", "", "", true},
		{"2.0.0", "1.0.0", "", true}, {"3.18.0", "0.1.0", "", true},
		{"4.0.0", "1.0.0", "", true}, {"5.0.0", "2.0.0", "", true},
		{"3.18.0", "2.0.0", Helm3Legacy, false}, {"4.0.0", "2.0.0", Helm4Compat, false},
	} {
		var helm, helmfile *semver.Version
		if row.helm != "" {
			helm = semver.MustParse(row.helm)
		}
		if row.helmfile != "" {
			helmfile = semver.MustParse(row.helmfile)
		}
		got, err := SelectMode(helm, helmfile)
		if (err != nil) != row.invalid {
			t.Errorf("helm=%s helmfile=%s error=%v", row.helm, row.helmfile, err)
		}
		if err == nil && got != row.want {
			t.Errorf("mode=%s want=%s", got, row.want)
		}
	}
}
