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

package clustermgmt

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	yamlv3 "gopkg.in/yaml.v3"
)

func Test_clusterDTO_vaultEnabled(t *testing.T) {
	assert.True(t, (&clusterDTO{OAuthClientID: "some-client-id"}).vaultEnabled())
	assert.False(t, (&clusterDTO{OAuthClientID: ""}).vaultEnabled())
}

func TestFlexBool(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		want    bool
		wantErr bool
	}{
		{name: "bool true", in: `true`, want: true},
		{name: "bool false", in: `false`, want: false},
		{name: "string true", in: `"true"`, want: true},
		{name: "string false", in: `"false"`, want: false},
		{name: "padded mixed case string", in: `" True "`, want: true},
		{name: "empty string", in: `""`, want: false},
		{name: "null", in: `null`, want: false},
		{name: "yes string", in: `"yes"`, want: true},
		{name: "off string", in: `"OFF"`, want: false},
		{name: "unknown string", in: `"enabled"`, wantErr: true},
		{name: "number", in: `1`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fromJSON struct {
				V flexBool `json:"v"`
			}
			err := json.Unmarshal([]byte(`{"v":`+tc.in+`}`), &fromJSON)
			var fromYAML struct {
				V flexBool `yaml:"v"`
			}
			yerr := yamlv3.Unmarshal([]byte("v: "+tc.in+"\n"), &fromYAML)
			if tc.wantErr {
				assert.Error(t, err, "json")
				assert.Error(t, yerr, "yaml")
				return
			}
			require.NoError(t, err, "json")
			require.NoError(t, yerr, "yaml")
			assert.Equal(t, tc.want, bool(fromJSON.V), "json")
			assert.Equal(t, tc.want, bool(fromYAML.V), "yaml")
		})
	}
}
