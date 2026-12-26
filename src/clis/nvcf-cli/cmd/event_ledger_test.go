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

package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"net/http"
	"net/http/httptest"
	"nvcf-cli/internal/eventledger"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testFunctionVersionID = "11111111-2222-3333-4444-555555555555"

func TestEventLedgerCommandsPreserveHTTPFailuresAndJSONResults(t *testing.T) {
	for _, stats := range []bool{false, true} {
		for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
			t.Run(fmt.Sprintf("stats=%t/status=%d", stats, status), func(t *testing.T) {
				isolateViperConfig(t)
				oldVersion, oldJSON, oldKey, oldValue := eventLedgerFunctionVersionFlag, jsonOutput, eventsAttributeKey, eventsAttributeValue
				t.Cleanup(func() {
					eventLedgerFunctionVersionFlag, jsonOutput, eventsAttributeKey, eventsAttributeValue = oldVersion, oldJSON, oldKey, oldValue
				})
				eventLedgerFunctionVersionFlag, jsonOutput, eventsAttributeKey, eventsAttributeValue = testFunctionVersionID, true, "", ""
				calls := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls++
					assert.Equal(t, http.MethodGet, r.Method)
					path := "events"
					if stats {
						path = "stats"
					}
					assert.Equal(t, "/v3/ledger/namespace/"+testFunctionVersionID+"/"+path, r.URL.Path)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					_, _ = io.WriteString(w, `{"namespace":"fixture","summary":{"total_contexts":0},"contexts":[],"events":[]}`)
				}))
				t.Cleanup(server.Close)
				configureAdminTest(t, server.URL)
				viper.Set("event_ledger_url", server.URL)
				viper.Set("event_ledger_api_key", "fixture-key")
				var err error
				output := captureStdout(t, func() {
					if stats {
						err = runStatsGet(&cobra.Command{}, nil)
					} else {
						err = runStagesEventsList(&cobra.Command{}, nil)
					}
				})
				if status == http.StatusOK {
					require.NoError(t, err)
					assert.True(t, json.Valid([]byte(output)), output)
					assert.Contains(t, output, `"namespace": "fixture"`)
				} else {
					require.ErrorContains(t, err, "503")
				}
				assert.Equal(t, 1, calls)
			})
		}
	}
}

func TestEventStatsWithoutContextsAndUnsupportedBody(t *testing.T) {
	var output bytes.Buffer
	renderStats(&output, &eventledger.StatsResponse{Namespace: "fixture"})
	assert.Contains(t, output.String(), "Contexts: 0")
	assert.NotContains(t, output.String(), "FIRST SEEN")
	body := make(chan int)
	assert.Equal(t, fmt.Sprint(body), formatEventBody(body))
}

func setupEventLedgerCommandTest(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	t.Setenv("NVCF_API_KEY", "")
	viper.Reset()
	viper.Set("api_key", "nvapi-test")
	viper.Set("event_ledger_api_key", "nvapi-test")
	viper.Set("event_ledger_url", server.URL)
	t.Cleanup(viper.Reset)

	jsonOutput = false
	eventLedgerFunctionVersionFlag = testFunctionVersionID
	statsEventFilter = nil
	eventsInstanceID, eventsDeploymentID, eventsGPUSpecificationID, eventsClusterID = "", "", "", ""
	eventsResourceID, eventsAttributeKey, eventsAttributeValue = "", "", ""
	t.Cleanup(func() {
		jsonOutput = false
		eventLedgerFunctionVersionFlag = ""
		statsEventFilter = nil
		eventsInstanceID, eventsDeploymentID, eventsGPUSpecificationID, eventsClusterID = "", "", "", ""
		eventsResourceID, eventsAttributeKey, eventsAttributeValue = "", "", ""
	})
}

func TestStatsGetRendersContexts(t *testing.T) {
	setupEventLedgerCommandTest(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v3/ledger/namespace/"+testFunctionVersionID+"/stats", r.URL.Path)
		assert.Equal(t, "Bearer nvapi-test", r.Header.Get("Authorization"))
		assert.Equal(t, "Started", r.URL.Query().Get("eventFilter"))
		_, _ = w.Write([]byte(`{"namespace":"ns","summary":{"total_contexts":1,"by_event":{"Started":1}},` +
			`"contexts":[{"context":"cluster_id=c1,instance_id=i1","event_name":"Started","timestamp":"2026-01-01T00:00:00Z","first_seen":"2026-01-01T00:00:00Z"}]}`))
	})
	statsEventFilter = []string{"Started"}

	var out bytes.Buffer
	statsGetCmd.SetOut(&out)
	t.Cleanup(func() { statsGetCmd.SetOut(nil) })
	require.NoError(t, statsGetCmd.RunE(statsGetCmd, nil))
	assert.Contains(t, out.String(), "Contexts: 1")
	assert.Contains(t, out.String(), "cluster_id=c1,instance_id=i1")
}

func TestStagesEventsListWithoutContextFilterSendsNoContext(t *testing.T) {
	setupEventLedgerCommandTest(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v3/ledger/namespace/"+testFunctionVersionID+"/events", r.URL.Path)
		assert.Empty(t, r.URL.RawQuery, "no context parameter is sent without a filter")
		_, _ = w.Write([]byte(`{"namespace":"ns","context":"","events":[]}`))
	})

	require.NoError(t, stagesEventsListCmd.RunE(stagesEventsListCmd, nil))
}

func TestStagesEventsListRendersEvents(t *testing.T) {
	setupEventLedgerCommandTest(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/v3/ledger/namespace/"+testFunctionVersionID+"/events", r.URL.Path)
		assert.Equal(t, "dep-1", r.URL.Query().Get("deployment_id"))
		assert.Equal(t, "gpu-a100", r.URL.Query().Get("gpu_specification_id"))
		_, _ = w.Write([]byte(`{"namespace":"ns","context":"deployment_id=dep-1","events":[` +
			`{"event_name":"Pulled","timestamp":"2026-01-01T00:00:01Z","details":{"severity":"INFO","body":"Successfully pulled image"}}]}`))
	})
	eventsDeploymentID = "dep-1"
	eventsGPUSpecificationID = "gpu-a100"

	var out bytes.Buffer
	stagesEventsListCmd.SetOut(&out)
	t.Cleanup(func() { stagesEventsListCmd.SetOut(nil) })
	require.NoError(t, stagesEventsListCmd.RunE(stagesEventsListCmd, nil))
	assert.Contains(t, out.String(), "Pulled")
	assert.Contains(t, out.String(), "Successfully pulled image")
}

func TestStagesEventsListRendersStructuredBody(t *testing.T) {
	setupEventLedgerCommandTest(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"namespace":"ns","context":"","events":[` +
			`{"event_name":"Pod.utils.Started","timestamp":"2026-01-01T00:00:01Z",` +
			`"details":{"severity":"INFO","body":{"type":"Normal","reason":"Started"}}}]}`))
	})

	var out bytes.Buffer
	stagesEventsListCmd.SetOut(&out)
	t.Cleanup(func() { stagesEventsListCmd.SetOut(nil) })
	require.NoError(t, stagesEventsListCmd.RunE(stagesEventsListCmd, nil))
	assert.Contains(t, out.String(), "Pod.utils.Started")
	assert.Contains(t, out.String(), `"type":"Normal"`)
}

func TestResolveEventLedgerURL(t *testing.T) {
	t.Cleanup(viper.Reset)
	viper.Reset()

	assert.Equal(t, "https://events.example.com", resolveEventLedgerURL("https://api.example.com"))
	assert.Empty(t, resolveEventLedgerURL("https://gateway.example.com"), "no events host can be derived without an api. prefix")

	viper.Set("event_ledger_url", "https://configured.example.com")
	assert.Equal(t, "https://configured.example.com", resolveEventLedgerURL("https://api.example.com"))
}

func TestEventLedgerCommandsRequireDedicatedKey(t *testing.T) {
	setupEventLedgerCommandTest(t, func(http.ResponseWriter, *http.Request) {
		t.Error("no request expected without a dedicated Event Ledger key")
	})
	viper.Set("event_ledger_api_key", "")

	err := statsGetCmd.RunE(statsGetCmd, nil)
	require.ErrorContains(t, err, "api-key generate --for event-ledger")
	err = stagesEventsListCmd.RunE(stagesEventsListCmd, nil)
	require.ErrorContains(t, err, "api-key generate --for event-ledger")
}

func TestStagesEventsListSendsResourceIDAndAttributeFilter(t *testing.T) {
	setupEventLedgerCommandTest(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, "res-1", q.Get("resource_id"))
		assert.Equal(t, "request-id", q.Get("attribute_key"))
		assert.Equal(t, "abc", q.Get("attribute_value"))
		_, _ = w.Write([]byte(`{"namespace":"ns","context":"resource_id=res-1","events":[]}`))
	})
	eventsResourceID = "res-1"
	eventsAttributeKey = "request-id"
	eventsAttributeValue = "abc"

	require.NoError(t, stagesEventsListCmd.RunE(stagesEventsListCmd, nil))
}

func TestStagesEventsListAttributeFilterNeedsKeyAndValue(t *testing.T) {
	setupEventLedgerCommandTest(t, func(http.ResponseWriter, *http.Request) {
		t.Error("no request expected with a half-specified attribute filter")
	})
	eventsDeploymentID = "dep-1"
	eventsAttributeKey = "request-id"

	err := stagesEventsListCmd.RunE(stagesEventsListCmd, nil)
	require.ErrorContains(t, err, "must be used together")
}

func TestEventLedgerCommandsRejectNonUUIDFunctionVersionID(t *testing.T) {
	setupEventLedgerCommandTest(t, func(http.ResponseWriter, *http.Request) {
		t.Error("no request expected for a malformed function version ID")
	})
	eventLedgerFunctionVersionFlag = "not-a-uuid"
	eventsDeploymentID = "dep-1"

	err := statsGetCmd.RunE(statsGetCmd, nil)
	require.ErrorContains(t, err, "must be a UUID")
	err = stagesEventsListCmd.RunE(stagesEventsListCmd, nil)
	require.ErrorContains(t, err, "must be a UUID")
}

func TestEventLedgerClientUsesSavedVersionAndRejectsInvalidScope(t *testing.T) {
	for _, mode := range []string{"saved", "invalid version", "missing version", "missing service"} {
		t.Run(mode, func(t *testing.T) {
			configureAdminTest(t, "http://127.0.0.1:1")
			previous := eventLedgerFunctionVersionFlag
			t.Cleanup(func() { eventLedgerFunctionVersionFlag = previous })
			eventLedgerFunctionVersionFlag = ""
			viper.Set("event_ledger_url", "http://127.0.0.1:1")
			viper.Set("event_ledger_api_key", "fixture-ledger-key")
			GetCurrentState().VersionID = testFunctionVersionID
			if mode == "missing version" {
				GetCurrentState().VersionID = ""
			}
			if mode == "invalid version" {
				GetCurrentState().VersionID = "not-a-UUID"
			}
			if mode == "missing service" {
				viper.Set("event_ledger_url", "")
			}
			require.NoError(t, SaveStateForCurrentCommand())
			c, version, _, err := newEventLedgerClient()
			if mode == "saved" {
				require.NoError(t, err)
				require.NotNil(t, c)
				assert.Equal(t, testFunctionVersionID, version)
			} else {
				require.Error(t, err)
			}
		})
	}
}
