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
	"testing"

	"nvcf-cli/internal/client"

	"github.com/spf13/cobra"
)

func TestCalibrateInputRateFlag_SetOnCreateOrUpdate_IsSentInRequest(t *testing.T) {
	originalCreateFlags, originalUpdateFlags := createFlags, updateFlags
	t.Cleanup(func() { createFlags, updateFlags = originalCreateFlags, originalUpdateFlags })

	tests := []struct {
		name    string
		command string
		value   string
		want    bool
	}{
		{name: "create on", command: "create", value: "true", want: true},
		{name: "create off", command: "create", value: "false", want: false},
		{name: "update on", command: "update", value: "true", want: true},
		{name: "update off", command: "update", value: "false", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := newCalibrationFlagTestCommand()
			if err := cmd.Flags().Set(llmCalibrateInputRateFlag, tt.value); err != nil {
				t.Fatalf("set calibration flag: %v", err)
			}

			var config *LLMInvocationConfigInput
			var request any
			switch tt.command {
			case "create":
				createConfig, err := loadCreateConfig(cmd)
				if err != nil {
					t.Fatalf("load create config: %v", err)
				}
				config = createConfig.LLMInvocationConfig
				request, _, err = buildCreateFunctionRequest(createConfig)
				if err != nil {
					t.Fatalf("build create request: %v", err)
				}
			case "update":
				updateConfig, err := loadUpdateConfig(cmd)
				if err != nil {
					t.Fatalf("load update config: %v", err)
				}
				config = updateConfig.LLMInvocationConfig
				request, err = updateConfigToClientRequest(updateConfig)
				if err != nil {
					t.Fatalf("build update request: %v", err)
				}
			}

			if config == nil || config.CalibrateInputRate == nil || *config.CalibrateInputRate != tt.want {
				t.Fatalf("config calibrateInputRate = %#v, want %v", config, tt.want)
			}
			if got := sentCalibrateInputRate(t, request); got == nil || *got != tt.want {
				t.Fatalf("request calibrateInputRate = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCalibrateInputRateFlag_WithPriorityFlags_SendsBoth(t *testing.T) {
	originalFlags := updateFlags
	t.Cleanup(func() { updateFlags = originalFlags })

	cmd := newCalibrationFlagTestCommand()
	if err := cmd.Flags().Set(llmDefaultPriorityFlag, "7"); err != nil {
		t.Fatalf("set default priority: %v", err)
	}
	if err := cmd.Flags().Set(llmCalibrateInputRateFlag, "true"); err != nil {
		t.Fatalf("set calibration flag: %v", err)
	}

	config, err := loadUpdateConfig(cmd)
	if err != nil {
		t.Fatalf("load update config: %v", err)
	}
	assertPriorityConfig(t, config.LLMInvocationConfig, 7, nil)
	if got := config.LLMInvocationConfig.CalibrateInputRate; got == nil || !*got {
		t.Fatalf("calibrateInputRate = %v, want true", got)
	}
}

func TestCalibrateInputRateFlag_Omitted_KeepsInputFileValue(t *testing.T) {
	t.Parallel()

	var config UpdateConfig
	input := `{"functionId":"f","versionId":"v","llmInvocationConfig":{"calibrateInputRate":false}}`
	if err := json.Unmarshal([]byte(input), &config); err != nil {
		t.Fatalf("unmarshal update config: %v", err)
	}

	merged, err := mergeCalibrateInputRateFlag(&cobra.Command{}, config.LLMInvocationConfig)
	if err != nil {
		t.Fatalf("merge calibration flag: %v", err)
	}
	if err := validateUpdateConfig(&UpdateConfig{
		FunctionID: "f", VersionID: "v", LLMInvocationConfig: merged,
	}); err != nil {
		t.Fatalf("validate update config: %v", err)
	}
	request, err := updateConfigToClientRequest(&UpdateConfig{LLMInvocationConfig: merged})
	if err != nil {
		t.Fatalf("build update request: %v", err)
	}
	if got := sentCalibrateInputRate(t, request); got == nil || *got {
		t.Fatalf("request calibrateInputRate = %v, want false", got)
	}
}

func TestPrintCalibrateInputRate_SetOrUnset_PrintsOnlyASetValue(t *testing.T) {
	t.Parallel()

	on, off := true, false
	tests := []struct {
		name   string
		config *client.LLMInvocationConfigDto
		want   string
	}{
		{name: "on", config: &client.LLMInvocationConfigDto{CalibrateInputRate: &on},
			want: "Calibrate Input Rate: true\n"},
		{name: "off", config: &client.LLMInvocationConfigDto{CalibrateInputRate: &off},
			want: "Calibrate Input Rate: false\n"},
		{name: "unset", config: &client.LLMInvocationConfigDto{}, want: ""},
		{name: "no config", config: nil, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var output bytes.Buffer
			printCalibrateInputRate(&output, tt.config)
			if output.String() != tt.want {
				t.Fatalf("output = %q, want %q", output.String(), tt.want)
			}
		})
	}
}

func newCalibrationFlagTestCommand() *cobra.Command {
	cmd := newPriorityFlagTestCommand()
	cmd.Flags().Bool(llmCalibrateInputRateFlag, false, "")
	return cmd
}

// sentCalibrateInputRate reads the field back from the JSON that the CLI sends.
func sentCalibrateInputRate(t *testing.T, request any) *bool {
	t.Helper()
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	var decoded struct {
		LLMInvocationConfig *struct {
			CalibrateInputRate *bool `json:"calibrateInputRate"`
		} `json:"llmInvocationConfig"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	if decoded.LLMInvocationConfig == nil {
		return nil
	}
	return decoded.LLMInvocationConfig.CalibrateInputRate
}
