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

package cmd

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"

	"nvcf-cli/internal/client"
	"nvcf-cli/internal/state"
)

func TestInvokeCommandRunsNativeGRPCAgainstLocalFixture(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://api.example.invalid")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	received := make(chan metadata.MD, 1)
	response, err := structpb.NewStruct(map[string]any{"result": "fixture"})
	require.NoError(t, err)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		request := &structpb.Struct{}
		if err := stream.RecvMsg(request); err != nil {
			return err
		}
		md, _ := metadata.FromIncomingContext(stream.Context())
		received <- md
		return stream.SendMsg(response)
	}))
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	go func() { _ = server.Serve(listener) }()
	viper.Set("grpc_url", listener.Addr().String())
	t.Setenv("NVCF_GRPC_URL", listener.Addr().String())
	saveFunctionKeyBoundToCurrentConfig(t, "fixture-api-key")
	previous := invokeFlags
	t.Cleanup(func() { invokeFlags = previous })
	invokeFlags.useGRPC = true
	invokeFlags.inputFile = filepath.Join(t.TempDir(), "invoke.json")
	require.NoError(t, os.WriteFile(invokeFlags.inputFile, []byte(`{"functionId":"function","versionId":"version","grpcPlaintext":true,"timeout":2,"requestBody":{"message":"fixture"}}`), 0o600))
	var runErr error
	output := captureStdout(t, func() { runErr = runInvoke(&cobra.Command{}, nil) })
	require.NoError(t, runErr)
	require.Contains(t, output, "fixture")
	select {
	case md := <-received:
		require.Equal(t, []string{"Bearer fixture-api-key"}, md.Get("authorization"))
		require.Equal(t, []string{"function"}, md.Get("function-id"))
		require.Equal(t, []string{"version"}, md.Get("function-version-id"))
	case <-time.After(2 * time.Second):
		t.Fatal("local gRPC fixture received no request")
	}
}

// saveFunctionKeyBoundToCurrentConfig saves key as the function API key,
// bound to the endpoints the configuration names now, as api-key generate does.
func saveFunctionKeyBoundToCurrentConfig(t *testing.T, key string) {
	t.Helper()
	// As initConfig does, so client.LoadConfig reads the same state file.
	viper.SetConfigFile(cfgFile)
	cfg, err := client.LoadConfigWithoutAuth()
	require.NoError(t, err)
	sm := GetStateManagerForCurrentCommand()
	sm.SetTokens("fixture-admin", key, time.Time{}, time.Time{})
	sm.SetAPIKeyBindings(functionKeyBinding(cfg), "", "", "")
	require.NoError(t, SaveStateForCurrentCommand())
}

func TestInvokeGRPCDoesNotSendAKeyBoundToAnotherEndpoint(t *testing.T) {
	isolateViperConfig(t)
	configureAdminTest(t, "http://api.example.invalid")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	received := make(chan metadata.MD, 1)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		md, _ := metadata.FromIncomingContext(stream.Context())
		received <- md
		return errors.New("fixture rejects every call")
	}))
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	go func() { _ = server.Serve(listener) }()

	// The key was generated while grpc_url named another endpoint.
	viper.Set("grpc_url", "grpc.old.example.invalid:443")
	t.Setenv("NVCF_GRPC_URL", "grpc.old.example.invalid:443")
	saveFunctionKeyBoundToCurrentConfig(t, "key-for-old-grpc")
	viper.Set("grpc_url", listener.Addr().String())
	t.Setenv("NVCF_GRPC_URL", listener.Addr().String())

	previous := invokeFlags
	t.Cleanup(func() { invokeFlags = previous })
	invokeFlags.useGRPC = true
	invokeFlags.inputFile = filepath.Join(t.TempDir(), "invoke.json")
	require.NoError(t, os.WriteFile(invokeFlags.inputFile, []byte(`{"functionId":"function","versionId":"version","grpcPlaintext":true,"timeout":2,"requestBody":{"message":"fixture"}}`), 0o600))
	var runErr error
	captureStdout(t, func() { runErr = runInvoke(&cobra.Command{}, nil) })
	require.ErrorContains(t, runErr, "API key required")
	select {
	case md := <-received:
		t.Fatalf("the gRPC endpoint received a call with authorization %v", md.Get("authorization"))
	case <-time.After(200 * time.Millisecond):
	}
}

func TestInvocationOptionsAreAbsentWithoutOverrides(t *testing.T) {
	require.Nil(t, invokeOptionsFromConfig(&InvokeConfig{}))
}

func TestInvocationHumanOutputPrefersResponseBody(t *testing.T) {
	oldJSON := jsonOutput
	jsonOutput = false
	t.Cleanup(func() { jsonOutput = oldJSON })
	response := &client.InvokeFunctionResponse{Status: "fulfilled", ResponseBody: map[string]interface{}{"selected": "body"}, Response: map[string]interface{}{"selected": "fallback"}}
	var err error
	output := captureStdout(t, func() { err = outputInvokeResponse(response) })
	require.NoError(t, err)
	require.Contains(t, output, `"selected": "body"`)
	require.NotContains(t, output, "fallback")
}

func TestInvokeConfigParsesVanityGatewayFromJSON(t *testing.T) {
	t.Parallel()

	rawJSON := `{
		"vanityHost": "vanity.localhost",
		"path": "/bdd/echo",
		"requestBody": {"message": "test"}
	}`

	var config InvokeConfig
	if err := json.Unmarshal([]byte(rawJSON), &config); err != nil {
		t.Fatalf("unmarshal invoke config: %v", err)
	}

	if config.VanityHost != "vanity.localhost" {
		t.Fatalf("vanityHost = %q, want %q", config.VanityHost, "vanity.localhost")
	}
	if config.Path != "/bdd/echo" {
		t.Fatalf("path = %q, want %q", config.Path, "/bdd/echo")
	}
}

func TestValidateInvokeConfigVanityGateway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		config      *InvokeConfig
		useGRPC     bool
		wantErrText string
	}{
		{
			name: "valid vanity gateway config with path",
			config: &InvokeConfig{
				VanityHost:  "vanity.localhost",
				Path:        "/bdd/echo",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			wantErrText: "",
		},
		{
			name: "vanity gateway with grpc fails",
			config: &InvokeConfig{
				VanityHost:  "vanity.localhost",
				Path:        "/bdd/echo",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			useGRPC:     true,
			wantErrText: "--vanity-host is not supported with --grpc",
		},
		{
			name: "valid vanity gateway config with inference-url fallback",
			config: &InvokeConfig{
				VanityHost:   "llama.api.myorg.com",
				InferenceURL: "/v1/chat/completions",
				RequestBody:  map[string]interface{}{"model": "llama-3"},
			},
			wantErrText: "",
		},
		{
			name: "vanity gateway without path or inference-url fails",
			config: &InvokeConfig{
				VanityHost:  "vanity.localhost",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			wantErrText: "path (or --inference-url) is required when using --vanity-host",
		},
		{
			name: "vanity gateway without request body fails",
			config: &InvokeConfig{
				VanityHost: "vanity.localhost",
				Path:       "/bdd/echo",
			},
			wantErrText: "request body is required",
		},
		{
			name: "path without vanity-host fails",
			config: &InvokeConfig{
				FunctionID:  "func-123",
				VersionID:   "ver-123",
				Path:        "/bdd/echo",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			wantErrText: "--path is only supported with --vanity-host",
		},
		{
			name: "standard invoke requires function ID",
			config: &InvokeConfig{
				VersionID:   "ver-123",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			wantErrText: "function ID is required",
		},
		{
			name: "standard invoke requires version ID",
			config: &InvokeConfig{
				FunctionID:  "func-123",
				RequestBody: map[string]interface{}{"message": "test"},
			},
			wantErrText: "version ID is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateInvokeConfig(tt.config, tt.useGRPC)
			if tt.wantErrText == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErrText) {
				t.Fatalf("validateInvokeConfig() error = %v, want containing %q", err, tt.wantErrText)
			}
		})
	}
}

func TestInvokeOptionsFromConfigVanityGateway(t *testing.T) {
	t.Parallel()

	config := &InvokeConfig{
		VanityHost:          "vanity.localhost",
		Path:                "/bdd/echo",
		PollDurationSeconds: 15,
	}

	opts := invokeOptionsFromConfig(config)
	if opts == nil {
		t.Fatal("expected invokeOptionsFromConfig to return non-nil options")
	}
	if opts.VanityHost != "vanity.localhost" {
		t.Fatalf("opts.VanityHost = %q, want %q", opts.VanityHost, "vanity.localhost")
	}
	if opts.Path != "/bdd/echo" {
		t.Fatalf("opts.Path = %q, want %q", opts.Path, "/bdd/echo")
	}
	// InferenceURL must stay scoped to config.InferenceURL: the client's
	// Vanity Gateway branch falls back from Path to InferenceURL on its own,
	// and letting --path leak into InferenceURL here would let a plain REST
	// invocation (no --vanity-host) silently route to --path instead of the
	// function's configured endpoint.
	if opts.InferenceURL != "" {
		t.Fatalf("opts.InferenceURL = %q, want empty (Path must not populate InferenceURL)", opts.InferenceURL)
	}
	if opts.PollDurationSeconds != 15 {
		t.Fatalf("opts.PollDurationSeconds = %d, want 15", opts.PollDurationSeconds)
	}
}

func TestInvokeOptionsFromConfigDoesNotLeakPathIntoInferenceURLForStandardInvoke(t *testing.T) {
	t.Parallel()

	// Regression test: --path must never override the function's inference
	// URL for a standard (non-Vanity-Gateway) invocation.
	config := &InvokeConfig{
		FunctionID:   "func-123",
		VersionID:    "ver-456",
		InferenceURL: "/v1/chat/completions",
	}

	opts := invokeOptionsFromConfig(config)
	if opts == nil {
		t.Fatal("expected invokeOptionsFromConfig to return non-nil options")
	}
	if opts.InferenceURL != "/v1/chat/completions" {
		t.Fatalf("opts.InferenceURL = %q, want %q", opts.InferenceURL, "/v1/chat/completions")
	}
}

func TestLoadInvokeConfigVanityGatewayFlags(t *testing.T) {
	cmd := &cobra.Command{}
	cmd.Flags().StringVar(&invokeFlags.vanityHost, "vanity-host", "", "")
	cmd.Flags().StringVar(&invokeFlags.path, "path", "", "")
	cmd.Flags().StringVar(&invokeFlags.requestBody, "request-body", "", "")

	args := []string{"--vanity-host", "vanity.localhost", "--path", "/bdd/echo", "--request-body", `{"key":"val"}`}
	if err := cmd.ParseFlags(args); err != nil {
		t.Fatalf("ParseFlags failed: %v", err)
	}

	config, err := loadInvokeConfig(cmd)
	if err != nil {
		t.Fatalf("loadInvokeConfig failed: %v", err)
	}
	if config.VanityHost != "vanity.localhost" {
		t.Fatalf("config.VanityHost = %q, want %q", config.VanityHost, "vanity.localhost")
	}
	if config.Path != "/bdd/echo" {
		t.Fatalf("config.Path = %q, want %q", config.Path, "/bdd/echo")
	}
}

func TestLoadInvokeConfigFileFlagsAndErrors(t *testing.T) {
	previousFlags := invokeFlags
	t.Cleanup(func() { invokeFlags = previousFlags })

	dir := t.TempDir()
	validFile := dir + "/invoke.json"
	malformedFile := dir + "/malformed.json"
	if err := os.WriteFile(validFile, []byte(`{"functionId":"json-function","versionId":"json-version","inferenceUrl":"/json-url","path":"/json-path","vanityHost":"json-host","modelName":"json-model","requestBody":{"source":"json"},"timeout":17,"pollDurationSeconds":9,"grpcService":"json-service","grpcMethod":"JsonMethod","grpcPlaintext":true}`), 0o600); err != nil {
		t.Fatalf("write valid fixture: %v", err)
	}
	if err := os.WriteFile(malformedFile, []byte(`{"functionId":`), 0o600); err != nil {
		t.Fatalf("write malformed fixture: %v", err)
	}

	tests := []struct {
		name      string
		inputFile string
		changed   map[string]string
		setFlags  func()
		want      *InvokeConfig
		wantErr   string
	}{
		{
			name:      "retains JSON values and defaults when flags are unchanged",
			inputFile: validFile,
			want:      &InvokeConfig{FunctionID: "json-function", VersionID: "json-version", InferenceURL: "/json-url", Path: "/json-path", VanityHost: "json-host", ModelName: "json-model", RequestBody: map[string]interface{}{"source": "json"}, Timeout: 17, PollDurationSeconds: 9, GRPCService: "json-service", GRPCMethod: "JsonMethod", GRPCPlaintext: true},
		},
		{
			name:      "changed flags override all JSON values",
			inputFile: validFile,
			changed:   map[string]string{"function-id": "flag-function", "version-id": "flag-version", "inference-url": "/flag-url", "path": "/flag-path", "vanity-host": "flag-host", "model-name": "flag-model", "request-body": `{"source":"flag"}`, "timeout": "31", "poll-duration": "12", "grpc-service": "flag-service", "grpc-method": "FlagMethod", "grpc-plaintext": "false"},
			want:      &InvokeConfig{FunctionID: "flag-function", VersionID: "flag-version", InferenceURL: "/flag-url", Path: "/flag-path", VanityHost: "flag-host", ModelName: "flag-model", RequestBody: map[string]interface{}{"source": "flag"}, Timeout: 31, PollDurationSeconds: 12, GRPCService: "flag-service", GRPCMethod: "FlagMethod"},
		},
		{
			name: "defaults without input file",
			want: &InvokeConfig{Timeout: 60, PollDurationSeconds: 5},
		},
		{name: "missing input file", inputFile: dir + "/missing.json", wantErr: "failed to read input file"},
		{name: "malformed JSON file", inputFile: malformedFile, wantErr: "failed to parse JSON file"},
		{name: "invalid request body JSON", changed: map[string]string{"request-body": "{"}, wantErr: "invalid JSON in request-body"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			invokeFlags = struct {
				inputFile           string
				functionID          string
				versionID           string
				inferenceURL        string
				path                string
				vanityHost          string
				modelName           string
				requestBody         string
				timeout             int
				pollDurationSeconds int
				useGRPC             bool
				grpcService         string
				grpcMethod          string
				grpcPlaintext       bool
			}{}
			invokeFlags.inputFile = tt.inputFile
			cmd := &cobra.Command{}
			cmd.Flags().String("function-id", "", "")
			cmd.Flags().String("version-id", "", "")
			cmd.Flags().String("inference-url", "", "")
			cmd.Flags().String("path", "", "")
			cmd.Flags().String("vanity-host", "", "")
			cmd.Flags().String("model-name", "", "")
			cmd.Flags().String("request-body", "", "")
			cmd.Flags().Int("timeout", 60, "")
			cmd.Flags().Int("poll-duration", 5, "")
			cmd.Flags().String("grpc-service", "", "")
			cmd.Flags().String("grpc-method", "", "")
			cmd.Flags().Bool("grpc-plaintext", false, "")
			for name, value := range tt.changed {
				if err := cmd.Flags().Set(name, value); err != nil {
					t.Fatalf("set --%s: %v", name, err)
				}
				switch name {
				case "function-id":
					invokeFlags.functionID = value
				case "version-id":
					invokeFlags.versionID = value
				case "inference-url":
					invokeFlags.inferenceURL = value
				case "path":
					invokeFlags.path = value
				case "vanity-host":
					invokeFlags.vanityHost = value
				case "model-name":
					invokeFlags.modelName = value
				case "request-body":
					invokeFlags.requestBody = value
				case "timeout":
					invokeFlags.timeout = 31
				case "poll-duration":
					invokeFlags.pollDurationSeconds = 12
				case "grpc-service":
					invokeFlags.grpcService = value
				case "grpc-method":
					invokeFlags.grpcMethod = value
				case "grpc-plaintext":
					invokeFlags.grpcPlaintext = false
				}
			}
			config, err := loadInvokeConfig(cmd)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				if config != nil {
					t.Fatalf("config = %#v, want nil on error", config)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadInvokeConfig: %v", err)
			}
			if !reflect.DeepEqual(config, tt.want) {
				t.Fatalf("config = %#v, want %#v", config, tt.want)
			}
		})
	}
}

func TestNativeGRPCInvocationLocalServer(t *testing.T) {
	for _, tc := range []struct {
		name                                                            string
		jsonMode, custom, missingKey, invalidBody, tlsMode, serverError bool
	}{
		{name: "default method"}, {name: "custom method json", jsonMode: true, custom: true},
		{name: "missing key", missingKey: true},
		{name: "invalid protobuf input", invalidBody: true}, {name: "TLS handshake failure", tlsMode: true},
		{name: "service error", serverError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
				request := &structpb.Struct{}
				if err := stream.RecvMsg(request); err != nil {
					return err
				}
				md, _ := metadata.FromIncomingContext(stream.Context())
				if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer grpc-unit-key" {
					t.Errorf("unexpected fixture authorization")
				}
				if got := md.Get("function-id"); len(got) != 1 || got[0] != "function-1" {
					t.Errorf("function routing: %v", got)
				}
				if got := md.Get("nvcf-poll-seconds"); len(got) != 1 || got[0] != "3" {
					t.Errorf("poll metadata: %v", got)
				}
				if request.AsMap()["message"] != "hello" {
					t.Errorf("request: %v", request.AsMap())
				}
				if tc.serverError {
					return errors.New("fixture service rejected request")
				}
				response, _ := structpb.NewStruct(map[string]any{"reply": "ack"})
				return stream.SendMsg(response)
			}))
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(func() { server.Stop(); _ = listener.Close() })
			previousJSON := jsonOutput
			jsonOutput = tc.jsonMode
			t.Cleanup(func() { jsonOutput = previousJSON })
			apiKey := "grpc-unit-key"
			if tc.missingKey {
				apiKey = ""
			}
			config := &InvokeConfig{FunctionID: "function-1", VersionID: "version-1", Timeout: 1, PollDurationSeconds: 3, GRPCPlaintext: !tc.tlsMode, RequestBody: map[string]any{"message": "hello"}}
			if tc.custom {
				config.GRPCService = "unit.Service"
				config.GRPCMethod = "Echo"
			}
			if tc.invalidBody {
				config.RequestBody["invalid"] = make(chan int)
			}
			var runErr error
			out := captureStdout(t, func() {
				runErr = invokeViaGRPC(&client.Config{BaseGRPCURL: listener.Addr().String(), APIKey: apiKey}, &state.State{}, config)
			})
			if tc.missingKey {
				if runErr == nil || !strings.Contains(runErr.Error(), "API key required") {
					t.Fatalf("error=%v", runErr)
				}
				return
			}
			if tc.invalidBody {
				if runErr == nil || !strings.Contains(runErr.Error(), "failed to convert request body") {
					t.Fatalf("error=%v", runErr)
				}
				return
			}
			if tc.tlsMode || tc.serverError {
				if runErr == nil || !strings.Contains(runErr.Error(), "gRPC invocation failed") {
					t.Fatalf("error=%v", runErr)
				}
				return
			}
			if runErr != nil {
				t.Fatal(runErr)
			}
			if !strings.Contains(out, "ack") {
				t.Fatalf("response=%q", out)
			}
		})
	}
}

func TestClusterGRPCInvocationCommandFixture(t *testing.T) {
	for _, tc := range []struct {
		name, output                                                   string
		custom, missingConfig, missingKey, invalidBody, commandFailure bool
	}{
		{name: "json response", output: `{"reply":"ack"}`},
		{name: "plain response", output: "plain reply", custom: true},
		{name: "empty response"},
		{name: "missing config", missingConfig: true}, {name: "missing key", missingKey: true},
		{name: "invalid json input", invalidBody: true}, {name: "command failure", commandFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin := t.TempDir()
			script := `#!/bin/sh
case "$*" in
 *invoke-function-grpc*)
  [ "$CLI_UT_GRPC_FAIL" != 1 ] || exit 1
  printf '%s' "$CLI_UT_GRPC_OUTPUT" ;;
 *) exit 2 ;;
esac
`
			if err := os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CLI_UT_GRPC_OUTPUT", tc.output)
			t.Setenv("CLI_UT_GRPC_FAIL", "0")
			if tc.commandFailure {
				t.Setenv("CLI_UT_GRPC_FAIL", "1")
			}
			current := &state.State{}
			clientConfig := &client.Config{Debug: true, APIKey: "grpc-unit-key", ClusterConfig: &client.ClusterConfig{GRPCService: "unit-grpc:10081"}}
			if tc.missingKey {
				clientConfig.APIKey = ""
			}
			if tc.missingConfig {
				clientConfig.ClusterConfig = nil
			}
			config := &InvokeConfig{FunctionID: "function-1", RequestBody: map[string]any{"message": "hello"}}
			if tc.custom {
				config.GRPCService = "unit.Service"
				config.GRPCMethod = "Echo"
			}
			if tc.invalidBody {
				config.RequestBody["invalid"] = make(chan int)
			}
			var runErr error
			out := captureStdout(t, func() { runErr = invokeViaGRPCCluster(clientConfig, current, config) })
			if tc.missingConfig || tc.missingKey || tc.invalidBody || tc.commandFailure {
				if runErr == nil {
					t.Fatal("expected invocation error")
				}
				return
			}
			if runErr != nil {
				t.Fatal(runErr)
			}
			if !strings.Contains(out, tc.output) {
				t.Fatalf("output=%q", out)
			}
		})
	}
}

func TestInvokeCommandLocalRESTResponses(t *testing.T) {
	for _, mode := range []string{"human", "json", "rejected", "saved context"} {
		t.Run(mode, func(t *testing.T) {
			previous := invokeFlags
			t.Cleanup(func() { invokeFlags = previous })
			input := filepath.Join(t.TempDir(), "invoke.json")
			payload := `{"functionId":"function-1","versionId":"version-1","requestBody":{"message":"hello"},"inferenceUrl":"/v2/nvcf/invoke","timeout":1}`
			if mode == "saved context" {
				payload = `{"requestBody":{"message":"hello"},"inferenceUrl":"/v2/nvcf/invoke","timeout":1}`
			}
			if err := os.WriteFile(input, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			invokeFlags.inputFile, invokeFlags.useGRPC = input, false
			status := 200
			if mode == "rejected" {
				status = 403
			}
			run := func(command *cobra.Command, args []string) error {
				viper.Set("invoke_host", "fixture.invalid")
				if mode == "saved context" {
					GetStateManagerForCurrentCommand().SetFunction("function-1", "version-1", "fixture")
					if err := SaveStateForCurrentCommand(); err != nil {
						return err
					}
				}
				return runInvoke(command, args)
			}
			output, err := runLocalCoverageHTTPCommand(t, status, `{"answer":"fixture"}`, mode == "json", run, nil)
			if mode == "rejected" {
				if err == nil {
					t.Fatal("expected invocation error")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(output, "fixture") {
					t.Errorf("missing response: %s", output)
				}
			}
		})
	}
}

func TestInvocationResponseOptionalFields(t *testing.T) {
	previous := jsonOutput
	t.Cleanup(func() { jsonOutput = previous })
	for _, jsonMode := range []bool{false, true} {
		jsonOutput = jsonMode
		response := &client.InvokeFunctionResponse{Status: "pending", RequestID: "request-1", PercentComplete: "50", LocationURL: "/result/1", Response: map[string]interface{}{"message": "legacy"}}
		var err error
		output := captureStdout(t, func() { err = outputInvokeResponse(response) })
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{"pending", "request-1", "50", "/result/1", "legacy"} {
			if !strings.Contains(output, value) {
				t.Errorf("missing %q in %s", value, output)
			}
		}
	}
	jsonOutput = false
	output := captureStdout(t, func() {
		if err := outputInvokeResponse(&client.InvokeFunctionResponse{Status: "empty"}); err != nil {
			t.Error(err)
		}
		printInvokePayload(make(chan int))
	})
	if !strings.Contains(output, "Status: empty") {
		t.Errorf("missing empty response status: %s", output)
	}
}
