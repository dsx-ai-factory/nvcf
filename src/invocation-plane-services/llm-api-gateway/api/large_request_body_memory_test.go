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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

// stopTheWorldGCEnv marks the child process that runs a test on one processor
// with a stop-the-world collector.
const stopTheWorldGCEnv = "LLM_GATEWAY_TEST_STOP_THE_WORLD_GC"

// runsWithStopTheWorldGC runs t again in a child process with one processor
// and a collector that stops the program while it marks, and reports whether
// this process is that child. A collection that runs alongside the program
// counts what the program allocates meanwhile as live, so on a busy machine
// the live heap reads high. With more than one processor, about one reading in
// 80 still jumped, by 5 to 33 body sizes, and rarely twice in a row. With one
// processor and a stop-the-world collector, each body read the same to within
// 1.5 body sizes, with other tests running at once.
func runsWithStopTheWorldGC(t *testing.T) bool {
	t.Helper()
	if os.Getenv(stopTheWorldGCEnv) != "" {
		return true
	}
	executable, err := os.Executable()
	require.NoError(t, err)
	godebug := "gcstoptheworld=1"
	if current := os.Getenv("GODEBUG"); current != "" {
		godebug = current + "," + godebug
	}
	args := []string{"-test.run=^" + t.Name() + "$"}
	if testing.Verbose() {
		args = append(args, "-test.v")
	}
	// The child stops at this process's deadline, so a hung child does not
	// outlive the test that started it.
	if deadline, ok := t.Deadline(); ok {
		args = append(args, "-test.timeout="+time.Until(deadline).String())
	}
	cmd := exec.Command(executable, args...)
	cmd.Env = append(os.Environ(), stopTheWorldGCEnv+"=1", "GODEBUG="+godebug, "GOMAXPROCS=1")
	out, err := cmd.CombinedOutput()
	t.Logf("child process output:\n%s", out)
	require.NoError(t, err, "the test failed in its child process")
	return false
}

// peakLiveHeap returns the most heap memory f kept live at once, over what was
// live before it. It collects after almost every allocation and samples the
// live heap as f runs, so it can miss a short peak. With a stop-the-world
// collector it counts what each collection finds reachable, not what the
// program allocates while the collector runs. Like allocatedBytes, it counts
// every goroutine in the process. The sampler allocates nothing, so it does
// not change when collections run.
func peakLiveHeap(f func()) uint64 {
	defer debug.SetGCPercent(debug.SetGCPercent(1))
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	live := func() uint64 {
		metrics.Read(sample)
		return sample[0].Value.Uint64()
	}
	runtime.GC()
	runtime.GC()
	base := live()

	var stop atomic.Bool
	var peak atomic.Uint64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			peak.Store(max(peak.Load(), live()))
			time.Sleep(20 * time.Microsecond)
		}
	}()
	f()
	stop.Store(true)
	<-done
	return max(peak.Load(), base) - base
}

// fill repeats unit between prefix and suffix up to about size bytes, without
// the last unit's trailing comma.
func fill(prefix, unit, suffix string, size int) string {
	n := (size - len(prefix) - len(suffix)) / len(unit)
	return prefix + strings.TrimSuffix(strings.Repeat(unit, n), ",") + suffix
}

// fillMembers adds numbered members to an object up to about size bytes.
func fillMembers(prefix string, size int) string {
	var b strings.Builder
	b.WriteString(prefix)
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, `,"x%07d":0`, i)
	}
	b.WriteString("}")
	return b.String()
}

// largeBodyPeakConfig sends the memory guard's bodies through the large-body
// path: they are over the 1 MiB default limit, for the listed function, and
// the pool has room for any of them.
func largeBodyPeakConfig(lastCluster bool) *config.Config {
	cfg := largeBodyConfig()
	cfg.Server.LargeRequestBodyBytes = 8 << 20
	cfg.Server.LargeRequestBodyReservationBytes = 1 << 40
	cfg.Stargate.LastCluster.Enabled = lastCluster
	return cfg
}

// A request holds no more memory at once than the gateway reserves for its
// body: eight copies of the body at the size its strings grow to when the
// gateway encodes them again, 1 MiB, and 256 bytes for each JSON value. Bodies
// of many small values cost up to 50 times their size, most of it for the
// values. Each body runs with last-cluster routing off and on, as last-cluster
// keys encode the conversation once more. The test measures in a child process
// with one processor and a stop-the-world collector, where a body reads nearly
// the same from run to run, so one reading over the reservation fails it.
func TestLargeBodyPeakMemoryStaysWithinItsReservation(t *testing.T) {
	if raceDetector {
		t.Skip("the race detector changes how much the gateway allocates")
	}
	if !runsWithStopTheWorldGC(t) {
		return
	}
	upstream := httptest.NewServer(http.HandlerFunc(largeBodyUpstream))
	t.Cleanup(upstream.Close)

	const size = 4 << 20
	model := `"model":"` + largeBodyListedFunction + `/company-name/model-name"`
	decisionModel := `"model":"` + largeBodyListedFunction + `/company/decision-model"`
	const hi = `[{"role":"user","content":"hi"}]`
	const smallObject = `{"a":0},`
	const largeNumber = `1e20,` // encoded again as 21 digits
	const predicate = `"questions":[{"type":"predicate","name":"escalate"}]`
	const noul = `"questions":{"q1":{"type":"noul"}}`
	text := strings.Repeat("a", size)
	angles := strings.Repeat("<", size)
	html := strings.Repeat("<p>a &amp; b</p>", size/16)
	separators := strings.Repeat("\u2028", size/3)
	invalid := strings.Repeat("\xff", size)
	inputText := `"` + strings.Repeat("a", size/MaxEmbeddingInputs-4) + `",`
	inputTokens := "[" + strings.TrimSuffix(strings.Repeat("1,", size/MaxEmbeddingInputs/2-1), ",") + "],"
	tests := []struct {
		name, path, body string
		status           int
	}{
		{"chat one string", chatCompletionsEndpointPath, "{" + model + `,"messages":[{"role":"user","content":"` + text + `"}]}`, http.StatusOK},
		{"chat one string of <", chatCompletionsEndpointPath, "{" + model + `,"messages":[{"role":"user","content":"` + angles + `"}]}`, http.StatusOK},
		{"chat HTML text", chatCompletionsEndpointPath, "{" + model + `,"messages":[{"role":"user","content":"` + html + `"}]}`, http.StatusOK},
		{"chat one string of U+2028", chatCompletionsEndpointPath, "{" + model + `,"messages":[{"role":"user","content":"` + separators + `"}]}`, http.StatusOK},
		{"chat one string of invalid UTF-8", chatCompletionsEndpointPath, "{" + model + `,"messages":[{"role":"user","content":"` + invalid + `"}]}`, http.StatusOK},
		{"chat many top-level members", chatCompletionsEndpointPath, fillMembers("{"+model+`,"messages":`+hi, size), http.StatusOK},
		{"chat many messages", chatCompletionsEndpointPath, fill("{"+model+`,"messages":[`, `{"role":"user","content":"a"},`, "]}", size), http.StatusOK},
		{"chat many messages of <", chatCompletionsEndpointPath, fill("{"+model+`,"messages":[`, `{"role":"user","content":"<<<<"},`, "]}", size), http.StatusOK},
		{"chat many content parts", chatCompletionsEndpointPath, fill("{"+model+`,"messages":[{"role":"user","content":[`, `{"type":"text","text":"a"},`, "]}]}", size), http.StatusOK},
		{"chat tool parameters of small objects", chatCompletionsEndpointPath, fill("{"+model+`,"messages":`+hi+`,"tools":[{"type":"function","function":{"name":"f","parameters":{"p":[`, smallObject, "]}}}]}", size), http.StatusOK},
		{"chat tool parameters of large numbers", chatCompletionsEndpointPath, fill("{"+model+`,"messages":`+hi+`,"tools":[{"type":"function","function":{"name":"f","parameters":{"p":[`, largeNumber, "]}}}]}", size), http.StatusOK},
		{"chat response schema of small objects", chatCompletionsEndpointPath, fill("{"+model+`,"messages":`+hi+`,"response_format":{"type":"json_schema","json_schema":{"name":"s","schema":{"p":[`, smallObject, "]}}}}", size), http.StatusOK},
		{"chat many tools", chatCompletionsEndpointPath, fill("{"+model+`,"messages":`+hi+`,"tools":[`, `{"type":"function","function":{"name":"f"}},`, "]}", size), http.StatusOK},
		{"chat number array", chatCompletionsEndpointPath, fill("{"+model+`,"messages":`+hi+`,"x":[`, `1,`, "]}", size), http.StatusOK},
		{"responses one string", responsesEndpointPath, "{" + model + `,"input":"` + text + `"}`, http.StatusOK},
		{"responses one string of <", responsesEndpointPath, "{" + model + `,"input":"` + angles + `"}`, http.StatusOK},
		{"responses HTML text", responsesEndpointPath, "{" + model + `,"input":"` + html + `"}`, http.StatusOK},
		{"responses one string of U+2028", responsesEndpointPath, "{" + model + `,"input":"` + separators + `"}`, http.StatusOK},
		{"responses one string of invalid UTF-8", responsesEndpointPath, "{" + model + `,"input":"` + invalid + `"}`, http.StatusOK},
		{"responses message item of <", responsesEndpointPath, "{" + model + `,"input":[{"role":"user","content":"` + angles + `"}]}`, http.StatusOK},
		{"responses many top-level members", responsesEndpointPath, fillMembers("{"+model+`,"input":"hi"`, size), http.StatusOK},
		{"responses many input items", responsesEndpointPath, fill("{"+model+`,"input":[`, `{"role":"user","content":"a"},`, "]}", size), http.StatusOK},
		{"responses many content parts", responsesEndpointPath, fill("{"+model+`,"input":[{"role":"user","content":[`, `{"type":"input_text","text":"a"},`, "]}]}", size), http.StatusOK},
		{"responses tool parameters of small objects", responsesEndpointPath, fill("{"+model+`,"input":"hi","tools":[{"type":"function","name":"f","parameters":{"p":[`, smallObject, "]}}]}", size), http.StatusOK},
		{"responses tool parameters of large numbers", responsesEndpointPath, fill("{"+model+`,"input":"hi","tools":[{"type":"function","name":"f","parameters":{"p":[`, largeNumber, "]}}]}", size), http.StatusOK},
		{"responses many tools", responsesEndpointPath, fill("{"+model+`,"input":"hi","tools":[`, `{"type":"function","name":"f","parameters":{}},`, "]}", size), http.StatusOK},
		{"messages one string", messagesEndpointPath, "{" + model + `,"max_tokens":16,"messages":[{"role":"user","content":"` + text + `"}]}`, http.StatusOK},
		{"messages one string of <", messagesEndpointPath, "{" + model + `,"max_tokens":16,"messages":[{"role":"user","content":"` + angles + `"}]}`, http.StatusOK},
		{"messages one string of U+2028", messagesEndpointPath, "{" + model + `,"max_tokens":16,"messages":[{"role":"user","content":"` + separators + `"}]}`, http.StatusOK},
		{"messages one string of invalid UTF-8", messagesEndpointPath, "{" + model + `,"max_tokens":16,"messages":[{"role":"user","content":"` + invalid + `"}]}`, http.StatusOK},
		{"messages many top-level members", messagesEndpointPath, fillMembers("{"+model+`,"max_tokens":16,"messages":`+hi, size), http.StatusOK},
		{"messages many messages", messagesEndpointPath, fill("{"+model+`,"max_tokens":16,"messages":[`, `{"role":"user","content":"a"},`, "]}", size), http.StatusOK},
		{"messages tool schema of small objects", messagesEndpointPath, fill("{"+model+`,"max_tokens":16,"messages":`+hi+`,"tools":[{"name":"f","input_schema":{"p":[`, smallObject, "]}}]}", size), http.StatusOK},
		{"embeddings one string", embeddingsEndpointPath, "{" + model + `,"input":["` + text + `"]}`, http.StatusOK},
		{"embeddings one string of <", embeddingsEndpointPath, "{" + model + `,"input":["` + angles + `"]}`, http.StatusOK},
		{"embeddings many top-level members", embeddingsEndpointPath, fillMembers("{"+model+`,"input":["hi"]`, size), http.StatusOK},
		{"embeddings the most inputs", embeddingsEndpointPath, fill("{"+model+`,"input":[`, inputText, "]}", size), http.StatusOK},
		{"embeddings over the most inputs", embeddingsEndpointPath, fill("{"+model+`,"input":[`, `"a",`, "]}", size), http.StatusBadRequest},
		{"embeddings token array", embeddingsEndpointPath, fill("{"+model+`,"input":[`, `1,`, "]}", size), http.StatusOK},
		{"embeddings the most token arrays", embeddingsEndpointPath, fill("{"+model+`,"input":[`, inputTokens, "]}", size), http.StatusOK},
		{"embeddings over the most token arrays", embeddingsEndpointPath, fill("{"+model+`,"input":[`, `[1],`, "]}", size), http.StatusBadRequest},
		{"decisions one string", decisionsEndpointPath, "{" + decisionModel + "," + predicate + `,"input":"` + text + `"}`, http.StatusOK},
		{"decisions one string of <", decisionsEndpointPath, "{" + decisionModel + "," + predicate + `,"input":"` + angles + `"}`, http.StatusOK},
		{"system one one string", systemOneEndpointPath, "{" + decisionModel + "," + noul + `,"state":"` + text + `"}`, http.StatusOK},
		{"system one one string of <", systemOneEndpointPath, "{" + decisionModel + "," + noul + `,"state":"` + angles + `"}`, http.StatusOK},
	}
	for _, lastCluster := range []bool{false, true} {
		e := newPassthroughAPIWithConfig(t, upstream.URL, largeBodyPeakConfig(lastCluster))
		t.Run(fmt.Sprintf("last cluster %t", lastCluster), func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					req := httptest.NewRequest(http.MethodPost, tt.path, nil)
					req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
					reserved := requestBodyReservation(req, []byte(tt.body))

					var rec *httptest.ResponseRecorder
					peak := peakLiveHeap(func() { rec = servePassthroughRequest(t, e, tt.path, tt.body) })
					require.Equal(t, tt.status, rec.Code, rec.Body.String())
					t.Logf("peak %.1fx the body size, %.0f%% of the reservation", float64(peak)/float64(len(tt.body)), 100*float64(peak)/float64(reserved))
					require.LessOrEqual(t, int64(peak), reserved, "held %d bytes at once for a %d-byte body; the reservation is %d", peak, len(tt.body), reserved)
				})
			}
		})
	}
}
