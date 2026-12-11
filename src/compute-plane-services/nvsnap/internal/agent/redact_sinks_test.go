// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Hostile tests of every sink a failure's evidence reaches: the group
// record (a ConfigMap), the agent's log and Kubernetes events. Each plants
// synthetic secrets where a workload or a probe would put real ones (its
// log, its termination message, its events, a probe's URL), runs the real
// code path, and greps every sink for them. Each also checks that the
// sink did receive the planted text's harmless part, so a path that did
// not run cannot pass.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	fakerest "k8s.io/client-go/rest/fake"
	k8sevents "k8s.io/client-go/tools/record"
)

// synth joins parts: a synthetic secret, built from parts so that secret
// scanners do not flag the test.
func synth(parts ...string) string { return strings.Join(parts, "") }

// plantedSecret is a synthetic secret as a workload would print it, and
// the part of it that must not reach any sink.
type plantedSecret struct {
	name, text, marker string
}

// plantedSecrets are one of each kind the redactor must remove.
func plantedSecrets() []plantedSecret {
	return []plantedSecret{
		{"azure SAS URL", synth("https://acct.blob.core.windows.net/ckpt/b.tar?sv=2022-11-02&se=2026-12-31T00%3A00%3A00Z&sr=b&sp=r&sig=", "AZSIGsynth0123456789abcdef", "%2B%3D"), "AZSIGsynth0123456789"},
		{"AWS presigned URL", synth("https://bkt.s3.amazonaws.com/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=", "AKIDSYNTHCRED", "%2F20261211%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=", "AWSSIGsynth0123456789abcdef"), "AWSSIGsynth0123456789"},
		{"AWS presigned credential", synth("https://bkt.s3.amazonaws.com/k?X-Amz-Credential=", "AKIDSYNTHCRED", "%2F20261211"), "AKIDSYNTHCRED"},
		{"GCS signed URL", synth("https://storage.googleapis.com/b/o?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Signature=", "GCSSIGsynth0123456789abcdef"), "GCSSIGsynth0123456789"},
		{"URL userinfo password", synth("https://deploy:", "USERINFOsynth99", "@registry.example.com/v2/"), "USERINFOsynth99"},
		{"URL userinfo token", synth("https://", "TOKENUSERsynth77", "@git.example.com/org/repo.git"), "TOKENUSERsynth77"},
		{"bearer header", synth("Authorization: Bearer ", "BEARERsynth0123456789"), "BEARERsynth0123456789"},
		{"basic header", synth("authorization: Basic ", "QkFTSUNzeW50aDpwYXNz"), "QkFTSUNzeW50aDpwYXNz"},
		{"token header", synth("Authorization: token ", "TOKHDRsynth0123456789"), "TOKHDRsynth0123456789"},
		{"HF_TOKEN", synth("HF_TOKEN=", "HFTOKsynth0123"), "HFTOKsynth0123"},
		{"password", synth("password: ", "PWDsynth0123"), "PWDsynth0123"},
		{"client secret", synth("client_secret=", "CSECsynth0123"), "CSECsynth0123"},
		{"api key", synth("api_key=", "APIKEYsynth0123"), "APIKEYsynth0123"},
		{"CLI token flag", synth("--token ", "FLAGTOKsynth0123"), "FLAGTOKsynth0123"},
		{"JWT", synth("eyJ", "hbGciOiJIUzI1NiJ9", ".eyJ", "zdWIiOiJzeW50aCJ9", ".", "JWTSIGsynth0123456789"), "JWTSIGsynth0123456789"},
		{"bare query sig", synth("GET /ckpt/b.tar?sp=r&sig=", "BARESIGsynth0123456789", " 403"), "BARESIGsynth0123456789"},
	}
}

// probeToken is a token in an HTTP probe's URL.
var probeToken = synth("PROBETOKsynth", "0123456789")

// plantedContext is a harmless line beside the secrets: each sink must
// keep it, so that a path that did not run cannot pass.
const plantedContext = "nvsnap-planted-context-line"

// plantedText is every planted secret, one per line, with plantedContext.
func plantedText() string {
	var b strings.Builder
	b.WriteString(plantedContext + "\n")
	for _, s := range plantedSecrets() {
		b.WriteString("worker: " + s.text + "\n")
	}
	return b.String()
}

// assertNoSecret fails t when sink's output holds any planted secret, or
// lacks plantedContext when mustHaveContext.
func assertNoSecret(t *testing.T, sink, out string, mustHaveContext bool) {
	t.Helper()
	if mustHaveContext && !strings.Contains(out, plantedContext) {
		t.Errorf("%s: the planted text never reached this sink (path did not run?):\n%s", sink, out)
	}
	for _, s := range plantedSecrets() {
		if strings.Contains(out, s.marker) {
			t.Errorf("%s leaks the %s (%s)", sink, s.name, s.marker)
		}
	}
	if strings.Contains(out, probeToken) {
		t.Errorf("%s leaks the probe URL's token", sink)
	}
}

// plantedLogs is a kube client whose every pod log read returns body.
type plantedLogs struct {
	kubernetes.Interface
	body string
}

func (p plantedLogs) CoreV1() typedcorev1.CoreV1Interface {
	return plantedCore{p.Interface.CoreV1(), p.body}
}

type plantedCore struct {
	typedcorev1.CoreV1Interface
	body string
}

func (c plantedCore) Pods(ns string) typedcorev1.PodInterface {
	return plantedPods{c.CoreV1Interface.Pods(ns), ns, c.body}
}

type plantedPods struct {
	typedcorev1.PodInterface
	ns, body string
}

func (p plantedPods) GetLogs(name string, opts *corev1.PodLogOptions) *rest.Request {
	_ = p.PodInterface.GetLogs(name, opts) // the fake's reactors still see the read
	c := &fakerest.RESTClient{
		Client: fakerest.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(p.body))}, nil
		}),
		NegotiatedSerializer: scheme.Codecs.WithoutConversion(),
		GroupVersion:         corev1.SchemeGroupVersion,
		VersionedAPIPath:     "/api/v1/namespaces/" + p.ns + "/pods/" + name + "/log",
	}
	return c.Request()
}

// sinkAgent is a fallback agent whose log reads return the planted text,
// whose log is the agent's own logger writing to the returned buffer, and
// whose events go to the returned recorder.
func sinkAgent(t *testing.T) (*Agent, *bytes.Buffer, *k8sevents.FakeRecorder) {
	t.Helper()
	a, _ := fallbackAgent(t)
	a.kubeClient = plantedLogs{a.kubeClient, plantedText()}
	var buf bytes.Buffer
	a.log = sinkLogger(&buf)
	rec := k8sevents.NewFakeRecorder(64)
	a.events = rec
	return a, &buf, rec
}

// recorded is every event rec holds.
func recorded(rec *k8sevents.FakeRecorder) string {
	var b strings.Builder
	for {
		select {
		case e := <-rec.Events:
			b.WriteString(e + "\n")
		default:
			return b.String()
		}
	}
}

// allRecords is every ConfigMap value in the agent's record namespace.
func allRecords(t *testing.T, a *Agent) string {
	t.Helper()
	list, err := a.kubeClient.CoreV1().ConfigMaps(a.criuFailedNamespace()).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, cm := range list.Items {
		for k, v := range cm.Data {
			b.WriteString(cm.Name + "/" + k + "=" + v + "\n")
		}
	}
	return b.String()
}

// #3975 P1: the first failed run's log tail under the library, logged once
// per pod, carried a workload's bearer token (and every other secret its
// log printed) verbatim into the agent's log.
func TestRedactSinks_FirstFailedRunLog(t *testing.T) {
	a, buf, rec := sinkAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 1, 1))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := a.kubeClient.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)
	if !strings.Contains(buf.String(), "first failed run") {
		t.Fatalf("the first failed run was not logged:\n%s", buf.String())
	}
	assertNoSecret(t, "agent log", buf.String(), true)
	assertNoSecret(t, "group record", allRecords(t, a), false)
	assertNoSecret(t, "events", recorded(rec), false)
}

// #3982 P1 and P2: a pod replaced after failing under the library. Its
// evidence (termination message, probes, events, log tails) goes to the
// group record, and its log tail to the agent's log. A signed URL in the
// log tail and a token in a readiness probe's URL reached the record.
func TestRedactSinks_ReplacedPodEvidence(t *testing.T) {
	a, buf, rec := sinkAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	now := time.Now()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	term := pod.Status.ContainerStatuses[0].LastTerminationState.Terminated
	term.StartedAt, term.FinishedAt = metav1.NewTime(now.Add(-time.Minute)), metav1.NewTime(now)
	term.Message = plantedText()
	pod.Spec.Containers[0].ReadinessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health?token=" + probeToken, Port: intstr.FromInt32(8000)}},
	}
	pod.Spec.Containers[0].LivenessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/live?sig=" + probeToken + "&sv=1", Port: intstr.FromInt32(8000)}},
	}
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := a.kubeClient.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.kubeClient.CoreV1().Events("fn").Create(ctx, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "k", Namespace: "fn"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: "fn", Name: "engine-0", UID: "uid-0"},
		Reason:         "Unhealthy", Message: "Readiness probe failed: " + plantedText(), LastTimestamp: metav1.NewTime(now),
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.considerFallback(ctx, pod)
	records := allRecords(t, a)
	if !strings.Contains(records, groupGPUShareEvidenceKey) {
		t.Fatalf("no evidence on the record:\n%s", records)
	}
	if !strings.Contains(records, "/health") || !strings.Contains(records, "/live") {
		t.Errorf("the record lost the probes' paths:\n%s", records)
	}
	assertNoSecret(t, "group record", records, true)
	assertNoSecret(t, "agent log", buf.String(), true)
	assertNoSecret(t, "events", recorded(rec), false)
}

// Kubernetes events the agent records carry what callers format into
// them: an error naming a signed URL among them.
func TestRedactSinks_KubernetesEvents(t *testing.T) {
	a, _, rec := sinkAgent(t)
	pod := enginePod(0)
	a.event(pod, true, "FetchFailed", "fetch failed: %s", plantedText())
	a.event(pod, false, "Fetched", "%s", plantedText())
	assertNoSecret(t, "events", recorded(rec), true)
}

// Every agent log line, not only the evidence's: fields, errors and the
// message itself.
func TestRedactSinks_AgentLogFieldsAndErrors(t *testing.T) {
	a, buf, _ := sinkAgent(t)
	a.log.WithField("url", plantedText()).WithError(errors.New(plantedText())).Warn("fetch failed: " + plantedText())
	a.log.WithFields(logrus.Fields{"tails": []string{plantedText()}}).Info("tails")
	assertNoSecret(t, "agent log", buf.String(), true)
}

// #3982: a failed capture keeps its members' evidence (captureEvidence)
// and its error (reason) on the record, and a failed restore its pod's
// (restoreEvidence). The error can name a signed URL; the evidence holds
// the workload's log tails, termination message and events.
func TestRedactSinks_CaptureAndRestoreEvidence(t *testing.T) {
	a, buf, rec := sinkAgent(t)
	c := &criuAutoRestorer{a: a}
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 2, 137))
	pod.Status.ContainerStatuses[0].LastTerminationState.Terminated.Message = plantedText()
	pod.Spec.Containers[0].ReadinessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/health?token=" + probeToken, Port: intstr.FromInt32(8000)}},
	}
	if _, err := a.kubeClient.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{}
	c.captureFailed(ctx, data, []*corev1.Pod{pod}, errors.New("upload failed: "+plantedText()), logrus.NewEntry(a.log))
	if data[groupCaptureEvidenceKey] == "" || data["reason"] == "" {
		t.Fatalf("capture failure not recorded: %v", data)
	}
	var b strings.Builder
	for k, v := range data {
		b.WriteString(k + "=" + v + "\n")
	}
	assertNoSecret(t, "capture record", b.String(), true)

	restore := a.podEvidence(ctx, "fn", pod.Name, pod.UID, logrus.NewEntry(a.log))
	if restore.Empty() {
		t.Fatal("no restore evidence")
	}
	assertNoSecret(t, "restore evidence", restore.String(), true)
	assertNoSecret(t, "agent log", buf.String(), true)
	assertNoSecret(t, "events", recorded(rec), false)
}
