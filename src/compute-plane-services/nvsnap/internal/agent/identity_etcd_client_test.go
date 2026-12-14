// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// gatewayContract runs the calls the identity restore makes against e, a
// registry with no lease id.
func gatewayContract(t *testing.T, e identityEtcd, id int64) {
	t.Helper()
	ctx := context.Background()
	if info, err := e.TimeToLive(ctx, id, true); err != nil || info.TTL != -1 {
		t.Fatalf("unknown lease: %+v %v", info, err)
	}
	if err := e.Grant(ctx, id, 30); err != nil {
		t.Fatal(err)
	}
	if err := e.Grant(ctx, id, 30); !errors.Is(err, errLeaseExists) {
		t.Fatalf("grant of a live lease: %v", err)
	}
	// Keys under a prefix of the test's own lease ID: a shared etcd may
	// hold other registrations under v1/, or another run's.
	prefix := "v1/gwtest/" + strconv.FormatInt(id, 16) + "/"
	key := prefix + "instances/x/y/z/1"
	if err := e.Put(ctx, []byte(key), []byte(`{"a":1}`), id); err != nil {
		t.Fatal(err)
	}
	info, err := e.TimeToLive(ctx, id, true)
	if err != nil || info.GrantedTTL != 30 || info.TTL <= 0 || len(info.Keys) != 1 || string(info.Keys[0]) != key {
		t.Fatalf("timetolive: %+v %v", info, err)
	}
	kvs, err := e.RangePrefix(ctx, []byte(prefix))
	if err != nil || len(kvs) != 1 || kvs[0].Lease != id || string(kvs[0].Value) != `{"a":1}` {
		t.Fatalf("range: %+v %v", kvs, err)
	}
	if kv, err := e.Get(ctx, []byte(key)); err != nil || kv == nil {
		t.Fatalf("get: %v %v", kv, err)
	}
	if kv, err := e.Get(ctx, []byte("nope")); err != nil || kv != nil {
		t.Fatalf("get of a missing key: %v %v", kv, err)
	}
	if ttl, err := e.KeepAlive(ctx, id); err != nil || ttl != 30 {
		t.Fatalf("keepalive: %d %v", ttl, err)
	}
	if err := e.Revoke(ctx, id); err != nil {
		t.Fatal(err)
	}
	if kvs, err := e.RangePrefix(ctx, []byte(prefix)); err != nil || len(kvs) != 0 {
		t.Fatalf("revoke left the lease's keys: %+v %v", kvs, err)
	}
	if err := e.Revoke(ctx, id); err != nil {
		t.Fatalf("revoke of a gone lease: %v", err)
	}
	if ttl, err := e.KeepAlive(ctx, id); err != nil || ttl != 0 {
		t.Fatalf("keepalive of a gone lease: %d %v", ttl, err)
	}
	if err := e.Put(ctx, []byte("k"), []byte("v"), id); err == nil {
		t.Fatal("put under a gone lease")
	}
	// The same ID can be granted again once it is gone.
	if err := e.Grant(ctx, id, 5); err != nil {
		t.Fatalf("grant again: %v", err)
	}
	_ = e.Revoke(ctx, id)
}

func TestEtcdGateway_Fake(t *testing.T) {
	gatewayContract(t, newFakeEtcd(t).client(), idLease)
}

// The same contract against a real etcd's gateway, when one is given:
// NVSNAP_TEST_ETCD_URL=http://127.0.0.1:2379 (etcd v3.5).
func TestEtcdGateway_RealEtcd(t *testing.T) {
	u := os.Getenv("NVSNAP_TEST_ETCD_URL")
	if u == "" {
		t.Skip("NVSNAP_TEST_ETCD_URL not set")
	}
	gatewayContract(t, &etcdGateway{bases: []string{u}, client: http.DefaultClient}, time.Now().UnixNano())
}

// A base that does not answer is passed over for the next.
func TestEtcdGateway_NextBase(t *testing.T) {
	f := newFakeEtcd(t)
	g := &etcdGateway{bases: []string{"http://127.0.0.1:1", f.srv.URL}, client: f.srv.Client()}
	if info, err := g.TimeToLive(context.Background(), 1, false); err != nil || info.TTL != -1 {
		t.Fatalf("%+v %v", info, err)
	}
}

func TestPrefixEnd(t *testing.T) {
	if string(prefixEnd([]byte("v1/"))) != "v10" || string(prefixEnd([]byte{'a', 0xff})) != "b" {
		t.Error("prefixEnd")
	}
}

// Capture, expiry and regrant of a worker's identity against a real
// etcd, when one is given (NVSNAP_TEST_ETCD_URL): the spike's sequence.
func TestIdentityRoundTrip_RealEtcd(t *testing.T) {
	u := os.Getenv("NVSNAP_TEST_ETCD_URL")
	if u == "" {
		t.Skip("NVSNAP_TEST_ETCD_URL not set")
	}
	fastIdentity(t)
	identityExpirySlack = 3 * time.Second // a real etcd expires leases on its own ticks
	ctx := context.Background()
	e := &etcdGateway{bases: []string{u}, client: http.DefaultClient}
	id := time.Now().UnixNano() &^ 0xff
	hex := strconv.FormatUint(uint64(id), 16) //nolint:gosec // a lease ID's bits
	if err := e.Grant(ctx, id, 2); err != nil {
		t.Fatal(err)
	}
	inst := "v1/instances/rt/backend/generate/" + hex
	mdc := "v1/mdc/rt/backend/generate/" + hex
	if err := e.Put(ctx, []byte(inst), []byte(`{"transport":{"nats_tcp":"rt.generate-`+hex+`"}}`), id); err != nil {
		t.Fatal(err)
	}
	if err := e.Put(ctx, []byte(mdc), []byte(`{"path":"http://`+idOldIP+`:9090/x"}`), id); err != nil {
		t.Fatal(err)
	}
	got, err := readIdentity(ctx, e, []string{idOldIP}, "etcd:2379")
	if err != nil || got.Lease != id || got.TTL != 2 || len(got.Keys) != 2 {
		t.Fatalf("read: %+v %v", got, err)
	}
	if err = regrant(ctx, e, got, idNewIP, idLog()); identityDecision(err) != identityRefusedLiveLease {
		t.Fatalf("grant while live: %v", err)
	}
	if err = awaitLeaseFree(ctx, e, id, 2); err != nil { // the source is gone: expires
		t.Fatal(err)
	}
	if err = regrant(ctx, e, got, idNewIP, idLog()); err != nil {
		t.Fatal(err)
	}
	kv, err := e.Get(ctx, []byte(mdc))
	if err != nil || kv == nil || kv.Lease != id || !strings.Contains(string(kv.Value), "//"+idNewIP+":") {
		t.Fatalf("rewritten key: %+v %v", kv, err)
	}
	_ = e.Revoke(ctx, id)
}

// PutOwned against a real etcd: an absent key is created, a key already
// under the lease is kept as it is (the resumed worker's newer value), and
// another lease's key is refused.
func TestPutOwned_RealEtcd(t *testing.T) {
	u := os.Getenv("NVSNAP_TEST_ETCD_URL")
	if u == "" {
		t.Skip("NVSNAP_TEST_ETCD_URL not set")
	}
	ctx := context.Background()
	e := &etcdGateway{bases: []string{u}, client: http.DefaultClient}
	mine, other := time.Now().UnixNano()&^0xff, time.Now().UnixNano()|0xff
	t.Cleanup(func() { _ = e.Revoke(ctx, mine); _ = e.Revoke(ctx, other) })
	for _, id := range []int64{mine, other} {
		if err := e.Grant(ctx, id, 30); err != nil {
			t.Fatal(err)
		}
	}
	k := []byte("v1/putowned/" + strconv.FormatInt(mine, 16))
	if ok, err := e.PutOwned(ctx, k, []byte("a"), mine); err != nil || !ok {
		t.Fatalf("absent key: %v %v", ok, err)
	}
	if ok, err := e.PutOwned(ctx, k, []byte("b"), mine); err != nil || !ok {
		t.Fatalf("own key: %v %v", ok, err)
	}
	if ok, err := e.PutOwned(ctx, k, []byte("c"), other); err != nil || ok {
		t.Fatalf("another lease's key: %v %v", ok, err)
	}
	if kv, _ := e.Get(ctx, k); kv == nil || string(kv.Value) != "a" || kv.Lease != mine {
		t.Fatalf("key now %+v", kv)
	}
}

// A key absent when writeIdentityKeys read it, then written by the resumed
// worker under the lease while the request plane was awaited, keeps the
// worker's value: the write decides at write time, not from the read.
func TestPutOwned_KeepsTheWorkersNewerValue(t *testing.T) {
	f := newFakeEtcd(t)
	f.grant(idLease, 30)
	f.put("v1/instances/w", "worker-new", idLease)
	e := f.client()
	owned, err := e.PutOwned(context.Background(), []byte("v1/instances/w"), []byte("capture-old"), idLease)
	if err != nil || !owned {
		t.Fatalf("PutOwned = %v, %v; want owned", owned, err)
	}
	if v, _ := f.value("v1/instances/w"); v != "worker-new" {
		t.Errorf("value = %q, want the worker's %q kept", v, "worker-new")
	}
	if owned, _ := e.PutOwned(context.Background(), []byte("v1/instances/absent"), []byte("x"), idLease); !owned {
		t.Error("absent key not created")
	}
	if v, ok := f.value("v1/instances/absent"); !ok || v != "x" {
		t.Errorf("absent key = %q %v, want created", v, ok)
	}
	f.grant(idLease+1, 30)
	f.put("v1/instances/other", "theirs", idLease+1)
	if owned, err := e.PutOwned(context.Background(), []byte("v1/instances/other"), []byte("x"), idLease); owned || err != nil {
		t.Errorf("another lease's key: owned %v, err %v; want a refusal without error", owned, err)
	}
}

// PutOwned decides at one revision: a key under the lease that is deleted
// right after the write's transaction is still reported owned, never
// refused as another lease's (a second read could find it gone and refuse
// a key nothing else owns).
func TestPutOwned_OneRevision(t *testing.T) {
	f := newFakeEtcd(t)
	f.grant(idLease, 30)
	f.put("v1/instances/w", "mine", idLease)
	f.onTxnReply = func() { delete(f.kvs, "v1/instances/w") }
	owned, err := f.client().PutOwned(context.Background(), []byte("v1/instances/w"), []byte("x"), idLease)
	if err != nil || !owned {
		t.Fatalf("PutOwned = %v, %v; want owned (the lease held it at the write)", owned, err)
	}
	if n := f.calls["/v3/kv/txn"]; n != 1 {
		t.Errorf("%d transactions; want one", n)
	}
}

// The fake refuses a comparison it does not evaluate, so a client that
// sent one would fail its tests instead of passing on equality.
func TestFakeEtcd_RefusesUnsupportedComparison(t *testing.T) {
	f := newFakeEtcd(t)
	g := f.client().(*etcdGateway)
	k := b64([]byte("k"))
	for _, cmp := range []map[string]string{
		{"key": k, "result": "NOT_EQUAL", "target": "VERSION", "version": "0"},
		{"key": k, "target": "VERSION", "version": "0"},
		{"key": k, "result": "EQUAL", "target": "VALUE", "value": k},
	} {
		var out struct{}
		err := g.post(context.Background(), "/v3/kv/txn", map[string]any{"compare": []any{cmp}}, &out)
		var ge *gatewayError
		if !errors.As(err, &ge) || ge.Status != http.StatusBadRequest {
			t.Errorf("comparison %v: %v; want refused", cmp, err)
		}
	}
	var out struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := g.post(context.Background(), "/v3/kv/txn", map[string]any{"compare": []any{map[string]string{"key": k, "result": "EQUAL", "target": "VERSION", "version": "0"}}}, &out); err != nil || !out.Succeeded {
		t.Errorf("EQUAL on an absent key's version: %+v %v", out, err)
	}
}

// A grant whose request reached one endpoint and whose answer was lost is
// retried at the next, which finds the ID live, perhaps from that very
// grant: reported as ambiguous, not as a live holder, and refused as an
// error with the lease left alone. A first endpoint that refuses the
// connection never received the grant: a live ID there is a live holder.
func TestEtcdGateway_GrantAmbiguousAcrossFailover(t *testing.T) {
	f := newFakeEtcd(t)
	// lost applies each request at the fake and drops the answer.
	lost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequest(r.Method, f.srv.URL+r.URL.Path, r.Body)
		if resp, err := f.srv.Client().Do(req); err == nil {
			_ = resp.Body.Close()
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(lost.Close)
	ctx := context.Background()
	g := &etcdGateway{bases: []string{lost.URL, f.srv.URL}, client: f.srv.Client()}
	err := g.Grant(ctx, idLease, 30)
	if !errors.Is(err, errLeaseGrantAmbiguous) || errors.Is(err, errLeaseExists) {
		t.Fatalf("grant after a lost answer: %v; want ambiguous", err)
	}
	if !f.live(idLease) {
		t.Fatal("the first endpoint's grant was not applied (test setup)")
	}
	id := &capturedIdentity{Lease: idLease, TTL: 30}
	if d := identityDecision(grantLease(ctx, g, id)); d != identityRefusedError {
		t.Errorf("decision %q; want %q", d, identityRefusedError)
	}
	if !f.live(idLease) {
		t.Error("a lease of unconfirmed ownership was revoked")
	}
	refused := &etcdGateway{bases: []string{"http://127.0.0.1:1", f.srv.URL}, client: f.srv.Client()}
	if err := refused.Grant(ctx, idLease, 30); !errors.Is(err, errLeaseExists) {
		t.Fatalf("grant of a live lease after a refused connection: %v; want it live", err)
	}
	if d := identityDecision(grantLease(ctx, refused, id)); d != identityRefusedLiveLease {
		t.Errorf("decision %q; want %q", d, identityRefusedLiveLease)
	}
}
