package ratelimit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/olric-data/olric"
)

type getRecordingOlricDMapForStoreTest struct {
	olric.DMap
	called bool
	gotCtx context.Context
	gotKey string
	resp   *olric.GetResponse
	err    error
}

func (f *getRecordingOlricDMapForStoreTest) Get(ctx context.Context, key string) (*olric.GetResponse, error) {
	f.called = true
	f.gotCtx = ctx
	f.gotKey = key
	return f.resp, f.err
}

func TestOlricDMapStoreGetBucketKeyNotFound(t *testing.T) {
	ctx := context.Background()
	fake := &getRecordingOlricDMapForStoreTest{err: olric.ErrKeyNotFound}
	store := NewOlricStore(fake)

	state, found, err := store.GetBucket(ctx, "bucket-key")
	if err != nil {
		t.Fatalf("GetBucket returned error for not-found key: %v", err)
	}
	if found || state != (bucketState{}) {
		t.Fatalf("GetBucket = (%+v, %v), want zero state and not found", state, found)
	}
	if !fake.called || fake.gotCtx != ctx || fake.gotKey != "bucket-key" {
		t.Fatalf("DMap.Get forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
}

func TestOlricDMapStoreGetBucketWrapsGetError(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("get boom")
	fake := &getRecordingOlricDMapForStoreTest{err: errBoom}
	store := NewOlricStore(fake)

	state, found, err := store.GetBucket(ctx, "bucket-key")
	if err == nil || !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "olric get:") {
		t.Fatalf("GetBucket error = %v, want wrapped DMap.Get error", err)
	}
	if found || state != (bucketState{}) {
		t.Fatalf("GetBucket = (%+v, %v), want zero state and not found", state, found)
	}
	if !fake.called || fake.gotCtx != ctx || fake.gotKey != "bucket-key" {
		t.Fatalf("DMap.Get forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
}

func TestOlricDMapStoreGetBucketRejectsEmptyResponse(t *testing.T) {
	fake := &getRecordingOlricDMapForStoreTest{resp: &olric.GetResponse{}}
	store := NewOlricStore(fake)

	state, found, err := store.GetBucket(context.Background(), "bucket-key")
	if err == nil || !strings.Contains(err.Error(), "olric get ") {
		t.Fatalf("GetBucket error = %v, want response decode/unmarshal error", err)
	}
	if found || state != (bucketState{}) {
		t.Fatalf("GetBucket = (%+v, %v), want zero state and not found", state, found)
	}
	if !fake.called || fake.gotKey != "bucket-key" {
		t.Fatalf("DMap.Get forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
}

type casRecordingOlricDMapForStoreTest struct {
	olric.DMap
	called     bool
	gotCtx     context.Context
	gotKey     string
	gotOld     []byte
	gotNew     interface{}
	gotOptions []olric.PutOption
	swapped    bool
	err        error
}

func (f *casRecordingOlricDMapForStoreTest) CompareAndSwap(
	ctx context.Context,
	key string,
	old []byte,
	new interface{},
	options ...olric.PutOption,
) (bool, *olric.GetResponse, error) {
	f.called = true
	f.gotCtx = ctx
	f.gotKey = key
	f.gotOld = old
	f.gotNew = new
	f.gotOptions = append([]olric.PutOption(nil), options...)
	return f.swapped, nil, f.err
}

func TestOlricDMapStoreCompareAndSetBucketNilExpected(t *testing.T) {
	ctx := context.Background()
	fake := &casRecordingOlricDMapForStoreTest{swapped: true}
	store := NewOlricStore(fake)
	newState := bucketState{Value: 42, LastRefill: 1234}

	swapped, err := store.CompareAndSetBucket(ctx, "bucket-key", nil, newState, 7*time.Second)
	if err != nil || !swapped {
		t.Fatalf("CompareAndSetBucket = (%v, %v), want (true, nil)", swapped, err)
	}
	if !fake.called || fake.gotCtx != ctx || fake.gotKey != "bucket-key" {
		t.Fatalf("CompareAndSwap forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
	if fake.gotOld != nil {
		t.Fatalf("CompareAndSwap old argument = %#v, want nil []byte", fake.gotOld)
	}
	newBytes, ok := fake.gotNew.([]byte)
	if !ok {
		t.Fatalf("CompareAndSwap new argument type = %T, want []byte", fake.gotNew)
	}
	var gotNew bucketState
	if err := json.Unmarshal(newBytes, &gotNew); err != nil || gotNew != newState {
		t.Fatalf("forwarded new state = %+v, decode error = %v, want %+v", gotNew, err, newState)
	}
	if len(fake.gotOptions) != 1 {
		t.Fatalf("CompareAndSwap option count = %d, want one TTL option", len(fake.gotOptions))
	}
}

func TestOlricDMapStoreCompareAndSetBucketForwardsExpectedState(t *testing.T) {
	ctx := context.Background()
	fake := &casRecordingOlricDMapForStoreTest{swapped: false}
	store := NewOlricStore(fake)
	expected := bucketState{Value: 7, LastRefill: 100}
	newState := bucketState{Value: 8, LastRefill: 200}

	swapped, err := store.CompareAndSetBucket(ctx, "bucket-key", &expected, newState, time.Second)
	if err != nil || swapped {
		t.Fatalf("CompareAndSetBucket = (%v, %v), want (false, nil)", swapped, err)
	}
	if !fake.called || fake.gotCtx != ctx || fake.gotKey != "bucket-key" {
		t.Fatalf("CompareAndSwap forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
	var gotExpected bucketState
	if err := json.Unmarshal(fake.gotOld, &gotExpected); err != nil || gotExpected != expected {
		t.Fatalf("forwarded expected state = %+v, decode error = %v, want %+v", gotExpected, err, expected)
	}
	newBytes, ok := fake.gotNew.([]byte)
	if !ok {
		t.Fatalf("CompareAndSwap new argument type = %T, want []byte", fake.gotNew)
	}
	var gotNew bucketState
	if err := json.Unmarshal(newBytes, &gotNew); err != nil || gotNew != newState {
		t.Fatalf("forwarded new state = %+v, decode error = %v, want %+v", gotNew, err, newState)
	}
}

func TestOlricDMapStoreCompareAndSetBucketWrapsSwapError(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("cas boom")
	fake := &casRecordingOlricDMapForStoreTest{swapped: true, err: errBoom}
	store := NewOlricStore(fake)

	swapped, err := store.CompareAndSetBucket(ctx, "bucket-key", nil, bucketState{Value: 3}, time.Second)
	if swapped {
		t.Fatal("CompareAndSetBucket returned swapped=true on CompareAndSwap error")
	}
	if err == nil || !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "olric cas:") {
		t.Fatalf("CompareAndSetBucket error = %v, want wrapped CompareAndSwap error", err)
	}
	if !fake.called || fake.gotCtx != ctx || fake.gotKey != "bucket-key" {
		t.Fatalf("CompareAndSwap forwarding mismatch: called=%v key=%q", fake.called, fake.gotKey)
	}
}
