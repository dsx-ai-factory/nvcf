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

package lastcluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/olric-data/olric"
)

type olricStoreErrorDMap struct {
	olric.DMap
	getFn func(context.Context, string) (*olric.GetResponse, error)
	putFn func(context.Context, string, interface{}, ...olric.PutOption) error
}

func (d *olricStoreErrorDMap) Get(ctx context.Context, key string) (*olric.GetResponse, error) {
	return d.getFn(ctx, key)
}

func (d *olricStoreErrorDMap) Put(
	ctx context.Context,
	key string,
	value interface{},
	options ...olric.PutOption,
) error {
	return d.putFn(ctx, key, value, options...)
}

func TestOlricStoreGetWrapsDMapGetError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("dmap get failed")
	store := NewOlricStore(&olricStoreErrorDMap{
		getFn: func(context.Context, string) (*olric.GetResponse, error) {
			return nil, wantErr
		},
	})

	value, ok, err := store.Get(context.Background(), "key")
	if value != "" || ok {
		t.Fatalf("Get() = %q, %v; want empty value and ok=false", value, ok)
	}
	if !errors.Is(err, wantErr) || err.Error() != "olric get: dmap get failed" {
		t.Fatalf("Get() error = %v; want wrapped DMap error", err)
	}
}

func TestOlricStoreSetWrapsDMapPutError(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("dmap put failed")
	var gotKey string
	var gotValue interface{}
	var gotOptionCount int
	store := NewOlricStore(&olricStoreErrorDMap{
		putFn: func(_ context.Context, key string, value interface{}, options ...olric.PutOption) error {
			gotKey, gotValue, gotOptionCount = key, value, len(options)
			return wantErr
		},
	})

	err := store.Set(context.Background(), "key", "value", time.Second)
	if !errors.Is(err, wantErr) || err.Error() != "olric put: dmap put failed" {
		t.Fatalf("Set() error = %v; want wrapped DMap error", err)
	}
	if gotKey != "key" || gotValue != "value" || gotOptionCount != 1 {
		t.Fatalf("Put() args = (%q, %v, %d options); want (key, value, 1 option)", gotKey, gotValue, gotOptionCount)
	}
}

