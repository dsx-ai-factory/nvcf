package pool

import (
	"context"
	"errors"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

type poolTestItem struct {
	id   int
	data []byte
}

func TestPoolNewGetAndPut(t *testing.T) {
	next := 0
	p := New(func() *poolTestItem {
		next++
		return &poolTestItem{id: next}
	})

	first := p.Get()
	if first == nil || first.id != 1 || next != 1 {
		t.Fatalf("first Get() = (item=%v, next=%d), want (id=1, next=1)", first, next)
	}

	second := p.Get()
	if second == nil || second.id != 2 || next != 2 {
		t.Fatalf("second Get() = (item=%v, next=%d), want (id=2, next=2)", second, next)
	}

	p.Put(first)
	p.Put(second)
}

func TestPoolReusesPutObject(t *testing.T) {
	prevGCPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGCPercent)

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	next := 0
	p := New(func() *poolTestItem {
		next++
		return &poolTestItem{id: next}
	})

	first := p.Get()
	if next != 1 || first == nil || first.id != 1 {
		t.Fatalf("first Get() = (item=%v, next=%d), want (id=1, next=1)", first, next)
	}

	p.Put(first)

	second := p.Get()
	if second != first {
		t.Fatal("Pool.Get() did not reuse the object returned by Put()")
	}
	if next != 1 {
		t.Fatalf("constructor called %d times, want 1", next)
	}
}

func TestPoolWithReleaser(t *testing.T) {
	next := 0
	var released []*poolTestItem

	p := NewWithReleaser(
		func() *poolTestItem {
			next++
			return &poolTestItem{id: next, data: make([]byte, 0, 4)}
		},
		func(item *poolTestItem) {
			released = append(released, item)
			item.data = item.data[:0]
		},
	)

	item := p.Get()
	item.data = append(item.data, 1, 2, 3)
	if len(released) != 0 {
		t.Fatalf("releaser called on Get(): %d calls, want 0", len(released))
	}

	p.Put(item)
	if len(released) != 1 || released[0] != item {
		t.Fatalf("Put() releases = %v, want [%p]", released, item)
	}
	if len(item.data) != 0 {
		t.Fatalf("releaser did not reset data: len=%d, want 0", len(item.data))
	}

	got := p.Get()
	if got == nil || len(got.data) != 0 {
		t.Fatalf("Get() after Put() = %v, want clean non-nil item", got)
	}

	p.Put(got)
	if len(released) != 2 || released[1] != got {
		t.Fatalf("second Put() releases = %v, want [%p %p]", released, item, got)
	}
}

func TestNewFixedPoolSizeGuard(t *testing.T) {
	cases := []struct {
		name string
		size int
	}{
		{"zero", 0},
		{"negative", -1},
	}

	for _, tc := range cases {
		tc := tc
		t.Run("NewFixedPool_"+tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("NewFixedPool(size=%d) did not panic", tc.size)
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, "size must be positive") {
					t.Fatalf("panic = %v, want message containing %q", r, "size must be positive")
				}
			}()

			_ = NewFixedPool(func() int { return 1 }, tc.size)
		})

		t.Run("NewFixedPoolWithReleaser_"+tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("NewFixedPoolWithReleaser(size=%d) did not panic", tc.size)
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, "size must be positive") {
					t.Fatalf("panic = %v, want message containing %q", r, "size must be positive")
				}
			}()

			_ = NewFixedPoolWithReleaser(func() int { return 1 }, func(int) {}, tc.size)
		})
	}
}

func TestFixedPoolAllocationReuseAndStats(t *testing.T) {
	next := 0
	p := NewFixedPool(func() *poolTestItem {
		next++
		return &poolTestItem{id: next}
	}, 2)
	t.Cleanup(func() { _ = p.Close() })

	if got := p.Cap(); got != 2 {
		t.Fatalf("Cap() = %d, want 2", got)
	}
	if got := p.Len(); got != 0 {
		t.Fatalf("Len() = %d, want 0", got)
	}
	if got := p.Used(); got != 0 {
		t.Fatalf("Used() = %d, want 0", got)
	}

	item1, err := p.GetWithContext(context.Background())
	if err != nil {
		t.Fatalf("GetWithContext() error = %v", err)
	}
	if item1 == nil || item1.id != 1 || p.Used() != 1 || next != 1 {
		t.Fatalf("first GetWithContext() = (item=%v, used=%d, next=%d), want (id=1, 1, 1)", item1, p.Used(), next)
	}

	p.Put(item1)
	if p.Len() != 1 {
		t.Fatalf("Len() after Put() = %d, want 1", p.Len())
	}

	reused, err := p.GetWithContext(context.Background())
	if err != nil {
		t.Fatalf("GetWithContext() reuse error = %v", err)
	}
	if reused != item1 || p.Used() != 1 || next != 1 {
		t.Fatalf("reused GetWithContext() = (item=%v, used=%d, next=%d), want (%v, 1, 1)", reused, p.Used(), next, item1)
	}

	p.Put(reused)
	reusedByTry, ok := p.TryGet()
	if !ok || reusedByTry != item1 || p.Used() != 1 || next != 1 {
		t.Fatalf("TryGet() reuse = (item=%v, ok=%v, used=%d, next=%d), want (%v, true, 1, 1)", reusedByTry, ok, p.Used(), next, item1)
	}

	p.Put(reusedByTry)

	held, ok := p.TryGet()
	if !ok || held != item1 {
		t.Fatalf("TryGet() held = (%v, %v), want (%v, true)", held, ok, item1)
	}

	item2, ok := p.TryGet()
	if !ok || item2 == nil || item2.id != 2 || p.Used() != 2 || next != 2 {
		t.Fatalf("TryGet() second allocation = (item=%v, ok=%v, used=%d, next=%d), want (id=2, true, 2, 2)", item2, ok, p.Used(), next)
	}

	if extra, ok := p.TryGet(); ok || extra != nil {
		t.Fatalf("TryGet() at capacity with empty pool = (%v, %v), want (nil, false)", extra, ok)
	}

	p.Put(held)
	got, ok := p.TryGet()
	if !ok || got != item1 || p.Used() != 2 {
		t.Fatalf("TryGet() at capacity after Put() = (item=%v, ok=%v, used=%d), want (%v, true, 2)", got, ok, p.Used(), item1)
	}

	p.Put(item2)
	p.Put(got)
	if p.Len() != 2 {
		t.Fatalf("Len() with both items pooled = %d, want 2", p.Len())
	}

	fromCtx, err := p.GetWithContext(context.Background())
	if err != nil {
		t.Fatalf("GetWithContext() from full pool error = %v", err)
	}
	if fromCtx == nil || p.Used() != 2 || next != 2 {
		t.Fatalf("GetWithContext() from full pool = (item=%v, used=%d, next=%d), want non-nil, 2, 2", fromCtx, p.Used(), next)
	}

	p.Put(fromCtx)
	if p.Len() != 2 {
		t.Fatalf("Len() after returning final item = %d, want 2", p.Len())
	}
}

func TestFixedPoolGetConvenience(t *testing.T) {
	next := 0
	p := NewFixedPool(func() *poolTestItem {
		next++
		return &poolTestItem{id: next}
	}, 1)
	t.Cleanup(func() { _ = p.Close() })

	first := p.Get()
	if first == nil || first.id != 1 || next != 1 {
		t.Fatalf("Get() = (item=%v, next=%d), want (id=1, 1)", first, next)
	}

	p.Put(first)

	second := p.Get()
	if second != first {
		t.Fatal("second Get() did not reuse the put object")
	}
}

func TestFixedPoolPutDropsAtCapacityAndCloseReleases(t *testing.T) {
	var released []*poolTestItem
	next := 0

	p := NewFixedPoolWithReleaser(
		func() *poolTestItem {
			next++
			return &poolTestItem{id: next}
		},
		func(item *poolTestItem) {
			released = append(released, item)
		},
		1,
	)

	item, ok := p.TryGet()
	if !ok || item == nil || item.id != 1 {
		t.Fatalf("TryGet() = (%v, %v), want (id=1, true)", item, ok)
	}

	p.Put(item)
	if p.Len() != 1 {
		t.Fatalf("Len() after Put() = %d, want 1", p.Len())
	}
	if len(released) != 0 {
		t.Fatalf("releaser called during Put(): %d calls, want 0", len(released))
	}

	extra := &poolTestItem{id: 99}
	p.Put(extra) // dropped because the pool is at capacity
	if p.Len() != 1 {
		t.Fatalf("Len() after dropped Put() = %d, want 1", p.Len())
	}

	got, ok := p.TryGet()
	if !ok || got != item {
		t.Fatalf("TryGet() after drop = (%v, %v), want (%v, true)", got, ok, item)
	}

	p.Put(got)
	if len(released) != 0 {
		t.Fatalf("releaser called before Close(): %d calls, want 0", len(released))
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if len(released) != 1 || released[0] != item {
		t.Fatalf("Close() releases = %v, want [%p]", released, item)
	}
	if p.Len() != 0 || p.Cap() != 0 {
		t.Fatalf("after Close(): Len=%d, Cap=%d, want 0, 0", p.Len(), p.Cap())
	}
}

func TestFixedPoolCloseIsIdempotentAndReleasesPooledItems(t *testing.T) {
	var released []*poolTestItem
	next := 0

	p := NewFixedPoolWithReleaser(
		func() *poolTestItem {
			next++
			return &poolTestItem{id: next}
		},
		func(item *poolTestItem) {
			released = append(released, item)
		},
		2,
	)

	item1, ok := p.TryGet()
	if !ok {
		t.Fatal("first TryGet() = false, want true")
	}
	item2, ok := p.TryGet()
	if !ok {
		t.Fatal("second TryGet() = false, want true")
	}

	p.Put(item1)
	p.Put(item2)
	if p.Used() != 2 || p.Len() != 2 {
		t.Fatalf("before Close(): Used=%d, Len=%d, want 2, 2", p.Used(), p.Len())
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if len(released) != 2 {
		t.Fatalf("Close() releaser calls = %d, want 2", len(released))
	}

	seen := map[*poolTestItem]bool{}
	for _, item := range released {
		seen[item] = true
	}
	if !seen[item1] || !seen[item2] || len(seen) != 2 {
		t.Fatalf("Close() released %v, want both item1 and item2", released)
	}
	if p.Len() != 0 || p.Cap() != 0 || p.Used() != 2 {
		t.Fatalf("after Close(): Len=%d, Cap=%d, Used=%d, want 0, 0, 2", p.Len(), p.Cap(), p.Used())
	}

	if err := p.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if len(released) != 2 {
		t.Fatalf("second Close() releaser calls = %d, want 2", len(released))
	}

	p.Put(&poolTestItem{id: 100}) // no-op after close
	if p.Len() != 0 {
		t.Fatalf("Len() after Put() on closed pool = %d, want 0", p.Len())
	}

	if got, ok := p.TryGet(); ok || got != nil {
		t.Fatalf("TryGet() on closed pool = (%v, %v), want (nil, false)", got, ok)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if got, err := p.GetWithContext(ctx); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("GetWithContext(canceled) after Close() = (%v, %v), want (nil, context.Canceled)", got, err)
	}
}

func TestFixedPoolCloseWithNilReleaser(t *testing.T) {
	p := NewFixedPoolWithReleaser(func() int { return 42 }, nil, 1)

	value, ok := p.TryGet()
	if !ok || value != 42 {
		t.Fatalf("TryGet() = (%d, %v), want (42, true)", value, ok)
	}

	p.Put(value)

	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestFixedPoolGetWithContextCancellation(t *testing.T) {
	t.Run("fresh pool canceled context does not allocate", func(t *testing.T) {
		next := 0
		p := NewFixedPool(func() *poolTestItem {
			next++
			return &poolTestItem{id: next}
		}, 1)
		t.Cleanup(func() { _ = p.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		got, err := p.GetWithContext(ctx)
		if got != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("GetWithContext() = (%v, %v), want (nil, context.Canceled)", got, err)
		}
		if next != 0 || p.Used() != 0 || p.Len() != 0 {
			t.Fatalf("after canceled GetWithContext(): next=%d, Used=%d, Len=%d, want 0, 0, 0", next, p.Used(), p.Len())
		}
	})

	t.Run("exhausted pool canceled context", func(t *testing.T) {
		next := 0
		p := NewFixedPool(func() *poolTestItem {
			next++
			return &poolTestItem{id: next}
		}, 1)
		t.Cleanup(func() { _ = p.Close() })

		held, ok := p.TryGet()
		if !ok || held == nil {
			t.Fatalf("TryGet() = (%v, %v), want non-nil, true", held, ok)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		got, err := p.GetWithContext(ctx)
		if got != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("GetWithContext() = (%v, %v), want (nil, context.Canceled)", got, err)
		}
		if p.Used() != 1 || next != 1 {
			t.Fatalf("after canceled GetWithContext(): Used=%d, next=%d, want 1, 1", p.Used(), next)
		}
	})

	t.Run("waiting get is canceled", func(t *testing.T) {
		next := 0
		p := NewFixedPool(func() *poolTestItem {
			next++
			return &poolTestItem{id: next}
		}, 1)
		t.Cleanup(func() { _ = p.Close() })

		held, ok := p.TryGet()
		if !ok || held == nil {
			t.Fatalf("TryGet() = (%v, %v), want non-nil, true", held, ok)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := p.GetWithContext(ctx)
			errCh <- err
		}()

		cancel()

		err := <-errCh
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("GetWithContext() error = %v, want context.Canceled", err)
		}
		if p.Used() != 1 || next != 1 {
			t.Fatalf("after canceled wait: Used=%d, next=%d, want 1, 1", p.Used(), next)
		}

		p.Put(held)
	})
}

func TestFixedPoolClosedInternalChannelAtCapacity(t *testing.T) {
	p := NewFixedPool(func() int { return 42 }, 1)
	item, ok := p.TryGet()
	if !ok || item != 42 {
		t.Fatalf("TryGet() = (%d, %v), want (42, true)", item, ok)
	}
	if p.Used() != 1 || p.Cap() != 1 {
		t.Fatalf("Used()=%d, Cap()=%d, want 1, 1", p.Used(), p.Cap())
	}

	// Emulate the close/select race without introducing a concurrent test race.
	// The test owns this channel directly, so it must not call p.Close().
	close(p.pool)

	got, err := p.GetWithContext(context.Background())
	if got != 0 || !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("GetWithContext() = (%d, %v), want (0, %v)", got, err, ErrPoolClosed)
	}
	got, ok = p.TryGet()
	if got != 0 || ok {
		t.Fatalf("TryGet() = (%d, %v), want (0, false)", got, ok)
	}
}
