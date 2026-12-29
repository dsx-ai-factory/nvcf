package ptr

import (
	"fmt"
	"testing"
)

type ptrTestError struct {
	message string
}

func (e ptrTestError) Error() string { return e.message }

type ptrOtherTestError struct{}

func (ptrOtherTestError) Error() string { return "other error" }

func TestTo(t *testing.T) {
	v := 42
	got := To(v)
	if got == nil || *got != 42 {
		t.Fatalf("To(%d) = %v, want pointer to 42", v, got)
	}

	*got = 7
	if v != 42 {
		t.Fatalf("original value changed to %d, want 42", v)
	}
}

func TestToNonZero(t *testing.T) {
	if got := ToNonZero(0); got != nil {
		t.Fatalf("ToNonZero(0) = %v, want nil", got)
	}
	if got := ToNonZero(1); got == nil || *got != 1 {
		t.Fatalf("ToNonZero(1) = %v, want pointer to 1", got)
	}
	if got := ToNonZero(""); got != nil {
		t.Fatalf("ToNonZero(\"\") = %v, want nil", got)
	}
	if got := ToNonZero("x"); got == nil || *got != "x" {
		t.Fatalf("ToNonZero(\"x\") = %v, want pointer to x", got)
	}
	if got := ToNonZero(false); got != nil {
		t.Fatalf("ToNonZero(false) = %v, want nil", got)
	}
	if got := ToNonZero(true); got == nil || !*got {
		t.Fatalf("ToNonZero(true) = %v, want pointer to true", got)
	}
}

func TestDeref(t *testing.T) {
	var nilInt *int
	if got := Deref(nilInt); got != 0 {
		t.Fatalf("Deref(nil) = %d, want 0", got)
	}

	v := 3
	if got := Deref(&v); got != 3 {
		t.Fatalf("Deref(&3) = %d, want 3", got)
	}

	var nilString *string
	if got := Deref(nilString); got != "" {
		t.Fatalf("Deref(nil string) = %q, want empty string", got)
	}
}

func TestDerefOr(t *testing.T) {
	var nilInt *int
	if got := DerefOr(nilInt, 9); got != 9 {
		t.Fatalf("DerefOr(nil, 9) = %d, want 9", got)
	}

	v := 4
	if got := DerefOr(&v, 9); got != 4 {
		t.Fatalf("DerefOr(&4, 9) = %d, want 4", got)
	}
}

func TestDerefOrElse(t *testing.T) {
	calls := 0
	var nilInt *int

	got := DerefOrElse(nilInt, func() int {
		calls++
		return 11
	})
	if got != 11 || calls != 1 {
		t.Fatalf("DerefOrElse(nil) = (%d, calls=%d), want (11, calls=1)", got, calls)
	}

	v := 5
	got = DerefOrElse(&v, func() int {
		calls++
		return 99
	})
	if got != 5 || calls != 1 {
		t.Fatalf("DerefOrElse(&5) = (%d, calls=%d), want (5, calls=1)", got, calls)
	}
}

func TestIf(t *testing.T) {
	calls := 0
	var nilInt *int

	got := If(nilInt, func(*int) string {
		calls++
		return "called"
	})
	if got != "" || calls != 0 {
		t.Fatalf("If(nil) = (%q, calls=%d), want (\"\", calls=0)", got, calls)
	}

	v := 8
	got = If(&v, func(p *int) string {
		calls++
		if p == nil || *p != 8 {
			t.Fatalf("If callback received %v, want pointer to 8", p)
		}
		return "value"
	})
	if got != "value" || calls != 1 {
		t.Fatalf("If(&8) = (%q, calls=%d), want (\"value\", calls=1)", got, calls)
	}
}

func TestDerefIf(t *testing.T) {
	calls := 0
	var nilInt *int

	if DerefIf(nilInt, func(int) { calls++ }) {
		t.Fatal("DerefIf(nil) = true, want false")
	}
	if calls != 0 {
		t.Fatalf("DerefIf(nil) callback calls = %d, want 0", calls)
	}

	v := 6
	var seen int
	ok := DerefIf(&v, func(x int) {
		calls++
		seen = x
	})
	if !ok || calls != 1 || seen != 6 {
		t.Fatalf("DerefIf(&6) = (ok=%v, calls=%d, seen=%d), want (true, 1, 6)", ok, calls, seen)
	}
}

func TestEqNe(t *testing.T) {
	var nilInt *int
	v := 10

	if Eq(nilInt, 10) {
		t.Fatal("Eq(nil, 10) = true, want false")
	}
	if !Ne(nilInt, 10) {
		t.Fatal("Ne(nil, 10) = false, want true")
	}
	if !Eq(&v, 10) {
		t.Fatal("Eq(&10, 10) = false, want true")
	}
	if Ne(&v, 10) {
		t.Fatal("Ne(&10, 10) = true, want false")
	}
	if Eq(&v, 11) {
		t.Fatal("Eq(&10, 11) = true, want false")
	}
	if !Ne(&v, 11) {
		t.Fatal("Ne(&10, 11) = false, want true")
	}
}

func TestOrderedComparisons(t *testing.T) {
	var nilInt *int
	if Gt(nilInt, 5) || Gte(nilInt, 5) || Lt(nilInt, 5) || Lte(nilInt, 5) {
		t.Fatal("ordered comparisons returned true for nil pointer, want all false")
	}

	cases := []struct {
		name string
		v    int
		gt   bool
		gte  bool
		lt   bool
		lte  bool
	}{
		{"equal", 5, false, true, false, true},
		{"less", 4, false, false, true, true},
		{"greater", 6, true, true, false, false},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			v := tc.v
			if got := Gt(&v, 5); got != tc.gt {
				t.Fatalf("Gt(%d, 5) = %v, want %v", v, got, tc.gt)
			}
			if got := Gte(&v, 5); got != tc.gte {
				t.Fatalf("Gte(%d, 5) = %v, want %v", v, got, tc.gte)
			}
			if got := Lt(&v, 5); got != tc.lt {
				t.Fatalf("Lt(%d, 5) = %v, want %v", v, got, tc.lt)
			}
			if got := Lte(&v, 5); got != tc.lte {
				t.Fatalf("Lte(%d, 5) = %v, want %v", v, got, tc.lte)
			}
		})
	}
}

func TestNop(t *testing.T) {
	Nop()
}

func TestErrAs(t *testing.T) {
	wrapped := fmt.Errorf("outer: %w", ptrTestError{message: "boom"})
	got, ok := ErrAs[ptrTestError](wrapped)
	if !ok || got.message != "boom" {
		t.Fatalf("ErrAs[ptrTestError](wrapped) = (%v, %v), want (boom, true)", got, ok)
	}

	got, ok = ErrAs[ptrTestError](ptrOtherTestError{})
	if ok || got.message != "" {
		t.Fatalf("ErrAs[ptrTestError](other) = (%v, %v), want (zero, false)", got, ok)
	}

	got, ok = ErrAs[ptrTestError](nil)
	if ok || got.message != "" {
		t.Fatalf("ErrAs[ptrTestError](nil) = (%v, %v), want (zero, false)", got, ok)
	}

	ptrWrapped := fmt.Errorf("wrap pointer: %w", &ptrTestError{message: "ptr boom"})
	gotPtr, ok := ErrAs[*ptrTestError](ptrWrapped)
	if !ok || gotPtr == nil || gotPtr.message != "ptr boom" {
		t.Fatalf("ErrAs[*ptrTestError](wrapped) = (%v, %v), want (ptr boom, true)", gotPtr, ok)
	}

	direct, ok := ErrAs[ptrTestError](ptrTestError{message: "direct"})
	if !ok || direct.message != "direct" {
		t.Fatalf("ErrAs[ptrTestError](direct) = (%v, %v), want (direct, true)", direct, ok)
	}
}

func TestErrIs(t *testing.T) {
	wrapped := fmt.Errorf("outer: %w", ptrTestError{message: "boom"})
	if !ErrIs[ptrTestError](wrapped) {
		t.Fatal("ErrIs[ptrTestError](wrapped) = false, want true")
	}
	if ErrIs[ptrTestError](ptrOtherTestError{}) {
		t.Fatal("ErrIs[ptrTestError](other) = true, want false")
	}
	if ErrIs[ptrTestError](nil) {
		t.Fatal("ErrIs[ptrTestError](nil) = true, want false")
	}

	ptrWrapped := fmt.Errorf("wrap pointer: %w", &ptrTestError{message: "ptr boom"})
	if !ErrIs[*ptrTestError](ptrWrapped) {
		t.Fatal("ErrIs[*ptrTestError](wrapped) = false, want true")
	}
}
