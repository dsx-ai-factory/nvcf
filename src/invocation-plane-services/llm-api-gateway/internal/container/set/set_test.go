package set

import (
	"maps"
	"testing"
)

func TestSetOperations(t *testing.T) {
	s := New("alpha", "beta", "alpha")

	if got, want := s.Len(), 2; got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
	if !s.Contains("alpha") {
		t.Fatal("Contains(alpha) = false, want true")
	}
	if s.Contains("missing") {
		t.Fatal("Contains(missing) = true, want false")
	}

	if s.Insert("alpha") {
		t.Fatal("Insert(alpha) = true for duplicate, want false")
	}
	if !s.Insert("gamma") {
		t.Fatal("Insert(gamma) = false for new value, want true")
	}

	s.InsertN("beta", "delta", "delta")
	if got, want := s.Len(), 4; got != want {
		t.Fatalf("Len() after InsertN = %d, want %d", got, want)
	}

	s.Delete("beta")
	s.Delete("not-present")
	if s.Contains("beta") {
		t.Fatal("Contains(beta) = true after Delete, want false")
	}
	if got, want := s.Len(), 3; got != want {
		t.Fatalf("Len() after Delete = %d, want %d", got, want)
	}

	items := make(map[string]struct{}, s.Len())
	for item := range s.Iter() {
		items[item] = struct{}{}
	}
	wantItems := map[string]struct{}{
		"alpha": {},
		"gamma": {},
		"delta": {},
	}
	if !maps.Equal(items, wantItems) {
		t.Fatalf("Iter() items = %v, want %v", items, wantItems)
	}

	clone := s.Clone()
	if clone.Len() != s.Len() {
		t.Fatalf("clone.Len() = %d, want %d", clone.Len(), s.Len())
	}

	clone.Insert("epsilon")
	if s.Contains("epsilon") {
		t.Fatal("inserting into clone mutated original set")
	}

	s.Delete("delta")
	if !clone.Contains("delta") {
		t.Fatal("deleting from original set mutated clone")
	}

	s.Clear()
	if got := s.Len(); got != 0 {
		t.Fatalf("Len() after Clear = %d, want 0", got)
	}
	if clone.Len() == 0 {
		t.Fatal("clearing original set also cleared clone")
	}
}
