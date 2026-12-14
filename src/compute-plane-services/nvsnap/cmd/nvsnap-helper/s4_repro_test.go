package main

import (
	"os"
	"path/filepath"
	"testing"
)

// A relative link that leaves its compile cache keeps the meaning it had
// in the cachedir: the generation moves the caches behind a link of their
// own, so the seed writes the place the kernel resolved it to at capture,
// as an absolute path. One that stays inside its compile cache keeps its
// own text (cachedirlayout.KeepsText): it walks the seeded copy the same
// way, and a later switch of a link it goes through is seen.
func TestS4RelativePluginLinkStillReadsAfterTheSeed(t *testing.T) {
	const tc = "cache/.triton/cache"
	live := filepath.Join(t.TempDir(), "cachedir")
	writeTree(t, live, map[string]string{"cache/.triton/runtime/plugin.py": "module", tc + "/x/k.so": "kernel"})
	link := filepath.Join(live, tc, "x", "plugin.py")
	if err := os.Symlink("../../runtime/plugin.py", link); err != nil {
		t.Fatal(err)
	}
	_, _, reason := seedLiveAgain(t, live)
	if reason != "" || current(t, live) == "" {
		t.Fatalf("a capture with a relative plugin link was not made current: %s", reason)
	}
	if got := readOr(link); got != "module" {
		t.Errorf("the plugin link reads %q, want %q", got, "module")
	}
	if got, err := os.Readlink(link); err != nil || got != filepath.Join(live, "cache/.triton/runtime/plugin.py") {
		t.Errorf("the plugin link names %q (%v), want the absolute path it resolved to", got, err)
	}
	live = filepath.Join(t.TempDir(), "cachedir")
	writeTree(t, live, map[string]string{tc + "/x/k.so": "kernel", tc + "/y/plugin.py": "inside"})
	link = filepath.Join(live, tc, "x", "plugin.py")
	if err := os.Symlink("../y/plugin.py", link); err != nil {
		t.Fatal(err)
	}
	if _, _, reason := seedLiveAgain(t, live); reason != "" {
		t.Fatalf("not seeded: %s", reason)
	}
	if got := readOr(link); got != "inside" {
		t.Errorf("a link inside the caches reads %q", got)
	}
	if got, _ := os.Readlink(link); got != "../y/plugin.py" {
		t.Errorf("a link inside its compile cache names %q, want its own text", got)
	}
}
