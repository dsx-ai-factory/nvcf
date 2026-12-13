package main

import (
	"os"
	"path/filepath"
	"testing"
)

// A relative link that leaves its compile cache keeps the meaning it had
// in the cachedir: the generation moves the caches behind a link of their
// own, so the seed writes it as the absolute path it named from its place.
// One that stays inside the caches is written as it is.
func TestS4RelativePluginLinkStillReadsAfterTheSeed(t *testing.T) {
	const tc = "cache/.triton/cache"
	dst := t.TempDir()
	writeTree(t, dst, map[string]string{"cache/.triton/runtime/plugin.py": "module"})
	c := newCapture(t, map[string]string{tc + "/x/k.so": "kernel"}, map[string]string{tc + "/x/plugin.py": "../../runtime/plugin.py"})
	seedCmd(c.args(dst))
	if current(t, dst) == "" {
		t.Fatal("a capture with a relative plugin link was not made current")
	}
	link := filepath.Join(dst, tc, "x", "plugin.py")
	if got := readOr(link); got != "module" {
		t.Errorf("the plugin link reads %q, want %q", got, "module")
	}
	if got, err := os.Readlink(link); err != nil || got != filepath.Join(dst, "cache/.triton/runtime/plugin.py") {
		t.Errorf("the plugin link names %q (%v), want the absolute path it named", got, err)
	}
	c2 := newCapture(t, map[string]string{tc + "/x/k.so": "kernel", tc + "/y/plugin.py": "inside"}, map[string]string{tc + "/x/plugin.py": "../y/plugin.py"})
	seedCmd(c2.args(dst))
	if got := readOr(link); got != "inside" {
		t.Errorf("a link inside the caches reads %q", got)
	}
	if got, _ := os.Readlink(link); got != "../y/plugin.py" {
		t.Errorf("a link inside the caches was rewritten to %q", got)
	}
}
