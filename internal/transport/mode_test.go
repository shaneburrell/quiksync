package transport

import (
	"os"
	"testing"
)

func TestFileModePermStripsSetuidSticky(t *testing.T) {
	in := os.FileMode(0o6777) | os.ModeSetuid | os.ModeSetgid | os.ModeSticky
	got := FileModePerm(in)
	if got != 0o777 {
		t.Fatalf("perm=%#o want %#o", got, os.FileMode(0o777))
	}
}
