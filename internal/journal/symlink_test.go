package journal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestJournalOpenRejectsQuiksyncSymlink(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, ".quiksync")); err != nil {
		t.Skipf("symlink: %v", err)
	}
	if _, err := Open(root, "job"); err == nil {
		t.Fatal("expected open failure when .quiksync is a symlink")
	}
}
