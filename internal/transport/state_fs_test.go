package transport

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnsureTreeRejectsQuiksyncSymlink(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	qs := filepath.Join(root, ".quiksync")
	if err := os.Symlink(outside, qs); err != nil {
		t.Skipf("symlink: %v", err)
	}
	_, err := EnsureTree(root, filepath.Join(".quiksync", "journal"))
	if err == nil {
		t.Fatal("expected journal dir creation to reject .quiksync symlink")
	}
	if !strings.Contains(err.Error(), "symlink") && !strings.Contains(err.Error(), "directory") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestWriteFileConfinedUnderRoot(t *testing.T) {
	root := t.TempDir()
	rel := filepath.Join(".quiksync", "index", "a.json")
	if _, err := EnsureTree(root, filepath.Dir(rel)); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(root, rel, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(root, rel)
	if _, err := os.Stat(want); err != nil {
		t.Fatal(err)
	}
}
