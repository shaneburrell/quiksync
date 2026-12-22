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

func TestEnsureTreeRootAndEscape(t *testing.T) {
	root := t.TempDir()
	if _, err := EnsureTree(root, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureTree(root, "."); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureTree(root, "../escape"); err == nil {
		t.Fatal("expected escape rejection")
	}
	missingRoot := filepath.Join(t.TempDir(), "new-root")
	if _, err := EnsureTree(missingRoot, filepath.Join("a", "b")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(missingRoot, "a", "b")); err != nil {
		t.Fatal(err)
	}
}

func TestConfinedWritesRejectEscape(t *testing.T) {
	root := t.TempDir()
	if err := WriteFile(root, "../escape.txt", []byte("x"), 0o644); err == nil {
		t.Fatal("expected WriteFile escape rejection")
	}
	if err := WriteFileAppend(root, "../escape.txt", []byte("x"), 0o644); err == nil {
		t.Fatal("expected WriteFileAppend escape rejection")
	}
	if _, err := CreateConfined(root, "../escape.txt", 0o644); err == nil {
		t.Fatal("expected CreateConfined escape rejection")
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

func TestVerifyUnderRoot(t *testing.T) {
	root := t.TempDir()
	inside := filepath.Join(root, "nested", "file.txt")
	if err := os.MkdirAll(filepath.Dir(inside), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := VerifyUnderRoot(root, inside); err != nil {
		t.Fatalf("path under root: %v", err)
	}
	outside := t.TempDir()
	if err := VerifyUnderRoot(root, outside); err == nil {
		t.Fatal("expected outside path rejection")
	}
}

func TestCanonicalPathResolvesMissingLeaf(t *testing.T) {
	root := t.TempDir()
	missing := filepath.Join(root, "nested", "missing.txt")
	if err := os.MkdirAll(filepath.Dir(missing), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := canonicalPath(missing)
	if err != nil {
		t.Fatal(err)
	}
	wantRoot, err := canonicalPath(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := mustUnder(wantRoot, got); err != nil {
		t.Fatalf("canonical missing path %q not under %q: %v", got, wantRoot, err)
	}

	nestedMissing := filepath.Join(root, "no-such-dir", "also-missing", "file.txt")
	got, err = canonicalPath(nestedMissing)
	if err != nil {
		t.Fatal(err)
	}
	if err := mustUnder(wantRoot, got); err != nil {
		t.Fatalf("canonical nested missing path %q not under %q: %v", got, wantRoot, err)
	}

	existing := filepath.Join(root, "nested", "present.txt")
	if err := os.WriteFile(existing, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := canonicalPath(existing); err != nil {
		t.Fatal(err)
	}
	if err := VerifyUnderRoot(root, existing); err != nil {
		t.Fatalf("existing path under root: %v", err)
	}
}

func TestCanonicalPathDanglingSymlink(t *testing.T) {
	root := t.TempDir()
	link := filepath.Join(root, "dangling")
	if err := os.Symlink(filepath.Join(root, "missing-target"), link); err != nil {
		t.Skipf("symlink: %v", err)
	}
	got, err := canonicalPath(link)
	if err != nil {
		t.Fatal(err)
	}
	wantRoot, err := canonicalPath(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := mustUnder(wantRoot, got); err != nil {
		t.Fatalf("dangling symlink %q not under %q: %v", got, wantRoot, err)
	}
}

func TestWriteFileAppendCreatesAndAppends(t *testing.T) {
	root := t.TempDir()
	rel := filepath.Join(".quiksync", "journal", "events.log")
	if err := WriteFileAppend(root, rel, []byte("line1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteFileAppend(root, rel, []byte("line2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "line1\nline2\n" {
		t.Fatalf("got %q", got)
	}
}

func TestCreateConfinedTruncates(t *testing.T) {
	root := t.TempDir()
	rel := filepath.Join("staging", "part.bin")
	f, err := CreateConfined(root, rel, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f2, err := CreateConfined(root, rel, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f2.Write([]byte("x")); err != nil {
		_ = f2.Close()
		t.Fatal(err)
	}
	if err := f2.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "x" {
		t.Fatalf("truncate failed: %q", got)
	}
}

func TestAppendConfinedOpensExisting(t *testing.T) {
	root := t.TempDir()
	rel := "append.txt"
	if err := WriteFile(root, rel, []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := appendConfined(root, rel, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("b")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "ab" {
		t.Fatalf("got %q", got)
	}
}

func TestAppendConfinedCreatesMissing(t *testing.T) {
	root := t.TempDir()
	rel := filepath.Join("new", "file.log")
	f, err := appendConfined(root, rel, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("first")); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "first" {
		t.Fatalf("got %q", got)
	}
}

func TestRenameWithinRoot(t *testing.T) {
	root := t.TempDir()
	srcRel := filepath.Join("staging", "tmp.partial")
	dstRel := filepath.Join("done", "file.bin")
	if _, err := EnsureTree(root, filepath.Dir(srcRel)); err != nil {
		t.Fatal(err)
	}
	srcAbs := filepath.Join(root, srcRel)
	if err := os.WriteFile(srcAbs, []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := RenameWithinRoot(root, srcAbs, dstRel); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(srcAbs); !os.IsNotExist(err) {
		t.Fatalf("source still exists: %v", err)
	}
	dstAbs := filepath.Join(root, dstRel)
	got, err := os.ReadFile(dstAbs)
	if err != nil || string(got) != "payload" {
		t.Fatalf("dst=%q err=%v", got, err)
	}
}

func TestRenameWithinRootRejectsEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	escaped := filepath.Join(outside, "x")
	if err := os.WriteFile(escaped, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := RenameWithinRoot(root, escaped, "ok"); err == nil {
		t.Fatal("expected VerifyUnderRoot rejection for source outside root")
	}
	inside := filepath.Join(root, "inside")
	if err := os.WriteFile(inside, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := RenameWithinRoot(root, inside, "../escape"); err == nil {
		t.Fatal("expected dst escape rejection")
	}
}
