package local

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/shaneburrell/quiksync/internal/chunk"
	"github.com/shaneburrell/quiksync/internal/compress"
)

func TestChmodAndCommitStripSetuid(t *testing.T) {
	root := t.TempDir()
	tr, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(root, "m.bin"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	mode := os.FileMode(0o4755)
	if err := tr.Chmod(ctx, "m.bin", mode); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(root, "m.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && st.Mode().Perm() != 0o755 {
		t.Fatalf("chmod perm=%#o want 0755", st.Mode().Perm())
	}
	if st.Mode()&os.ModeSetuid != 0 {
		t.Fatal("setuid bit must be cleared")
	}

	ws, err := tr.BeginWrite(ctx, "out.bin", 3)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("abc")
	if err := ws.WriteChunk(ctx, 0, compress.CodecNone, len(data), data); err != nil {
		t.Fatal(err)
	}
	if err := ws.Commit(ctx, chunk.Sum(data), 0o2755, time.Time{}); err != nil {
		t.Fatal(err)
	}
	st, err = os.Stat(filepath.Join(root, "out.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && st.Mode().Perm() != 0o755 {
		t.Fatalf("commit perm=%#o want 0755", st.Mode().Perm())
	}
	if st.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
		t.Fatalf("special bits set: %#o", st.Mode())
	}
}
