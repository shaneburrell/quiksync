package daemon

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/shaneburrell/quiksync/internal/protocol"
)

func TestHelperRejectsOversizedHelloBeforeAuth(t *testing.T) {
	root := t.TempDir()
	clientR, serverW := io.Pipe()
	serverR, clientW := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- RunRemoteHelperOpts(context.Background(), serverR, serverW, HelperOptions{
			DefaultRoot: root,
			AuthToken:   "secret",
		})
	}()

	var hdr [5]byte
	hdr[0] = byte(protocol.MsgHello)
	binary.BigEndian.PutUint32(hdr[1:], protocol.MaxAuthHelloBytes+1)
	if _, err := clientW.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	// Helper rejects after the header without reading the declared payload; write body async to avoid pipe deadlock.
	go func() {
		_, _ = io.CopyN(clientW, bytes.NewReader(make([]byte, protocol.MaxAuthHelloBytes+1)), int64(protocol.MaxAuthHelloBytes+1))
		_ = clientW.Close()
	}()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected hello size error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("helper timeout")
	}
	_ = clientR.Close()
}
