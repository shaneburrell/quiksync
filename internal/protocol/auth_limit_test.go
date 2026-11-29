package protocol

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

type fixedReader struct {
	hdr  [5]byte
	rest []byte
	off  int
}

func (r *fixedReader) Read(p []byte) (int, error) {
	if r.off < len(r.hdr) {
		n := copy(p, r.hdr[r.off:])
		r.off += n
		return n, nil
	}
	restOff := r.off - len(r.hdr)
	if restOff >= len(r.rest) {
		return 0, io.EOF
	}
	n := copy(p, r.rest[restOff:])
	r.off += n
	return n, nil
}

func TestReadMsgLimitRejectsOversizedAuthFrame(t *testing.T) {
	var hdr [5]byte
	hdr[0] = byte(MsgHello)
	binary.BigEndian.PutUint32(hdr[1:], MaxAuthHelloBytes+1)
	r := &fixedReader{hdr: hdr, rest: make([]byte, MaxAuthHelloBytes+1)}
	if _, _, err := ReadMsgLimit(r, MaxAuthHelloBytes); err == nil {
		t.Fatal("expected oversize auth rejection")
	}
}

func TestReadMsgAllowsLargeAfterHelloCap(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), int(MaxAuthHelloBytes+100))
	var buf bytes.Buffer
	if err := WriteMsg(&buf, MsgOK, payload); err != nil {
		t.Fatal(err)
	}
	if _, got, err := ReadMsg(&buf); err != nil {
		t.Fatal(err)
	} else if len(got) != len(payload) {
		t.Fatalf("len=%d want %d", len(got), len(payload))
	}
}
