package gcache

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

type rangeMockSource struct {
	data     []byte
	compress string
	readAtN  int
	readAllN int
}

type trackingRangeReader struct {
	src *rangeMockSource
	off int64
}

func (r *trackingRangeReader) Read(p []byte) (int, error) {
	r.src.readAllN++
	if r.off >= int64(len(r.src.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.src.data[r.off:])
	r.off += int64(n)
	return n, nil
}

func (r *trackingRangeReader) ReadAt(p []byte, off int64) (int, error) {
	r.src.readAtN++
	if off >= int64(len(r.src.data)) {
		return 0, io.EOF
	}
	n := copy(p, r.src.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *trackingRangeReader) Close() error { return nil }

func (s *rangeMockSource) LoadCached(string) (io.ReadCloser, error) {
	return &trackingRangeReader{src: s}, nil
}
func (s *rangeMockSource) FillFromStorage(context.Context, string) (io.ReadCloser, error) {
	return s.LoadCached("")
}
func (s *rangeMockSource) CompressAlgo() string                   { return s.compress }
func (s *rangeMockSource) CompressBound(n int) int                { return n }
func (s *rangeMockSource) CompressPayload([]byte, []byte) (int, error) { return 0, nil }
func (s *rangeMockSource) StorePushed(context.Context, string, []byte) error { return nil }
func (s *rangeMockSource) DropCached(string) error                { return nil }

func TestRangeFetchUsesReaderAtAndReusesConn(t *testing.T) {
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte(i * 31)
	}
	src := &rangeMockSource{data: payload, compress: "none"}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go ServeConn(ctx, c, src, 5*time.Second)
		}
	}()

	rc := NewRingClient(5*time.Second, 3, "self")
	members := []Member{
		{UUID: "peer", Addr: ln.Addr().String(), Weight: 1, TS: time.Now().Unix()},
	}

	// Read 4 KiB mid-block via ReadAt, twice (should pool conn and never call Read).
	for i, off := range []int64{4096, 61440} {
		want := payload[off : off+4096]
		r, err := rc.FetchRange(ctx, "g", "k1", off, 4096, members)
		if err != nil {
			t.Fatalf("req %d: %v", i, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatalf("req %d read: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("req %d mismatch", i)
		}
	}
	if src.readAtN != 2 || src.readAllN != 0 {
		t.Fatalf("expected 2 ReadAt and 0 Read calls, got readAt=%d readAll=%d", src.readAtN, src.readAllN)
	}

	// EOF truncation check.
	r, err := rc.FetchRange(ctx, "g", "k1", int64(len(payload)-100), 4096, members)
	if err != nil {
		t.Fatalf("eof req: %v", err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || len(got) != 100 {
		t.Fatalf("eof req got len=%d err=%v, want 100 nil", len(got), err)
	}

	// Compressed volume must reject range reads without retrying.
	src.compress = "lz4"
	if _, err := rc.FetchRange(ctx, "g", "k1", 4096, 4096, members); err == nil {
		t.Fatal("expected error for compressed volume range read")
	}
}
