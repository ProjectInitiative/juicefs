package gcache

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestRingClientConnectionPoolReuse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	src := newFakeSource("none")
	src.blocks["k1"] = []byte("hello-world-block")
	var accepts atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			go ServeConn(ctx, c, src, 5*time.Second)
		}
	}()

	rc := NewRingClient(5*time.Second, 3, "self")
	m := Member{UUID: "peer1", Addr: ln.Addr().String()}
	for i := 0; i < 5; i++ {
		r, err := rc.Fetch(ctx, "g", "k1", []Member{m})
		if err != nil {
			t.Fatalf("fetch %d: %v", i, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if string(got) != "hello-world-block" {
			t.Fatalf("got %q", got)
		}
	}
	if n := accepts.Load(); n != 1 {
		t.Fatalf("expected 1 accepted conn (pooled reuse), got %d", n)
	}
}
