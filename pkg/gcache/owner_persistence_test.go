/*
 * JuiceFS, Copyright 2026 ProjectInitiative, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package gcache

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// fakeObj is a minimal object storage backing a ringStorage under test: Get
// serves data as a full object and counts calls. Other methods are never
// reached by the Get-interception paths these tests exercise (the embedded
// nil interface would panic if they were, which is the desired signal).
type fakeObj struct {
	object.ObjectStorage
	data    []byte
	getCnt  int
	failGet bool
}

func (f *fakeObj) Get(_ context.Context, _ string, off, limit int64, _ ...object.AttrGetter) (io.ReadCloser, error) {
	f.getCnt++
	if f.failGet {
		return nil, io.ErrUnexpectedEOF
	}
	b := f.data
	if limit >= 0 {
		end := off + limit
		if end > int64(len(b)) {
			end = int64(len(b))
		}
		b = b[off:end]
	} else if off > 0 {
		b = b[off:]
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// threeMemberRing starts three loopback peer servers (fake sources) and
// returns the member list, the owner's source, and a members() closure.
func threeMemberRing(t *testing.T, ownerHasBlock bool, block []byte, key string) (members []Member, owner *fakeSource, membersFn func(string) []Member, stop func()) {
	t.Helper()
	ownerSrc := newFakeSource("none")
	if ownerHasBlock {
		ownerSrc.blocks[key] = block // object storage has it; the fill persists it
	}
	addrA, stopA := listenerWithSrc(t, ownerSrc, 5*time.Second)
	addrB, stopB := listenerWithSrc(t, newFakeSource("none"), 5*time.Second)
	addrC, stopC := listenerWithSrc(t, newFakeSource("none"), 5*time.Second)
	members = []Member{
		{UUID: "A", Addr: addrA},
		{UUID: "B", Addr: addrB},
		{UUID: "C", Addr: addrC},
	}
	membersFn = func(string) []Member { return members }
	stop = func() { stopA(); stopB(); stopC() }
	return members, ownerSrc, membersFn, stop
}

// waitFor polls cond until true or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestMissFetchPersistsAtOwner: the fake ring proves the sharded-ownership
// loop end to end — member B misses locally and no peer holds the block;
// the fetch is routed to the hash owner (A), which fills its designated
// persistent copy from object storage ONCE; a second member (C) then
// retrieves the block from that owner copy without B or C touching object
// storage, and every non-owner reader carries the NoLocalCache marker so
// reader-local persistence cannot reappear.
func TestMissFetchPersistsAtOwner(t *testing.T) {
	block := []byte("0123456789ABCDEF") // 16 bytes; key embeds the size
	key := "1_7_16"
	members, ownerSrc, membersFn, stop := threeMemberRing(t, true, block, key)
	defer stop()
	// The block exists in object storage but is NOT yet in the owner's
	// persistent cache: the owner miss must trigger exactly one fill.
	ownerSrc.uncached[key] = true

	if owner := Owners(key, members, 1)[0].UUID; owner != "A" {
		t.Fatalf("test assumes A owns %s, owner is %s", key, owner)
	}

	// Member B (non-owner) reads: peer fetch → owner miss → owner fill+persist.
	rcB := NewRingClient(time.Second, 31, "B")
	innerB := &fakeObj{data: block}
	storageB := NewRingStorage(innerB, rcB, membersFn, "B")
	rB, err := storageB.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatalf("B get: %v", err)
	}
	if _, ok := rB.(interface{ NoLocalCache() }); !ok {
		_ = rB.Close()
		t.Fatal("peer-fetched reader must be NoLocalCache-marked (strict one-copy)")
	}
	if got, rerr := io.ReadAll(rB); rerr != nil || !bytes.Equal(got, block) {
		_ = rB.Close()
		t.Fatalf("B read: %v %q", rerr, got)
	}
	_ = rB.Close()
	if got := ownerSrc.fillCnt[key]; got != 1 {
		t.Fatalf("owner fill count = %d, want 1 (fill-once)", got)
	}
	if innerB.getCnt != 0 {
		t.Fatalf("B touched object storage %d times, want 0", innerB.getCnt)
	}

	// Member C (non-owner) reads the same key: served from A's persisted copy.
	rcC := NewRingClient(time.Second, 31, "C")
	innerC := &fakeObj{failGet: true}
	storageC := NewRingStorage(innerC, rcC, membersFn, "C")
	rC, err := storageC.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatalf("C get: %v", err)
	}
	if _, ok := rC.(interface{ NoLocalCache() }); !ok {
		_ = rC.Close()
		t.Fatal("peer-fetched reader must be NoLocalCache-marked (strict one-copy)")
	}
	if got, rerr := io.ReadAll(rC); rerr != nil || !bytes.Equal(got, block) {
		_ = rC.Close()
		t.Fatalf("C read: %v %q", rerr, got)
	}
	_ = rC.Close()
	if got := ownerSrc.fillCnt[key]; got != 1 {
		t.Fatalf("owner refilled for C (fill count = %d), want 1: C must be served from the owner's persisted copy", got)
	}
	if innerC.getCnt != 0 {
		t.Fatalf("C touched object storage %d times, want 0", innerC.getCnt)
	}
}

// TestNonOwnerFallbackPushesToOwner: when the peer fetch fails but the
// fallback read succeeds from object storage, the non-owner serves the bytes
// (NoLocalCache-marked) and hands them to the hash owner, whose StorePushed
// persists the group's designated copy — a later member read then hits the
// owner cache.
func TestNonOwnerFallbackPushesToOwner(t *testing.T) {
	block := []byte("persist-me-on-the-owner")
	// Pick a key whose rendezvous owner is A (B and C are pure readers here).
	var key string
	members0, _, _, _ := threeMemberRing(t, false, block, "k")
	for i := 0; ; i++ {
		k := fmt.Sprintf("2_%d_%d", i, len(block)) // plain-mode key embeds size
		if Owners(k, members0, 1)[0].UUID == "A" {
			key = k
			break
		}
	}
	// The owner's object storage does NOT have the block yet: the only path
	// that persists it must be the fallback push from B.
	_, ownerSrc, membersFn, stop := threeMemberRing(t, false, block, key)
	defer stop()

	rcB := NewRingClient(time.Second, 31, "B")
	innerB := &fakeObj{data: block}
	storageB := NewRingStorage(innerB, rcB, membersFn, "B")
	r, err := storageB.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatalf("fallback get: %v", err)
	}
	if _, ok := r.(interface{ NoLocalCache() }); !ok {
		_ = r.Close()
		t.Fatal("fallback reader must carry NoLocalCache (strict one-copy)")
	}
	if got, rerr := io.ReadAll(r); rerr != nil || !bytes.Equal(got, block) {
		_ = r.Close()
		t.Fatalf("fallback read: %v %q", rerr, got)
	}
	_ = r.Close()
	waitFor(t, "owner push of fallback block", func() bool {
		return ownerSrc.pushCnt[key] == 1
	})
	if got := ownerSrc.blocks[key]; !bytes.Equal(got, block) {
		t.Fatalf("owner persisted wrong bytes: %q", got)
	}
	// B's failed fetch attempts show up as fill attempts on the owner; the
	// pushed copy must be what serves C, so no fill may run again.
	fillBefore := ownerSrc.fillCnt[key]

	// Member C can now fetch the block from the owner's pushed (persisted) copy.
	rcC := NewRingClient(time.Second, 31, "C")
	innerC := &fakeObj{failGet: true}
	storageC := NewRingStorage(innerC, rcC, membersFn, "C")
	r2, err := storageC.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatalf("C get after fallback push: %v", err)
	}
	got2, rerr := io.ReadAll(r2)
	_ = r2.Close()
	if rerr != nil || !bytes.Equal(got2, block) {
		t.Fatalf("C read after fallback push: %v %q", rerr, got2)
	}
	if innerC.getCnt != 0 {
		t.Fatalf("C touched object storage %d times, want 0", innerC.getCnt)
	}
	if got := ownerSrc.fillCnt[key]; got != fillBefore {
		t.Fatalf("owner filled %d more times for C: the pushed copy must serve C", got-fillBefore)
	}
}

// TestFallbackReadStillServesWhenOwnerDown: degraded-read behavior — with the
// owner (and every peer) unreachable, the fallback Get still returns the
// object-storage bytes (never EIO) and the failed push stays fire-and-forget.
func TestFallbackReadStillServesWhenOwnerDown(t *testing.T) {
	block := []byte("serve-me-anyway") // 15 bytes
	key := "3_1_15"
	_, _, membersFn, stop := threeMemberRing(t, true, block, key)
	stop() // kill every peer listener: the whole ring is unreachable

	rcB := NewRingClient(200*time.Millisecond, 31, "B")
	innerB := &fakeObj{data: block}
	storageB := NewRingStorage(innerB, rcB, membersFn, "B")
	r, err := storageB.Get(context.Background(), key, 0, -1)
	if err != nil {
		t.Fatalf("degraded get must fall back to object storage, got error: %v", err)
	}
	got, rerr := io.ReadAll(r)
	_ = r.Close()
	if rerr != nil || !bytes.Equal(got, block) {
		t.Fatalf("degraded read: %v %q", rerr, got)
	}
	if innerB.getCnt != 1 {
		t.Fatalf("degraded read should come from object storage once, got %d", innerB.getCnt)
	}
}
