package gcache

import (
	"testing"
	"time"
)

func TestEvictedPeerRejoinsAfterCooldown(t *testing.T) {
	c := NewRingClient(time.Second, 2, "self")
	c.evictCooldown = 40 * time.Millisecond
	peer := "10.0.0.2:13913"
	members := []Member{
		{UUID: "peer", Addr: peer, Weight: 1, TS: time.Now().Unix()},
	}

	c.MarkFailure(peer)
	if c.isEvicted(peer) {
		t.Fatal("peer evicted before reaching maxFailures")
	}
	c.MarkFailure(peer)
	if !c.isEvicted(peer) {
		t.Fatal("peer should be evicted after maxFailures")
	}
	if cand := c.candidate("k1", members, "self"); cand != nil {
		t.Fatalf("evicted peer should be skipped during cooldown, got %v", cand.Addr)
	}

	time.Sleep(50 * time.Millisecond)
	if c.isEvicted(peer) {
		t.Fatal("peer should be eligible for half-open probe after cooldown")
	}
	if cand := c.candidate("k1", members, "self"); cand == nil || cand.Addr != peer {
		t.Fatalf("expected peer candidate after cooldown, got %v", cand)
	}

	// Failed half-open probe extends cooldown instead of hammering peer.
	c.MarkFailure(peer)
	if !c.isEvicted(peer) {
		t.Fatal("failed probe should put peer back into cooldown")
	}

	// Wait for cooldown and succeed: peer fully rejoins.
	time.Sleep(50 * time.Millisecond)
	c.MarkSuccess(peer)
	if c.isEvicted(peer) {
		t.Fatal("peer should not be evicted after MarkSuccess")
	}
	c.mu.Lock()
	_, stillEvicted := c.evicted[peer]
	c.mu.Unlock()
	if stillEvicted {
		t.Fatal("MarkSuccess should clear evicted map entry")
	}
}
