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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// clientKick lets the client request a membership refresh (wired by the
// decorator when a Manager is available).
type kickFunc func()

// RingClient fetches blocks from cache-group peers over the CONTRACT.md §6
// wire protocol. Concurrency-safe. Failure handling is enterprise-parity
// (CONTRACT.md §7): one retry per request, maxFailures consecutive failures
// evict a peer from this consumer's view until a success un-evicts it.
type RingClient struct {
	timeout     time.Duration
	maxFailures int
	selfUUID    string
	kick        kickFunc // optional: requests membership refresh
	tcp         Transport
	rdma        Transport // nil => TCP-only
	epState     map[string]endpointState

	mu            sync.Mutex
	failCnt       map[string]int // peer addr -> consecutive failures
	evicted       map[string]time.Time
	evictCooldown time.Duration // half-open probe interval for evicted peers
	pool          map[string][]pooledConn
}

type pooledConn struct {
	conn   net.Conn
	tr     Transport
	usedAt time.Time
}

const (
	maxIdleConnsPerPeer = 16
	maxIdleConnAge      = 30 * time.Second
	// DefaultEvictCooldown bounds how long a peer stays evicted before a
	// half-open probe retries it, preventing permanent eviction after a
	// peer crash/restart.
	DefaultEvictCooldown = 30 * time.Second
)

// NewRingClient creates a client with per-request timeout and eviction
// threshold (enterprise default: 65s, 31). selfUUID identifies this node
// in the ring; kick, when set, requests an immediate membership refresh
// (used when the member view is empty at fetch time).
func NewRingClient(timeout time.Duration, maxFailures int, selfUUID string) *RingClient {
	if timeout <= 0 {
		timeout = DefaultRemoteTimeout
	}
	if maxFailures <= 0 {
		maxFailures = DefaultMaxFailures
	}
	return &RingClient{
		timeout:     timeout,
		maxFailures: maxFailures,
		selfUUID:    selfUUID,
		tcp:         &TCPTransport{Timeout: timeout},
		rdma:        nil,
		epState:     make(map[string]endpointState),
		failCnt:       make(map[string]int),
		evicted:       make(map[string]time.Time),
		evictCooldown: DefaultEvictCooldown,
		pool:          make(map[string][]pooledConn),
	}
}

func (c *RingClient) poolKey(addr string, tr Transport) string {
	if tr != nil {
		return addr + "|" + tr.Name()
	}
	return addr
}

func (c *RingClient) takePooled(m Member) (net.Conn, Transport, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pool) == 0 {
		return nil, nil, false
	}
	st := c.epState[m.Addr]
	preferRDMA := c.rdma != nil && (m.RdmaAddr != "" || len(m.RdmaAddrs) > 0) && !(st.rdmaDown && time.Since(st.downAt) < rdmaRetryInterval)
	var keys []string
	if preferRDMA {
		keys = []string{c.poolKey(m.Addr, c.rdma)}
	} else {
		keys = []string{c.poolKey(m.Addr, c.tcp)}
	}
	now := time.Now()
	for _, k := range keys {
		list := c.pool[k]
		for len(list) > 0 {
			pc := list[len(list)-1]
			list = list[:len(list)-1]
			if now.Sub(pc.usedAt) > maxIdleConnAge {
				_ = pc.conn.Close()
				continue
			}
			c.pool[k] = list
			return pc.conn, pc.tr, true
		}
		delete(c.pool, k)
	}
	return nil, nil, false
}

func (c *RingClient) putPooled(addr string, tr Transport, conn net.Conn) {
	if conn == nil {
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return
	}
	k := c.poolKey(addr, tr)
	c.mu.Lock()
	list := c.pool[k]
	if len(list) >= maxIdleConnsPerPeer {
		c.mu.Unlock()
		_ = conn.Close()
		return
	}
	c.pool[k] = append(list, pooledConn{conn: conn, tr: tr, usedAt: time.Now()})
	c.mu.Unlock()
}

// isEvicted reports whether peer is currently evicted and still within its
// cooldown window. Once the cooldown elapses, the peer is eligible for a
// half-open probe so a recovered peer can rejoin via MarkSuccess instead of
// staying evicted forever.
func (c *RingClient) isEvicted(peer string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.evicted[peer]
	if !ok {
		return false
	}
	cd := c.evictCooldown
	if cd <= 0 {
		cd = DefaultEvictCooldown
	}
	if time.Since(t) >= cd {
		return false
	}
	return true
}

// MarkSuccess clears the failure counter for peer; if it was evicted,
// un-evict it and log the add-back (enterprise log line).
func (c *RingClient) MarkSuccess(peer string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.failCnt, peer)
	if t, ok := c.evicted[peer]; ok {
		delete(c.evicted, peer)
		logger.Infof("add peer %s back after %s", peer, time.Since(t))
	}
}

// MarkFailure increments the consecutive-failure counter for peer; at
// maxFailures the peer is evicted from this consumer's view and the removal
// is logged (enterprise log line).
func (c *RingClient) MarkFailure(peer string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failCnt[peer]++
	if metricFailures != nil {
		metricFailures.WithLabelValues(peer).Inc()
	}
	if _, ok := c.evicted[peer]; ok {
		// Half-open probe failed: push back the next retry window.
		c.evicted[peer] = time.Now()
		return
	}
	if c.failCnt[peer] >= c.maxFailures && c.failCnt[peer]%c.maxFailures == 0 {
		c.evicted[peer] = time.Now()
		logger.Warnf("remove peer %s after %d failures in a row", peer, c.failCnt[peer])
	}
}

// errFrame is returned when the peer answered with a MsgError frame.
type errFrame struct{ msg string }

func (e *errFrame) Error() string { return e.msg }

// errNoOwners: every candidate peer was evicted.
var errNoOwners = errors.New("no available peer for key")

// SetKick wires the membership-refresh hook (called when the member view
// is empty or yields no owner for a key).
func (c *RingClient) SetKick(k func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kick = k
}

// SetRDMA attaches the RDMA transport (nil disables). When set, dials
// prefer the member's RdmaAddr with automatic TCP failover and periodic
// RDMA retry (enterprise 5.3.9 parity).
func (c *RingClient) SetRDMA(t Transport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rdma = t
}

// candidate returns the best non-evicted, non-self member for key, or nil.
func (c *RingClient) candidate(key string, members []Member, selfUUID string) *Member {
	owners := Owners(key, members, len(members))
	for i := range owners {
		if owners[i].UUID == selfUUID {
			continue // self-owned: caller serves locally, never fetch
		}
		if !c.isEvicted(owners[i].Addr) {
			m := owners[i]
			return &m
		}
	}
	return nil
}

// Fetch retrieves the block key from the ring. It picks the best
// non-evicted peer, sends a MsgBlockReq, and returns an io.ReadCloser over
// the payload (read-capped at plen). Transient failures are retried once
// (enterprise parity); the failed attempt marks the peer. group is
// currently informational (multi-group placement is a follow-up); members
// is the live member list for the group.
func (c *RingClient) Fetch(ctx context.Context, group, key string, members []Member) (io.ReadCloser, error) {
	if len(members) == 0 {
		if c.kick != nil {
			c.kick() // refresh membership before giving up
		}
		return nil, ErrNoMembers
	}
	r, err := c.fetchOnce(ctx, key, members)
	if err == nil {
		return r, nil
	}
	if err == errNoOwners && c.kick != nil {
		// member view may be stale (or predated a peer joining): refresh
		// and give the fetch one more chance via the retry below.
		c.kick()
	}
	// Caller cancelation: not a peer failure, not an error metric.
	if ctx.Err() != nil {
		return nil, err
	}
	// one retry on any transient error
	r, err2 := c.fetchOnce(ctx, key, members)
	if err2 == nil {
		return r, nil
	}
	return nil, err2
}

// FetchRange retrieves [off, off+limit) of key from the owning ring peer
// over the pooled connection. Used for sub-block reads (e.g. random 4 KiB
// Engram lookups) on uncompressed volumes so they hit the RDMA cache ring
// instead of falling through to object storage.
func (c *RingClient) FetchRange(ctx context.Context, group, key string, off, limit int64, members []Member) (io.ReadCloser, error) {
	if len(members) == 0 {
		if c.kick != nil {
			c.kick()
		}
		return nil, ErrNoMembers
	}
	r, err := c.fetchRangeOnce(ctx, key, off, limit, members)
	if err == nil {
		return r, nil
	}
	if err == errNoOwners && c.kick != nil {
		c.kick()
	}
	if ctx.Err() != nil {
		return nil, err
	}
	// Do not retry explicit server rejections (e.g. old peer or compressed volume).
	var ef *errFrame
	if errors.As(err, &ef) {
		return nil, err
	}
	return c.fetchRangeOnce(ctx, key, off, limit, members)
}

func (c *RingClient) fetchRangeOnce(ctx context.Context, key string, off, limit int64, members []Member) (io.ReadCloser, error) {
	return c.fetchWithSender(ctx, key, members, func(conn net.Conn) error {
		return c.sendRangeReq(ctx, conn, key, off, limit)
	})
}

// fetchOnce performs one full-block request against the best candidate peer.
func (c *RingClient) fetchOnce(ctx context.Context, key string, members []Member) (io.ReadCloser, error) {
	return c.fetchWithSender(ctx, key, members, func(conn net.Conn) error {
		return c.sendReq(ctx, conn, key)
	})
}

func (c *RingClient) fetchWithSender(ctx context.Context, key string, members []Member, send func(net.Conn) error) (io.ReadCloser, error) {
	m := c.candidate(key, members, c.selfUUID)
	if m == nil {
		return nil, errNoOwners
	}
	peer := m.Addr
	start := time.Now()
	var fetched int64
	var reader io.ReadCloser
	var err error
	func() {
		var conn net.Conn
		var tr Transport
		var reused bool
		for attempt := 0; attempt < 2; attempt++ {
			if attempt == 0 {
				conn, tr, reused = c.takePooled(*m)
			} else {
				reused = false
			}
			if !reused {
				conn, tr, err = c.dialFailover(ctx, *m)
				if err != nil {
					err = fmt.Errorf("dial peer %s: %w", peer, err)
					return
				}
			}
			_ = conn.SetDeadline(time.Now().Add(c.timeout))
			if err = send(conn); err != nil {
				_ = conn.Close()
				if reused && ctx.Err() == nil {
					continue
				}
				err = fmt.Errorf("send to peer %s: %w", peer, err)
				return
			}
			var algo uint8
			var xid uint32
			var plen uint64
			var isErr bool
			algo, xid, plen, isErr, err = c.readRespHeader(ctx, conn)
			if err != nil {
				_ = conn.Close()
				if reused && ctx.Err() == nil {
					continue
				}
				err = fmt.Errorf("read from peer %s: %w", peer, err)
				return
			}
			if isErr {
				c.putPooled(peer, tr, conn)
				c.MarkSuccess(peer) // peer answered; fetch-level failure, not peer failure
				return              // err already holds the *errFrame
			}
			c.MarkSuccess(peer) // header OK; payload streams below
			fetched = int64(plen)
			reader = &payloadReader{
				pool:      c,
				peer:      peer,
				tr:        tr,
				conn:      conn,
				remaining: int64(plen),
				algo:      algo,
				xid:       xid,
				timeout:   c.timeout,
			}
			return
		}
	}()
	observeFetch(peer, fetched, err, time.Since(start).Seconds())
	if err != nil {
		// Caller cancelation (speculative readahead torn down) is not a peer
		// health signal. net.Dialer maps context.Canceled to its own
		// "operation was canceled" sentinel which does NOT match
		// errors.Is(err, context.Canceled) — so check ctx directly.
		if ctx.Err() == nil {
			c.MarkFailure(peer)
		}
		return nil, err
	}
	return reader, nil
}

// sendReq writes one MsgBlockReq frame for key.
func (c *RingClient) sendReq(ctx context.Context, conn net.Conn, key string) error {
	_ = conn.SetDeadline(time.Now().Add(c.timeout))
	hdr := make([]byte, headerLen)
	hdr[0], hdr[1], hdr[2] = magic0, magic1, protoVer
	hdr[3] = MsgBlockReq
	// hdr[4] algo = 0, hdr[11] reserved = 0
	binary.LittleEndian.PutUint32(hdr[5:9], 0) // xid (v1: one request per conn)
	binary.LittleEndian.PutUint16(hdr[9:11], uint16(len(key)))
	binary.LittleEndian.PutUint64(hdr[12:20], 0) // plen
	if err := ctxSend(ctx, conn, hdr); err != nil {
		return err
	}
	return ctxSend(ctx, conn, []byte(key))
}

// sendRangeReq writes one MsgBlockRangeReq frame for [off, off+limit).
func (c *RingClient) sendRangeReq(ctx context.Context, conn net.Conn, key string, off, limit int64) error {
	_ = conn.SetDeadline(time.Now().Add(c.timeout))
	hdr := make([]byte, headerLen)
	hdr[0], hdr[1], hdr[2] = magic0, magic1, protoVer
	hdr[3] = MsgBlockRangeReq
	binary.LittleEndian.PutUint32(hdr[5:9], 0)
	binary.LittleEndian.PutUint16(hdr[9:11], uint16(len(key)))
	binary.LittleEndian.PutUint64(hdr[12:20], 16)
	if err := ctxSend(ctx, conn, hdr); err != nil {
		return err
	}
	if err := ctxSend(ctx, conn, []byte(key)); err != nil {
		return err
	}
	var args [16]byte
	binary.LittleEndian.PutUint64(args[0:8], uint64(off))
	binary.LittleEndian.PutUint64(args[8:16], uint64(limit))
	return ctxSend(ctx, conn, args[:])
}

// readRespHeader reads and validates the response header. For MsgError it
// drains the error string and returns it as *errFrame with isErr=true.
func (c *RingClient) readRespHeader(ctx context.Context, conn net.Conn) (algo uint8, xid uint32, plen uint64, isErr bool, err error) {
	_ = conn.SetDeadline(time.Now().Add(c.timeout))
	hdr := make([]byte, headerLen)
	if err = ctxRead(ctx, conn, hdr); err != nil {
		return
	}
	if hdr[0] != magic0 || hdr[1] != magic1 || hdr[2] != protoVer {
		err = errors.New("invalid response header")
		return
	}
	typ := hdr[3]
	plen = binary.LittleEndian.Uint64(hdr[12:20])
	if typ == MsgError {
		if plen != ^uint64(0) {
			err = errors.New("malformed error frame")
			return
		}
		klen := int(binary.LittleEndian.Uint16(hdr[9:11]))
		msg := make([]byte, klen)
		if err = ctxRead(ctx, conn, msg); err != nil {
			return
		}
		isErr = true
		err = &errFrame{msg: string(msg)}
		return
	}
	if typ != MsgBlockResp {
		err = fmt.Errorf("unexpected response type 0x%x", typ)
		return
	}
	algo = hdr[4]
	xid = binary.LittleEndian.Uint32(hdr[5:9])
	return
}

// ctxSend writes b, aborting on ctx cancellation.
func ctxSend(ctx context.Context, conn net.Conn, b []byte) error {
	done := make(chan error, 1)
	go func() { done <- writeFull(conn, b) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		_ = conn.SetDeadline(pastDeadline())
		<-done // let the writer observe the deadline and exit
		return ctx.Err()
	}
}

// ctxRead reads len(b), aborting on ctx cancellation.
func ctxRead(ctx context.Context, conn net.Conn, b []byte) error {
	done := make(chan error, 1)
	go func() { done <- readFull(conn, b) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		_ = conn.SetDeadline(pastDeadline())
		<-done // let the reader observe the deadline and exit
		return ctx.Err()
	}
}

// pastDeadline returns a deadline guaranteed to be in the past.
func pastDeadline() time.Time { return time.Unix(0, 1) }

// writeFull/writeFull helpers: net.Conn Write/Read may short-read/write.
func writeFull(conn net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := conn.Write(b)
		if n > 0 {
			b = b[n:]
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func readFull(conn net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := conn.Read(b)
		if n > 0 {
			b = b[n:]
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// payloadReader streams the payload of one MsgBlockResp, read-capped at
// plen bytes, with a fresh per-Read deadline (payload transfer is not
// bounded by the header deadline).
type payloadReader struct {
	pool      *RingClient
	peer      string
	tr        Transport
	conn      net.Conn
	remaining int64
	algo      uint8
	xid       uint32
	timeout   time.Duration
	readErr   error
}

func (p *payloadReader) Read(b []byte) (int, error) {
	if p.remaining <= 0 {
		return 0, io.EOF
	}
	_ = p.conn.SetReadDeadline(time.Now().Add(p.timeout))
	if int64(len(b)) > p.remaining {
		b = b[:p.remaining]
	}
	n, err := p.conn.Read(b)
	p.remaining -= int64(n)
	if err != nil && err != io.EOF {
		p.readErr = err
	}
	return n, err
}

func (p *payloadReader) Close() error {
	if p.pool != nil && p.remaining == 0 && p.readErr == nil {
		p.pool.putPooled(p.peer, p.tr, p.conn)
		return nil
	}
	return p.conn.Close()
}
