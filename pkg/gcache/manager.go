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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/juicedata/juicefs/pkg/utils"
)

var logger = utils.GetLogger("juicefs")

// NewUUID returns a random RFC-4122-shaped uuid string (member identity).
// Membership uuids are intentionally independent of meta session ids: they
// are fresh per mount process and never require meta internals.
func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	dst := make([]byte, 36)
	hex.Encode(dst, b[:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:], b[10:16])
	return string(dst)
}

// Config configures a cache-group Manager.
type Config struct {
	Groups        []string      // --cache-group values
	ListenAddr    string        // listen addr for the peer listener ("": ephemeral on all ifs)
	AdvertiseAddr string        // advertised host:port ("" : derived from listener)
	Weight        int           // --group-weight
	Heartbeat     time.Duration // membership refresh interval
	RPCTimeout    time.Duration // per-request peer timeout
	NoSharing     bool          // consumer-only: no listener, no registration
	FillOnUpload  bool          // push uploaded blocks to owners (best-effort)
	RdmaNics      []string      // --rdma-network: NICs to advertise for RDMA ("" or empty => TCP-only)
	RdmaAdvertise string        // advertised RDMA host:port ("" : rdmaTransport picks)
}

// c7InterfaceIPv4s returns the IPv4 addresses of up C7/IB interfaces
// (enp*, enP*, ib*). A package variable so tests can stub discovery on
// hosts without C7 NICs.
var c7InterfaceIPv4s = func() ([]net.IP, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var names []string
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if strings.HasPrefix(iface.Name, "enp") || strings.HasPrefix(iface.Name, "enP") || strings.HasPrefix(iface.Name, "ib") {
			names = append(names, iface.Name)
		}
	}
	sort.Strings(names)
	var ips []net.IP
	for _, name := range names {
		iface, err := net.InterfaceByName(name)
		if err != nil {
			continue
		}
		entries, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, entry := range entries {
			var ip net.IP
			switch value := entry.(type) {
			case *net.IPNet:
				ip = value.IP
			case *net.IPAddr:
				ip = value.IP
			}
			if ip4 := ip.To4(); ip4 != nil {
				ips = append(ips, ip4)
			}
		}
	}
	return ips, nil
}

func autoC7Advertise(listenAddr string) (string, error) {
	_, port, err := net.SplitHostPort(listenAddr)
	if err != nil || port == "" {
		port = "13910"
	}
	ips, err := c7InterfaceIPv4s()
	if err != nil {
		return "", err
	}
	if len(ips) == 0 {
		return "", fmt.Errorf("no C7 interface addresses found")
	}
	addrs := make([]string, 0, len(ips))
	for _, ip := range ips {
		addrs = append(addrs, net.JoinHostPort(ip.String(), port))
	}
	return strings.Join(addrs, ";"), nil
}

// resolveTCPAdvertise computes the advertised TCP endpoints from the
// configured --group-advertise value and the actual bound listener. "auto-c7"
// derives C7 addresses from the *bound* listener port (not the requested
// ListenAddr), so a bind-collision ephemeral port is advertised accurately.
func resolveTCPAdvertise(advertise string, boundAddr net.Addr) (string, error) {
	switch advertise {
	case "auto-c7":
		return autoC7Advertise(boundAddr.String())
	case "":
		if boundAddr == nil {
			return "", nil
		}
		return boundAddr.String(), nil
	default:
		return advertise, nil
	}
}

func splitEndpoints(s string) []string {
	var out []string
	for _, a := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ';' }) {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

func isUnspecifiedHost(host string) bool {
	if host == "" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

// rewriteUnspecifiedRDMAHost replaces unspecified hosts (0.0.0.0, ::, or
// empty) in an RDMA advertise list with the resolved TCP advertise hosts,
// preserving each RDMA endpoint's bound port, the TCP host ordering, and
// deduplicating. Explicit RDMA hosts are kept untouched.
func rewriteUnspecifiedRDMAHost(rdmaAdv, tcpAdv string) string {
	rdmaEps := splitEndpoints(rdmaAdv)
	if len(rdmaEps) == 0 {
		return rdmaAdv
	}
	var tcpHosts []string
	seenHost := make(map[string]bool)
	for _, ep := range splitEndpoints(tcpAdv) {
		h, _, err := net.SplitHostPort(ep)
		if err != nil || h == "" || isUnspecifiedHost(h) || seenHost[h] {
			continue
		}
		seenHost[h] = true
		tcpHosts = append(tcpHosts, h)
	}
	if len(tcpHosts) == 0 {
		return rdmaAdv
	}
	var out []string
	seen := make(map[string]bool)
	add := func(ep string) {
		if ep != "" && !seen[ep] {
			seen[ep] = true
			out = append(out, ep)
		}
	}
	for _, ep := range rdmaEps {
		h, p, err := net.SplitHostPort(ep)
		if err != nil || !isUnspecifiedHost(h) {
			add(ep)
			continue
		}
		for _, th := range tcpHosts {
			add(net.JoinHostPort(th, p))
		}
	}
	if len(out) == 0 {
		return rdmaAdv
	}
	return strings.Join(out, ";")
}

// resolveRDMAAdvertise computes the advertised RDMA endpoints from the
// bound RDMA listener address (which reports 0.0.0.0:<port> for a wildcard
// bind), the explicit RdmaAdvertise config, and the resolved TCP advertise
// hosts. An explicit RdmaAdvertise is returned untouched. auto-c7 derives
// C7 addresses from the real bound RDMA port. Otherwise unspecified RDMA
// hosts are rewritten to the resolved TCP host(s) using the real bound RDMA
// port.
func resolveRDMAAdvertise(boundRDMAAddr, rdmaAdvertise, tcpAdvertise, tcpResolved string) string {
	if rdmaAdvertise != "" && rdmaAdvertise != "auto-c7" {
		return rdmaAdvertise
	}
	rdmaAdv := boundRDMAAddr
	autoC7 := rdmaAdvertise == "auto-c7" || (rdmaAdvertise == "" && tcpAdvertise == "auto-c7")
	if autoC7 {
		if derived, derr := autoC7Advertise(boundRDMAAddr); derr == nil {
			rdmaAdv = derived
		} else {
			logger.Warnf("gcache rdma auto-c7 advertise failed (%v), using %s", derr, boundRDMAAddr)
		}
	}
	if rdmaAdvertise == "" {
		rdmaAdv = rewriteUnspecifiedRDMAHost(rdmaAdv, tcpResolved)
	}
	return rdmaAdv
}

func (m *Manager) self(addr string) Member {
	w := m.cfg.Weight
	if w <= 0 {
		w = DefaultWeight
	}
	m.mu.Lock()
	addrs := append([]string(nil), m.addrs...)
	m.mu.Unlock()
	return Member{UUID: m.uuid, Addr: addr, Addrs: addrs, Weight: w, Version: "1.0", TS: time.Now().Unix()}
}

// Manager runs the cache-group membership loop, the peer listener, and hands
// out the current member view for placement decisions.
type Manager struct {
	cfg      Config
	registry Registry
	src      ServerSource // nil => consumer-only even if NoSharing is false
	uuid     string

	mu        sync.Mutex
	members   map[string][]Member // group -> live members (self included)
	addr      string              // advertised listener addr ("" when NoSharing)
	addrs     []string            // all advertised endpoints (multi-rail; addr is element 0)
	rdmaAddr  string              // advertised RDMA addr ("" when disabled)
	rdmaAddrs []string            // all advertised RDMA endpoints (multi-rail)
	kick      chan struct{}

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewManager creates a Manager. src may be nil for pure consumers (--no-sharing).
func NewManager(cfg Config, reg Registry, src ServerSource) *Manager {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = DefaultHeartbeat
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = DefaultRemoteTimeout
	}
	return &Manager{
		cfg:      cfg,
		registry: reg,
		src:      src,
		uuid:     NewUUID(),
		members:  make(map[string][]Member),
		kick:     make(chan struct{}, 1),
	}
}

// SetSource attaches the ServerSource after construction (two-phase init:
// the decorator wrapping blob needs Manager.Members before the store that
// provides the ServerSource exists). Must be called before Start unless
// NoSharing. Not concurrency-safe with Start; call once.
func (m *Manager) SetSource(src ServerSource) {
	m.src = src
}

// Start launches the listener (unless NoSharing) and the membership loop.
// It blocks briefly to bind the listener, then runs in the background.
func (m *Manager) Start(ctx context.Context) error {
	ctx, m.cancel = context.WithCancel(ctx)
	if !m.cfg.NoSharing && m.src != nil {
		ln, err := net.Listen("tcp", m.cfg.ListenAddr)
		if err != nil {
			// Port collision (e.g. two mount pods of the same volume on one
			// node, or two volumes with the same fixed port): fall back to an
			// ephemeral port so the pod still joins the ring as a serving
			// member instead of degrading to fetch-only. The advertised
			// address is the real listener addr, so peers can dial it.
			ln, err = net.Listen("tcp", ":0")
			if err != nil {
				m.cancel()
				return err
			}
			logger.Warnf("gcache listen %s failed, serving on ephemeral %s", m.cfg.ListenAddr, ln.Addr())
		}
		addr, err := resolveTCPAdvertise(m.cfg.AdvertiseAddr, ln.Addr())
		if err != nil {
			m.cancel()
			return fmt.Errorf("derive C7 advertise addresses: %w", err)
		}
		if m.cfg.AdvertiseAddr == "auto-c7" {
			logger.Infof("gcache advertising C7 endpoints %s", addr)
		}
		m.mu.Lock()
		m.addr = addr
		m.addrs = nil
		// Multi-endpoint advertise: separators "," or ";" — ";" exists so a
		// multi-rail list survives the CSI driver's comma-split of the -o
		// string (mount.juicefs parses -o options comma-separated).
		if endpoints := splitEndpoints(addr); len(endpoints) > 1 {
			m.addrs = endpoints
			m.addr = endpoints[0]
		}
		m.mu.Unlock()
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			<-ctx.Done()
			_ = ln.Close()
		}()
		m.wg.Add(1)
		go m.acceptLoop(ctx, ln)

		// RDMA dual-listener (enterprise parity): when RDMA NICs are
		// configured, also listen on RDMA and advertise the RDMA endpoint.
		// Initialization failure is FATAL for the RDMA config (no silent
		// TCP fallback at startup — matches enterprise 5.3 semantics).
		if len(m.cfg.RdmaNics) > 0 {
			rt, rerr := ListenRDMA(m.cfg.RdmaNics, m.cfg.RdmaAdvertise)
			if rerr != nil {
				m.cancel()
				return fmt.Errorf("rdma listen on %v: %w", m.cfg.RdmaNics, rerr)
			}
			rdmaAdv := resolveRDMAAdvertise(rt.Addr(), m.cfg.RdmaAdvertise, m.cfg.AdvertiseAddr, addr)
			rdmaAddrs := splitEndpoints(rdmaAdv)
			m.mu.Lock()
			m.rdmaAddrs = rdmaAddrs
			if len(rdmaAddrs) > 0 {
				m.rdmaAddr = rdmaAddrs[0]
			} else {
				m.rdmaAddr = rdmaAdv
			}
			m.mu.Unlock()
			m.wg.Add(1)
			go func() {
				defer m.wg.Done()
				<-ctx.Done()
				rt.Close()
			}()
			m.wg.Add(1)
			go func() {
				defer m.wg.Done()
				for {
					conn, err := rt.Accept()
					if err != nil {
						select {
						case <-ctx.Done():
							return
						default:
						}
						logger.Debugf("gcache rdma accept: %v", err)
						continue
					}
					m.wg.Add(1)
					go func() {
						defer m.wg.Done()
						defer conn.Close()
						ServeConn(ctx, conn, m.src, m.cfg.RPCTimeout)
					}()
				}
			}()
			logger.Infof("gcache rdma listener ready on %s (%s)", rt.Addr(), rt.Name())
		}
	}
	m.wg.Add(1)
	go m.heartbeatLoop(ctx)
	m.wg.Add(1)
	go m.memLogLoop(ctx)
	return nil
}

func (m *Manager) memLogLoop(ctx context.Context) {
	defer m.wg.Done()
	tk := time.NewTicker(2 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			rss, anon, file := readProcMem()
			cg := readCgroupMem()
			logger.Infof("gcache mem: heapAlloc=%dM heapInuse=%dM heapSys=%dM goroutines=%d rss=%s anon=%s file=%s cgroup=%s",
				ms.HeapAlloc>>20, ms.HeapInuse>>20, ms.HeapSys>>20, runtime.NumGoroutine(), rss, anon, file, cg)
		}
	}
}

func readProcMem() (rss, anon, file string) {
	rss, anon, file = "?", "?", "?"
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		switch f[0] {
		case "VmRSS:":
			rss = f[1] + "k"
		case "RssAnon:":
			anon = f[1] + "k"
		case "RssFile:":
			file = f[1] + "k"
		}
	}
	return
}

func readCgroupMem() string {
	b, err := os.ReadFile("/sys/fs/cgroup/memory.current")
	if err != nil {
		return "?"
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return "?"
	}
	return fmt.Sprintf("%dM", v>>20)
}

// acceptLoop serves one listener; shared by TCP and RDMA.
func (m *Manager) acceptLoop(ctx context.Context, ln net.Listener) {
	defer m.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
			}
			logger.Debugf("gcache accept: %v", err)
			continue
		}
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			defer conn.Close()
			ServeConn(ctx, conn, m.src, m.cfg.RPCTimeout)
		}()
	}
}

// Stop cancels all background work and waits for goroutines to exit.
func (m *Manager) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
}

// Addr returns the advertised listener address (empty for consumer-only).
func (m *Manager) Addr() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.addr
}

// UUID returns this member's uuid.
func (m *Manager) UUID() string { return m.uuid }

// Members returns the cached live member list for a group (excludes self).
func (m *Manager) Members(group string) []Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	ms := m.members[group]
	out := make([]Member, 0, len(ms))
	for _, mem := range ms {
		if mem.UUID != m.uuid {
			out = append(out, mem)
		}
	}
	return out
}

// AllMembers returns the cached live member list INCLUDING self. Placement
// (ring ownership) MUST be computed over this full universe: every node
// deriving owners from the same set is what makes ownership globally
// consistent — exactly one owner per key. A node whose owner is itself
// serves locally; everyone else fetches from the owner.
func (m *Manager) AllMembers(group string) []Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	ms := m.members[group]
	out := make([]Member, len(ms))
	copy(out, ms)
	return out
}

// Kick requests an immediate membership refresh (non-blocking). Called by
// the client when it observes an empty/stale member view, so cold-start
// converges at first use instead of waiting for the next heartbeat.
func (m *Manager) Kick() {
	select {
	case m.kick <- struct{}{}:
	default:
	}
}

func (m *Manager) heartbeatLoop(ctx context.Context) {
	defer m.wg.Done()
	m.beat(ctx) // register immediately
	// Convergence beats: other members may have registered just after our
	// initial list ran (simultaneous startup is the common case), so poll
	// briefly at heartbeat/3 until the member view is populated (max two
	// empty beats), then settle into the regular heartbeat cadence.
	// Membership is the only input to placement, so fast convergence
	// directly shortens cold-start.
	interval := m.cfg.Heartbeat / 3
	if interval <= 0 {
		interval = time.Second
	}
	settle := time.NewTicker(interval)
	defer settle.Stop()
	for settled := 0; settled < 3; {
		select {
		case <-ctx.Done():
			return
		case <-settle.C:
			m.beat(ctx)
			m.mu.Lock()
			n := len(m.members[m.cfg.Groups[0]])
			m.mu.Unlock()
			if n > 0 {
				settled = 3 // view populated: converge now
			} else {
				settled++
			}
		}
	}
	tick := time.NewTicker(m.cfg.Heartbeat)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			m.beat(ctx)
		case <-m.kick:
			m.beat(ctx)
		}
	}
}

func (m *Manager) beat(ctx context.Context) {
	if m.registry == nil {
		return
	}
	addr := m.Addr()
	self := m.self(addr)
	m.mu.Lock()
	rdmaAddr := m.rdmaAddr
	rdmaAddrs := append([]string(nil), m.rdmaAddrs...)
	m.mu.Unlock()
	if rdmaAddr != "" {
		self.RdmaAddr = rdmaAddr
		self.RdmaAddrs = rdmaAddrs
	}
	stale := m.cfg.Heartbeat * DefaultStaleMultiplier
	cctx, cancel := context.WithTimeout(ctx, m.cfg.Heartbeat)
	defer cancel()
	for _, g := range m.cfg.Groups {
		if !m.cfg.NoSharing && m.src != nil {
			if err := m.registry.Register(cctx, g, self); err != nil {
				logger.Debugf("gcache register %s: %v", g, err)
			}
			_ = m.registry.Refresh(cctx, g, self)
		}
		ms, err := m.registry.List(cctx, g)
		if err != nil {
			logger.Debugf("gcache list %s: %v", g, err)
			continue
		}
		live := make([]Member, 0, len(ms))
		now := time.Now()
		for _, mem := range ms {
			if mem.Stale(stale, now) {
				continue
			}
			live = append(live, mem)
		}
		m.mu.Lock()
		m.members[g] = live
		m.mu.Unlock()
	}
}
