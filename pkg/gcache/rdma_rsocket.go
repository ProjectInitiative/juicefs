//go:build rdma

package gcache

/*
#cgo LDFLAGS: -lrdmacm
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <rdma/rsocket.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static void rs_tune_opts(int fd) {
#ifdef RDMA_SQSIZE
	int sq = 128;
	rsetsockopt(fd, SOL_RDMA, RDMA_SQSIZE, &sq, sizeof(sq));
#endif
#ifdef RDMA_RQSIZE
	int rq = 128;
	rsetsockopt(fd, SOL_RDMA, RDMA_RQSIZE, &rq, sizeof(rq));
#endif
#ifdef RDMA_IOMAPSIZE
	int iomap = 0;
	rsetsockopt(fd, SOL_RDMA, RDMA_IOMAPSIZE, &iomap, sizeof(iomap));
#endif
}

static int rs_create_stream(int *err_out) {
	int fd = rsocket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) {
		*err_out = errno;
		return -1;
	}
	rs_tune_opts(fd);
	return fd;
}

static int rs_set_nonblock(int fd, int nb, int *err_out) {
	int flags = rfcntl(fd, F_GETFL, 0);
	if (flags < 0) {
		*err_out = errno;
		return -1;
	}
	if (nb) {
		flags |= O_NONBLOCK;
	} else {
		flags &= ~O_NONBLOCK;
	}
	if (rfcntl(fd, F_SETFL, flags) < 0) {
		*err_out = errno;
		return -1;
	}
	return 0;
}

static int rs_listen_v4(uint32_t ip_net_order, uint16_t port_net_order, uint16_t *bound_port_out, int *err_out) {
	int fd = rsocket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0) {
		*err_out = errno;
		return -1;
	}
	int one = 1;
	rsetsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	rs_tune_opts(fd);

	struct sockaddr_in sa;
	memset(&sa, 0, sizeof(sa));
	sa.sin_family = AF_INET;
	sa.sin_addr.s_addr = ip_net_order;
	sa.sin_port = port_net_order;
	if (rbind(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
		*err_out = errno;
		rclose(fd);
		return -1;
	}
	if (rlisten(fd, 128) < 0) {
		*err_out = errno;
		rclose(fd);
		return -1;
	}
	socklen_t slen = sizeof(sa);
	if (rgetsockname(fd, (struct sockaddr *)&sa, &slen) == 0) {
		*bound_port_out = ntohs(sa.sin_port);
	}
	return fd;
}

static int rs_accept_v4(int lfd, uint32_t *peer_ip_out, uint16_t *peer_port_out, int *err_out) {
	struct sockaddr_in sa;
	socklen_t slen = sizeof(sa);
	memset(&sa, 0, sizeof(sa));
	int cfd = raccept(lfd, (struct sockaddr *)&sa, &slen);
	if (cfd < 0) {
		*err_out = errno;
		return -1;
	}
	*peer_ip_out = sa.sin_addr.s_addr;
	*peer_port_out = ntohs(sa.sin_port);
	return cfd;
}

static int rs_connect_v4(int fd, uint32_t ip_net_order, uint16_t port_net_order, int *err_out) {
	struct sockaddr_in sa;
	memset(&sa, 0, sizeof(sa));
	sa.sin_family = AF_INET;
	sa.sin_addr.s_addr = ip_net_order;
	sa.sin_port = port_net_order;
	if (rconnect(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
		*err_out = errno;
		return -1;
	}
	return 0;
}

static int rs_poll_fd(int fd, short events, int timeout_ms, int *err_out) {
	struct pollfd pfd;
	pfd.fd = fd;
	pfd.events = events;
	pfd.revents = 0;
	int n = rpoll(&pfd, 1, timeout_ms);
	if (n < 0) {
		*err_out = errno;
		return -1;
	}
	return n;
}

static int rs_so_error(int fd, int *err_out) {
	int soerr = 0;
	socklen_t slen = sizeof(soerr);
	if (rgetsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) < 0) {
		*err_out = errno;
		return -1;
	}
	return soerr;
}

static ssize_t rs_recv(int fd, void *buf, size_t len, int *err_out) {
	ssize_t n = rrecv(fd, buf, len, 0);
	if (n < 0) {
		*err_out = errno;
	}
	return n;
}

static ssize_t rs_send(int fd, const void *buf, size_t len, int *err_out) {
	ssize_t n = rsend(fd, buf, len, 0);
	if (n < 0) {
		*err_out = errno;
	}
	return n;
}

static void rs_graceful_close(int fd) {
	rshutdown(fd, SHUT_WR);
	char buf[256];
	for (int i = 0; i < 4; i++) {
		struct pollfd pfd;
		pfd.fd = fd;
		pfd.events = POLLIN;
		pfd.revents = 0;
		int n = rpoll(&pfd, 1, 10);
		if (n <= 0) {
			if (n < 0 && errno == EINTR) continue;
			break;
		}
		ssize_t r = rrecv(fd, buf, sizeof(buf), 0);
		if (r <= 0) {
			if (r < 0 && errno == EINTR) continue;
			break;
		}
	}
	rclose(fd);
}
*/
import "C"

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// RdmaTransport implements Transport and Listener over librdmacm rsockets.
type RdmaTransport struct {
	mu      sync.Mutex
	lfd     int
	advAddr string
	closed  bool
}

func ipToNetOrder(ip net.IP) (C.uint32_t, error) {
	ip4 := ip.To4()
	if ip4 == nil {
		return 0, fmt.Errorf("not an IPv4 address: %v", ip)
	}
	return C.uint32_t(binary.LittleEndian.Uint32(ip4)), nil
}

func htons(p uint16) C.uint16_t {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], p)
	return C.uint16_t(binary.LittleEndian.Uint16(b[:]))
}

// DialRDMA returns an RDMA Transport for the client side.
func DialRDMA() (*RdmaTransport, error) {
	if err := rdmaAvailable(); err != nil {
		return nil, err
	}
	return &RdmaTransport{lfd: -1}, nil
}

// ListenRDMA starts the rsocket listener.
func ListenRDMA(nics []string, advertise string) (*RdmaTransport, error) {
	if err := rdmaAvailable(); err != nil {
		return nil, err
	}
	var bindIP net.IP = net.IPv4zero
	var port uint16

	if advertise != "" && advertise != "auto-c7" {
		if h, p, err := net.SplitHostPort(advertise); err == nil {
			if pv, perr := strconv.ParseUint(p, 10, 16); perr == nil {
				port = uint16(pv)
			}
			if ip := net.ParseIP(h); ip != nil && !ip.IsUnspecified() {
				bindIP = ip
			}
		}
	}
	_ = nics

	ipNet, err := ipToNetOrder(bindIP)
	if err != nil {
		return nil, err
	}
	var boundPort C.uint16_t
	var cerr C.int
	lfd := int(C.rs_listen_v4(ipNet, htons(port), &boundPort, &cerr))
	if lfd < 0 {
		return nil, fmt.Errorf("rsocket listen: %w", syscall.Errno(cerr))
	}

	adv := net.JoinHostPort("0.0.0.0", strconv.Itoa(int(boundPort)))
	if advertise != "" && advertise != "auto-c7" {
		if h, _, err := net.SplitHostPort(advertise); err == nil && h != "" {
			adv = net.JoinHostPort(h, strconv.Itoa(int(boundPort)))
		}
	}
	return &RdmaTransport{lfd: lfd, advAddr: adv}, nil
}

// Accept accepts one rsocket connection.
func (t *RdmaTransport) Accept() (net.Conn, error) {
	t.mu.Lock()
	lfd := t.lfd
	closed := t.closed
	t.mu.Unlock()
	if closed || lfd < 0 {
		return nil, net.ErrClosed
	}

	for {
		var cerr C.int
		n := int(C.rs_poll_fd(C.int(lfd), C.POLLIN, 500, &cerr))
		t.mu.Lock()
		closed = t.closed
		t.mu.Unlock()
		if closed {
			return nil, net.ErrClosed
		}
		if n < 0 {
			if syscall.Errno(cerr) == syscall.EINTR {
				continue
			}
			return nil, fmt.Errorf("rsocket poll accept: %w", syscall.Errno(cerr))
		}
		if n == 0 {
			continue
		}
		var peerIP C.uint32_t
		var peerPort C.uint16_t
		cfd := int(C.rs_accept_v4(C.int(lfd), &peerIP, &peerPort, &cerr))
		if cfd < 0 {
			err := syscall.Errno(cerr)
			if err == syscall.EINTR || err == syscall.EAGAIN {
				continue
			}
			return nil, fmt.Errorf("rsocket accept: %w", err)
		}
		var ipb [4]byte
		binary.LittleEndian.PutUint32(ipb[:], uint32(peerIP))
		remote := &net.TCPAddr{IP: net.IP(ipb[:]), Port: int(peerPort)}
		return newRsocketConn(cfd, &net.TCPAddr{IP: net.IPv4zero}, remote), nil
	}
}

// Close stops the listener.
func (t *RdmaTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	if t.lfd >= 0 {
		C.rclose(C.int(t.lfd))
		t.lfd = -1
	}
	return nil
}

// Addr returns the advertised listener address.
func (t *RdmaTransport) Addr() string { return t.advAddr }

// Dial connects to an rsocket endpoint (net.Conn over RDMA).
func (t *RdmaTransport) Dial(ctx context.Context, addr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	pv, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, fmt.Errorf("invalid port %q: %w", portStr, err)
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", host)
	if err != nil || len(ips) == 0 {
		return nil, fmt.Errorf("resolve %q: %w", host, err)
	}
	ipNet, err := ipToNetOrder(ips[0])
	if err != nil {
		return nil, err
	}

	var cerr C.int
	fd := int(C.rs_create_stream(&cerr))
	if fd < 0 {
		return nil, fmt.Errorf("rsocket create: %w", syscall.Errno(cerr))
	}
	if int(C.rs_set_nonblock(C.int(fd), 1, &cerr)) < 0 {
		C.rclose(C.int(fd))
		return nil, fmt.Errorf("rsocket nonblock: %w", syscall.Errno(cerr))
	}

	rc := int(C.rs_connect_v4(C.int(fd), ipNet, htons(uint16(pv)), &cerr))
	if rc < 0 {
		if syscall.Errno(cerr) != syscall.EINPROGRESS {
			C.rclose(C.int(fd))
			return nil, fmt.Errorf("rsocket connect %s: %w", addr, syscall.Errno(cerr))
		}
		for {
			if err := ctx.Err(); err != nil {
				C.rclose(C.int(fd))
				return nil, err
			}
			n := int(C.rs_poll_fd(C.int(fd), C.POLLOUT, 100, &cerr))
			if n < 0 {
				if syscall.Errno(cerr) == syscall.EINTR {
					continue
				}
				C.rclose(C.int(fd))
				return nil, fmt.Errorf("rsocket connect poll: %w", syscall.Errno(cerr))
			}
			if n > 0 {
				break
			}
		}
		soerr := int(C.rs_so_error(C.int(fd), &cerr))
		if soerr < 0 {
			C.rclose(C.int(fd))
			return nil, fmt.Errorf("rsocket getsockopt: %w", syscall.Errno(cerr))
		}
		if soerr != 0 {
			C.rclose(C.int(fd))
			return nil, fmt.Errorf("rsocket connect %s: %w", addr, syscall.Errno(soerr))
		}
	}

	// Keep O_NONBLOCK on the conn so Read/Write respect deadlines via rpoll.
	remote := &net.TCPAddr{IP: ips[0].To4(), Port: int(pv)}
	return newRsocketConn(fd, &net.TCPAddr{IP: net.IPv4zero}, remote), nil
}

func (t *RdmaTransport) Name() string { return "rsocket" }

type rsocketConn struct {
	fd     int
	local  net.Addr
	remote net.Addr

	mu            sync.Mutex
	closed        bool
	readDeadline  time.Time
	writeDeadline time.Time
}

func newRsocketConn(fd int, local, remote net.Addr) *rsocketConn {
	var cerr C.int
	C.rs_set_nonblock(C.int(fd), 1, &cerr)
	return &rsocketConn{fd: fd, local: local, remote: remote}
}

func (c *rsocketConn) waitIO(events C.short, deadline time.Time) error {
	for {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return net.ErrClosed
		}
		timeoutMs := 50
		if !deadline.IsZero() {
			rem := time.Until(deadline)
			if rem <= 0 {
				return os.ErrDeadlineExceeded
			}
			ms := int(rem.Milliseconds())
			if ms < 1 {
				ms = 1
			}
			if ms < timeoutMs {
				timeoutMs = ms
			}
		}
		var cerr C.int
		n := int(C.rs_poll_fd(C.int(c.fd), events, C.int(timeoutMs), &cerr))
		if n > 0 {
			return nil
		}
		if n < 0 {
			if syscall.Errno(cerr) == syscall.EINTR {
				continue
			}
			return syscall.Errno(cerr)
		}
	}
}

func (c *rsocketConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	for {
		c.mu.Lock()
		closed := c.closed
		dl := c.readDeadline
		c.mu.Unlock()
		if closed {
			return 0, net.ErrClosed
		}
		var cerr C.int
		n := int(C.rs_recv(C.int(c.fd), unsafe.Pointer(&b[0]), C.size_t(len(b)), &cerr))
		if n > 0 {
			return n, nil
		}
		if n == 0 {
			return 0, io.EOF
		}
		errno := syscall.Errno(cerr)
		if errno == syscall.EINTR {
			continue
		}
		if errno == syscall.EAGAIN || errno == syscall.EWOULDBLOCK {
			if err := c.waitIO(C.POLLIN, dl); err != nil {
				return 0, err
			}
			continue
		}
		return 0, errno
	}
}

func (c *rsocketConn) Write(b []byte) (int, error) {
	total := 0
	for total < len(b) {
		c.mu.Lock()
		closed := c.closed
		dl := c.writeDeadline
		c.mu.Unlock()
		if closed {
			return total, net.ErrClosed
		}
		var cerr C.int
		n := int(C.rs_send(C.int(c.fd), unsafe.Pointer(&b[total]), C.size_t(len(b)-total), &cerr))
		if n > 0 {
			total += n
			continue
		}
		if n == 0 {
			return total, io.ErrUnexpectedEOF
		}
		errno := syscall.Errno(cerr)
		if errno == syscall.EINTR {
			continue
		}
		if errno == syscall.EAGAIN || errno == syscall.EWOULDBLOCK {
			if err := c.waitIO(C.POLLOUT, dl); err != nil {
				return total, err
			}
			continue
		}
		return total, errno
	}
	return total, nil
}

func (c *rsocketConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.fd >= 0 {
		C.rs_graceful_close(C.int(c.fd))
		c.fd = -1
	}
	return nil
}

func (c *rsocketConn) LocalAddr() net.Addr  { return c.local }
func (c *rsocketConn) RemoteAddr() net.Addr { return c.remote }

func (c *rsocketConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *rsocketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *rsocketConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return nil
}
