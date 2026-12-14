//go:build !rdma

package gcache

import (
	"context"
	"net"
	"sync"
)

// RdmaTransport is the stub Transport when built without -tags rdma.
type RdmaTransport struct {
	mu      sync.Mutex
	ln      net.Listener
	advAddr string
}

// DialRDMA returns an RDMA Transport for the client side.
func DialRDMA() (*RdmaTransport, error) {
	if err := rdmaAvailable(); err != nil {
		return nil, err
	}
	return &RdmaTransport{}, nil
}

// ListenRDMA returns ErrRdmaUnsupported when built without -tags rdma.
func ListenRDMA(nics []string, advertise string) (*RdmaTransport, error) {
	if err := rdmaAvailable(); err != nil {
		return nil, err
	}
	_ = nics
	_ = advertise
	return nil, ErrRdmaUnsupported
}

func (t *RdmaTransport) Accept() (net.Conn, error) {
	t.mu.Lock()
	ln := t.ln
	t.mu.Unlock()
	if ln == nil {
		return nil, ErrRdmaUnsupported
	}
	return ln.Accept()
}

func (t *RdmaTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ln == nil {
		return nil
	}
	return t.ln.Close()
}

func (t *RdmaTransport) Addr() string { return t.advAddr }

func (t *RdmaTransport) Dial(ctx context.Context, addr string) (net.Conn, error) {
	return nil, ErrRdmaUnsupported
}

func (t *RdmaTransport) Name() string { return "rsocket" }
