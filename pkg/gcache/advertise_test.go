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
	"net"
	"strconv"
	"testing"
	"time"
)

func stubC7Addresses(t *testing.T, ips ...string) {
	t.Helper()
	orig := c7InterfaceIPv4s
	c7InterfaceIPv4s = func() ([]net.IP, error) {
		out := make([]net.IP, 0, len(ips))
		for _, s := range ips {
			out = append(out, net.ParseIP(s).To4())
		}
		return out, nil
	}
	t.Cleanup(func() { c7InterfaceIPv4s = orig })
}

// Regression: auto-c7 must advertise the actual bound listener port, not the
// configured port that collided and forced the ephemeral fallback.
func TestAutoC7AdvertiseUsesBoundListenerPort(t *testing.T) {
	stubC7Addresses(t, "127.0.0.1")

	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	blockedPort := blocker.Addr().(*net.TCPAddr).Port

	mgr := NewManager(Config{
		Groups:        []string{"g"},
		ListenAddr:    blocker.Addr().String(),
		AdvertiseAddr: "auto-c7",
		Heartbeat:     time.Second,
	}, nil, newFakeSource("none"))
	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer mgr.Stop()

	host, portStr, err := net.SplitHostPort(mgr.Addr())
	if err != nil {
		t.Fatalf("advertise %q: %v", mgr.Addr(), err)
	}
	if host != "127.0.0.1" {
		t.Fatalf("advertise host = %q, want 127.0.0.1", host)
	}
	if portStr == strconv.Itoa(blockedPort) {
		t.Fatalf("advertise reuses collided port %d (addr %q)", blockedPort, mgr.Addr())
	}
	conn, err := net.DialTimeout("tcp", mgr.Addr(), time.Second)
	if err != nil {
		t.Fatalf("fallback listener not reachable at advertised %q: %v", mgr.Addr(), err)
	}
	_ = conn.Close()
}

func TestResolveTCPAdvertiseUsesBoundPort(t *testing.T) {
	stubC7Addresses(t, "10.0.0.1", "10.0.0.2")
	bound := &net.TCPAddr{IP: net.IPv4zero, Port: 45678}
	got, err := resolveTCPAdvertise("auto-c7", bound)
	if err != nil {
		t.Fatal(err)
	}
	want := "10.0.0.1:45678;10.0.0.2:45678"
	if got != want {
		t.Fatalf("auto-c7 advertise = %q, want %q", got, want)
	}

	got, err = resolveTCPAdvertise("192.168.1.50:13913", bound)
	if err != nil || got != "192.168.1.50:13913" {
		t.Fatalf("explicit advertise = %q (err %v), want unchanged", got, err)
	}
}

func TestResolveRDMAAdvertiseRewritesUnspecifiedHost(t *testing.T) {
	cases := []struct {
		name        string
		boundRDMA   string
		rdmaAdv     string
		tcpAdv      string
		tcpResolved string
		want        string
	}{
		{
			name:        "single node 0.0.0.0",
			boundRDMA:   "0.0.0.0:58197",
			tcpResolved: "192.168.1.11:13913",
			want:        "192.168.1.11:58197",
		},
		{
			name:        "single node ipv6 unspecified",
			boundRDMA:   "[::]:41113",
			tcpResolved: "192.168.1.11:13913",
			want:        "192.168.1.11:41113",
		},
		{
			name:        "multi-rail preserves order",
			boundRDMA:   "0.0.0.0:58197",
			tcpResolved: "10.0.0.1:13913;10.0.0.2:13913",
			want:        "10.0.0.1:58197;10.0.0.2:58197",
		},
		{
			name:        "multi-rail deduplicates hosts",
			boundRDMA:   "0.0.0.0:58197",
			tcpResolved: "10.0.0.1:13913;10.0.0.1:13913;10.0.0.2:13913",
			want:        "10.0.0.1:58197;10.0.0.2:58197",
		},
		{
			name:        "explicit rdma advertise untouched",
			boundRDMA:   "0.0.0.0:40000",
			rdmaAdv:     "10.9.9.9:40000",
			tcpResolved: "192.168.1.11:13913",
			want:        "10.9.9.9:40000",
		},
		{
			name:        "explicit unspecified rdma advertise untouched",
			boundRDMA:   "0.0.0.0:58197",
			rdmaAdv:     "0.0.0.0:58197",
			tcpResolved: "192.168.1.11:13913",
			want:        "0.0.0.0:58197",
		},
		{
			name:        "unspecified tcp host left unchanged",
			boundRDMA:   "0.0.0.0:58197",
			tcpResolved: "0.0.0.0:13913",
			want:        "0.0.0.0:58197",
		},
		{
			name:        "already routable rdma advertised preserved",
			boundRDMA:   "192.168.1.11:58197",
			tcpResolved: "192.168.1.11:13913",
			want:        "192.168.1.11:58197",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveRDMAAdvertise(tc.boundRDMA, tc.rdmaAdv, tc.tcpAdv, tc.tcpResolved)
			if got != tc.want {
				t.Fatalf("resolveRDMAAdvertise = %q, want %q", got, tc.want)
			}
		})
	}
}

// auto-c7 must keep deriving RDMA endpoints from C7 interfaces using the
// real bound RDMA port, not the TCP advertise port.
func TestResolveRDMAAdvertiseAutoC7UsesRDMABoundPort(t *testing.T) {
	stubC7Addresses(t, "10.0.0.1", "10.0.0.2")
	got := resolveRDMAAdvertise("0.0.0.0:58197", "", "auto-c7", "10.0.0.1:13913;10.0.0.2:13913")
	want := "10.0.0.1:58197;10.0.0.2:58197"
	if got != want {
		t.Fatalf("auto-c7 RDMA advertise = %q, want %q", got, want)
	}
}
