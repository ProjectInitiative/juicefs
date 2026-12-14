package gcache

import (
	"fmt"
	"net"
	"os"
	"os/exec"
)

// ErrRdmaUnsupported is returned when the build lacks the rsockets backend
// (build without the `rdma` tag or without rdma-core userland).
var ErrRdmaUnsupported = fmt.Errorf("rdma transport not compiled in (build with -tags rdma)")

// rdmaAvailable checks rsocket tooling presence (rdma-core userland or
// /sys/class/infiniband).
func rdmaAvailable() error {
	if _, err := net.InterfaceByName("lo"); err != nil {
		return fmt.Errorf("no network interfaces (impossible)")
	}
	if _, err := exec.LookPath("ibv_devices"); err != nil {
		if _, err2 := exec.LookPath("rdma"); err2 != nil {
			entries, derr := osReadDir("/sys/class/infiniband")
			if derr != nil || len(entries) == 0 {
				return fmt.Errorf("rdma userland (rdma-core/ibverbs) not found: %w", err)
			}
		}
	}
	return nil
}

func osReadDir(path string) ([]string, error) {
	f, err := openDir(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.Readdirnames(-1)
}

func openDir(path string) (*os.File, error) { return os.Open(path) }
