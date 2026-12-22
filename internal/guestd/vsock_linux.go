//go:build linux

package guestd

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// DialVsock connects to an AF_VSOCK listener (e.g. guestd inside a Firecracker
// guest) from a Linux host.
func DialVsock(cid, port uint32) (*Client, error) {
	fd, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM, 0)
	if err != nil {
		return nil, fmt.Errorf("guestd: vsock socket: %w", err)
	}
	if err := unix.Connect(fd, &unix.SockaddrVM{CID: cid, Port: port}); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("guestd: vsock connect %d:%d: %w", cid, port, err)
	}
	return NewClient(os.NewFile(uintptr(fd), "guestd-vsock")), nil
}
