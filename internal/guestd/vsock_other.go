//go:build !linux

package guestd

import "fmt"

// DialVsock is unavailable on non-Linux hosts.
func DialVsock(cid, port uint32) (*Client, error) {
	return nil, fmt.Errorf("guestd: vsock dial not supported on this platform")
}
