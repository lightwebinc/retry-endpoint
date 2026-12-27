package beacon

import (
	"net"
	"syscall"
	"testing"
)

// The beacon destination port follows Config.Port, and falls back to the
// BRC-126 default when unset.
func TestBeaconPort(t *testing.T) {
	for _, tc := range []struct{ in, want int }{{0, DefaultPort}, {9400, 9400}} {
		s := New(Config{Scope: 0x05, GroupID: 0x000B, GroupPrefixes: []uint16{0xFF05}, Port: tc.in})
		groups := s.beaconGroups()
		if len(groups) != 1 || groups[0].Port != tc.want {
			t.Fatalf("Port %d: got %v, want port %d", tc.in, groups, tc.want)
		}
	}
}

// setHopLimit writes IPV6_MULTICAST_HOPS on the socket.
func TestSetHopLimit(t *testing.T) {
	conn, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := setHopLimit(conn, 8); err != nil {
		t.Fatal(err)
	}
	rc, err := conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var got int
	var gerr error
	if err := rc.Control(func(fd uintptr) {
		got, gerr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_MULTICAST_HOPS)
	}); err != nil || gerr != nil {
		t.Fatal(err, gerr)
	}
	if got != 8 {
		t.Fatalf("hop limit %d, want 8", got)
	}
}
