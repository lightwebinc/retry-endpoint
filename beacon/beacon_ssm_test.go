package beacon

import (
	"net"
	"testing"
)

// The resolved prefix is the group the endpoint writes to. Under SSM at
// site scope BRC-129 puts the 0xFFFD control group at FF05::B:FFFD, joined
// as (S,G) by listeners.
func TestBeaconGroups_SSMPrefixIsAdvertisedInto(t *testing.T) {
	cfg := testConfig()
	cfg.Scope = 0x05
	cfg.GroupPrefixes = []uint16{0xFF05}
	s := New(cfg)

	groups := s.beaconGroups()
	if len(groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(groups))
	}
	want := net.ParseIP("ff05::b:fffd")
	if !groups[0].IP.Equal(want) {
		t.Errorf("beacon destination = %s, want %s", groups[0].IP, want)
	}
	if groups[0].Port != 9300 {
		t.Errorf("beacon port = %d, want 9300", groups[0].Port)
	}
}

// Each resolved prefix yields one destination group, in order.
func TestBeaconGroups_OneGroupPerPrefix(t *testing.T) {
	cfg := testConfig()
	cfg.Scope = 0x05
	cfg.GroupPrefixes = []uint16{0xFF05, 0xFF0E}
	s := New(cfg)

	groups := s.beaconGroups()
	if len(groups) != 2 {
		t.Fatalf("groups = %d, want 2", len(groups))
	}
	for i, want := range []string{"ff05::b:fffd", "ff0e::b:fffd"} {
		if !groups[i].IP.Equal(net.ParseIP(want)) {
			t.Errorf("group %d = %s, want %s", i, groups[i].IP, want)
		}
	}
}

// The ADVERT scope byte is the scope, not the source mode: byte 7 of the
// datagram stays the scope under SSM, or listeners would mis-file the
// endpoint's scope.
func TestBeaconGroups_SSMKeepsADVERTScopeByte(t *testing.T) {
	cfg := testConfig()
	cfg.Scope = 0x05
	cfg.GroupPrefixes = []uint16{0xFF05}
	s := New(cfg)

	buf := s.buildADVERT()
	if buf[7] != 0x05 {
		t.Errorf("ADVERT scope byte = 0x%02X, want 0x05", buf[7])
	}
}

// An un-updated caller that sets no GroupPrefixes keeps the exact pre-fix
// wire rather than silently changing group.
func TestBeaconGroups_FallbackIsTheLegacyASMSet(t *testing.T) {
	cfg := testConfig()
	cfg.Scope = 0xFF
	s := New(cfg)

	groups := s.beaconGroups()
	if len(groups) != 3 {
		t.Fatalf("groups = %d, want 3", len(groups))
	}
	for i, want := range []byte{0x05, 0x08, 0x0E} {
		if groups[i].IP[0] != 0xFF || groups[i].IP[1] != want {
			t.Errorf("group %d prefix = %02X%02X, want FF%02X",
				i, groups[i].IP[0], groups[i].IP[1], want)
		}
	}
}
