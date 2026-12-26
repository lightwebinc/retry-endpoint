package config

import (
	"net"
	"testing"

	"github.com/lightwebinc/shard-common/shard"
)

func groupAddr(prefix uint16) net.IP {
	return shard.GroupAddr(prefix, shard.DefaultGroupID, shard.GroupBeacon)
}

// BRC-126 §Beacon Scopes and BRC-129 §Source Mode and Address Range put the
// 0xFFFD control groups on FF0X::B under SSM: FF05::B:FFFD at site scope,
// FF0E::B:FFFD at global scope, joined as (S,G).
func TestControlGroupPrefixes_SSMUsesFF0XB(t *testing.T) {
	for _, tc := range []struct {
		scope string
		want  uint16
		addr  string
	}{
		{"site", 0xFF05, "ff05::b:fffd"},
		{"global", 0xFF0E, "ff0e::b:fffd"},
	} {
		got, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", tc.scope)
		if err != nil {
			t.Fatalf("scope %s: %v", tc.scope, err)
		}
		if len(got) != 1 || got[0] != tc.want {
			t.Fatalf("scope %s under ssm: prefixes = %#04x, want [%#04x]", tc.scope, got, tc.want)
		}
		if ip := groupAddr(got[0]); !ip.Equal(net.ParseIP(tc.addr)) {
			t.Errorf("scope %s under ssm: group = %s, want %s", tc.scope, ip, tc.addr)
		}
	}
}

// ASM is unchanged in every compat mode: nothing to derive, so all four
// scope names keep the prefixes they always had.
func TestControlGroupPrefixes_ASMUnchanged(t *testing.T) {
	for scope, want := range Scopes {
		for _, compat := range ControlGroupCompatValues {
			got, err := ControlGroupPrefixes(compat, "asm", scope)
			if err != nil {
				t.Fatalf("compat %s scope %s: %v", compat, scope, err)
			}
			if len(got) != 1 || got[0] != want {
				t.Errorf("compat %s scope %s under asm: prefixes = %#04x, want [%#04x]",
					compat, scope, got, want)
			}
		}
	}
}

// "asm-only" never consults -source-mode.
func TestControlGroupPrefixes_ASMOnlyIgnoresSourceMode(t *testing.T) {
	got, err := ControlGroupPrefixes(ControlGroupASMOnly, "ssm", "site")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("asm-only under ssm: prefixes = %#04x, want [0xff05]", got)
	}
}

// "both" deduplicates: the scope-table and derived prefixes are the same
// FF0X::B prefix, so it yields one group.
func TestControlGroupPrefixes_BothIsOneGroup(t *testing.T) {
	got, err := ControlGroupPrefixes(ControlGroupBoth, "ssm", "site")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("both under ssm: prefixes = %#04x, want [0xff05]", got)
	}
}

// The default ("asm-only") advertises into FF05::B:FFFD at site scope.
func TestBeaconGroupPrefixes_DefaultIsSenderSafe(t *testing.T) {
	c := &Config{BeaconScope: "site", SourceMode: "ssm", ControlGroupCompat: ControlGroupASMOnly}
	got, err := c.BeaconGroupPrefixes()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("default prefixes = %#04x, want [0xff05]", got)
	}
}

func TestBeaconGroupPrefixes_DerivedSiteIsFF05(t *testing.T) {
	c := &Config{BeaconScope: "site", SourceMode: "ssm", ControlGroupCompat: ControlGroupDerived}
	got, err := c.BeaconGroupPrefixes()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 0xFF05 {
		t.Fatalf("derived prefixes = %#04x, want [0xFF05]", got)
	}
}

// -beacon-scope=all under ASM keeps its three groups, in scope order.
func TestBeaconGroupPrefixes_AllUnderASM(t *testing.T) {
	c := &Config{BeaconScope: "all", SourceMode: "asm", ControlGroupCompat: ControlGroupBoth}
	got, err := c.BeaconGroupPrefixes()
	if err != nil {
		t.Fatal(err)
	}
	want := []uint16{0xFF05, 0xFF08, 0xFF0E}
	if len(got) != len(want) {
		t.Fatalf("prefixes = %#04x, want %#04x", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("prefixes = %#04x, want %#04x", got, want)
		}
	}
}

// BRC-129 tables an SSM control group at site and global only, so
// "derived" with -beacon-scope=all (which covers org) fails at load with a
// message naming the fix.
func TestBeaconGroupPrefixes_AllUnderSSMIsRejectedByDerived(t *testing.T) {
	c := &Config{BeaconScope: "all", SourceMode: "ssm", ControlGroupCompat: ControlGroupDerived}
	if _, err := c.BeaconGroupPrefixes(); err == nil {
		t.Error("derived with beacon-scope=all under ssm: want error, got none")
	}
	// asm-only and both accept it.
	for _, compat := range []string{ControlGroupASMOnly, ControlGroupBoth} {
		c := &Config{BeaconScope: "all", SourceMode: "ssm", ControlGroupCompat: compat}
		if _, err := c.BeaconGroupPrefixes(); err != nil {
			t.Errorf("compat %s with beacon-scope=all under ssm: %v", compat, err)
		}
	}
}

// "both" with -beacon-scope=all yields the three FF0X::B groups once each.
func TestBeaconGroupPrefixes_BothAllUnderSSM(t *testing.T) {
	c := &Config{BeaconScope: "all", SourceMode: "ssm", ControlGroupCompat: ControlGroupBoth}
	got, err := c.BeaconGroupPrefixes()
	if err != nil {
		t.Fatal(err)
	}
	want := []uint16{0xFF05, 0xFF08, 0xFF0E}
	if len(got) != len(want) {
		t.Fatalf("prefixes = %#04x, want %#04x", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("prefixes = %#04x, want %#04x", got, want)
		}
	}
}

func TestControlGroupPrefixes_Invalid(t *testing.T) {
	if _, err := ControlGroupPrefixes("sometimes", "ssm", "site"); err == nil {
		t.Error("unknown compat mode: want error, got none")
	}
	if _, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", "nonsense"); err == nil {
		t.Error("unknown scope: want error, got none")
	}
	c := &Config{BeaconScope: "nonsense", SourceMode: "asm", ControlGroupCompat: ControlGroupASMOnly}
	if _, err := c.BeaconGroupPrefixes(); err == nil {
		t.Error("unknown beacon scope: want error, got none")
	}
}

// The derived prefix must come from the shared helper the data plane uses,
// not a second table.
func TestControlGroupPrefixes_MatchesSharedHelper(t *testing.T) {
	for scopeName, scope := range map[string]shard.Scope{
		"site":   shard.ScopeSite,
		"global": shard.ScopeGlobal,
	} {
		want, err := shard.Prefix(shard.SourceModeSSM, scope)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ControlGroupPrefixes(ControlGroupDerived, "ssm", scopeName)
		if err != nil {
			t.Fatal(err)
		}
		if got[0] != want {
			t.Errorf("scope %s: derived %#04x, shard.Prefix says %#04x", scopeName, got[0], want)
		}
	}
}
