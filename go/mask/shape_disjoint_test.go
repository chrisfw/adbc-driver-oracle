package mask

import (
	"strings"
	"testing"
)

// A disjoint mask (CIS numbers) never gives a value in use: the values in use
// go to the band at the top of the range, and the whole range stays one
// permutation (orphans in the band, the free zone and below included).
func TestIdentifierDisjoint(t *testing.T) {
	const lo, top = 10_000_000, 10_060_000
	var occupied []uint64
	inUse := map[uint64]bool{}
	for v := uint64(lo); v < top; v++ {
		if v != lo && v%7 == 3 {
			continue // a few gaps, as deleted records leave
		}
		occupied = append(occupied, v)
		inUse[v] = true
	}
	spec := IdentifierSpec{Family: "cis", Width: 8, Frontiers: []uint64{top}, Disjoint: true}
	id, err := NewIdentifier(testKey, "anh", spec, occupied)
	if err != nil {
		t.Fatal(err)
	}
	blo, btop, bstart, bend, ok := id.Band()
	if !ok || blo != lo || btop != top || bstart != 100_000_000-(top-lo) || bend != 100_000_000 {
		t.Fatalf("band %d %d %d %d %v", blo, btop, bstart, bend, ok)
	}
	seen := map[uint64]uint64{}
	check := func(v uint64, want Outcome) {
		m, out := id.Mask(v)
		if out != want {
			t.Fatalf("%d: outcome %d, want %d", v, out, want)
		}
		if prev, dup := seen[m]; dup && prev != v {
			t.Fatalf("%d and %d both mask to %d", prev, v, m)
		}
		seen[m] = v
		if m2, _ := id.Mask(v); m2 != m {
			t.Fatalf("%d: not stable (%d, %d)", v, m, m2)
		}
	}
	for v := range inUse {
		check(v, Masked)
		if m, _ := id.Mask(v); m < bstart || inUse[m] {
			t.Fatalf("%d masks to %d: in use or below the band", v, m)
		}
	}
	check(lo+3, Masked) // a gap in the span (not a free zone) goes to the band too
	// Orphans: the free zone, the band, below the span.
	for _, v := range []uint64{top, top + 1, 50_000_000, bstart - 1, bstart, 99_999_999, 1, lo - 1} {
		check(v, InFree)
	}
	if m, _ := id.Mask(top); m < top || m >= bstart {
		t.Errorf("a free value left the free zone: %d", m)
	}
	if m, _ := id.Mask(lo - 1); m >= lo {
		t.Errorf("a value below the span left its zone: %d", m)
	}
	// Without Disjoint the values in use stay among themselves.
	spec.Disjoint = false
	plain, _ := NewIdentifier(testKey, "anh", spec, occupied)
	if m, _ := plain.Mask(lo + 1); m >= top {
		t.Errorf("plain mask left the span: %d", m)
	}

	// Refused: no room above, a value in use at the top, blocks.
	for _, c := range []struct {
		spec     IdentifierSpec
		occupied []uint64
		why      string
	}{
		{IdentifierSpec{Family: "cis", Width: 8, Frontiers: []uint64{60_000_000}, Disjoint: true}, []uint64{10_000_000, 59_999_999}, "holds twice their span"},
		{IdentifierSpec{Family: "acct", Width: 9, Block: 10000, Disjoint: true}, []uint64{123}, "cannot keep blocks"},
	} {
		if _, err := NewIdentifier(testKey, "anh", c.spec, c.occupied); err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("%+v: err %v, want %q", c.spec, err, c.why)
		}
	}
	// Sentinel numbers in use at the top of the range (anh, 2026-12-07): the
	// band goes at the top of the free zone below them; they mask as before.
	sent := append(append([]uint64(nil), occupied...), 99_999_990, 99_999_999)
	sid, err := NewIdentifier(testKey, "anh", IdentifierSpec{Family: "cis", Width: 8, Frontiers: []uint64{top}, Disjoint: true}, sent)
	if err != nil {
		t.Fatal(err)
	}
	_, _, sstart, send, ok := sid.Band()
	if !ok || send != 99_999_990 || sstart != send-(top-lo) {
		t.Fatalf("sentinel band %d %d %v", sstart, send, ok)
	}
	smasked := map[uint64]bool{}
	for v := range inUse {
		m, _ := sid.Mask(v)
		if m < sstart || m >= send || smasked[m] {
			t.Fatalf("%d masks to %d", v, m)
		}
		smasked[m] = true
	}
	for _, v := range []uint64{99_999_990, 99_999_999} {
		if m, _ := sid.Mask(v); m < send {
			t.Errorf("sentinel %d left the values above the band: %d", v, m)
		}
	}

	// From zones (the bridge's path), the same band.
	zid, err := NewIdentifierZones(testKey, "anh", IdentifierSpec{Family: "cis", Width: 8, Disjoint: true}, id.FreeZones())
	if err != nil {
		t.Fatal(err)
	}
	if a, _ := id.Mask(lo + 1); func() uint64 { b, _ := zid.Mask(lo + 1); return b }() != a {
		t.Error("zones and values give different masks")
	}
}
