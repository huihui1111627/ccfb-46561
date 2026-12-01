package store

import (
	"bytes"
	"errors"
	"testing"
)

func newTestPool(t *testing.T, caps []int64, cfg Config) *Pool {
	t.Helper()
	p, err := NewPool(cfg, caps)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	return p
}

func TestWriteReadRoundTripAndZeros(t *testing.T) {
	p := newTestPool(t, []int64{4 << 20}, Config{MaxOvercommit: 10, MetaCapacity: 1 << 20})
	v, err := p.CreateVolume(CreateVolumeReq{Name: "v", Claimed: 64 << 10, Unit: 4096})
	if err != nil {
		t.Fatal(err)
	}
	// Unwritten region reads as zero.
	got, err := p.ReadVolume(v.ID, 0, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, make([]byte, 64<<10)) {
		t.Fatal("unwritten volume must read as zeros")
	}
	payload := []byte("hello-block-store")
	if err := p.WriteVolume(v.ID, 100, payload); err != nil {
		t.Fatal(err)
	}
	got, err = p.ReadVolume(v.ID, 100, int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read mismatch: %q", got)
	}
	// Partial unit writes accumulate inside the same allocation unit.
	if err := p.WriteVolume(v.ID, 0, []byte("AAAA")); err != nil {
		t.Fatal(err)
	}
	if err := p.WriteVolume(v.ID, 4, []byte("BBBB")); err != nil {
		t.Fatal(err)
	}
	got, _ = p.ReadVolume(v.ID, 0, 8)
	if string(got) != "AAAABBBB" {
		t.Fatalf("partial writes did not accumulate: %q", got)
	}
	if lr := p.VerifyLedger(); !lr.OK {
		t.Fatalf("ledger: %s", lr.ProblemString())
	}
}

func TestOvercommitAdmissionCreateAndGrow(t *testing.T) {
	cfg := Config{MaxOvercommit: 2, MetaCapacity: 1 << 20, Seed: 2}
	p := newTestPool(t, []int64{100 << 10}, cfg) // 100 KiB raw -> ceiling 200 KiB
	v1, err := p.CreateVolume(CreateVolumeReq{Name: "a", Claimed: 120 << 10, Unit: 4096})
	if err != nil {
		t.Fatalf("first create should fit: %v", err)
	}
	_, err = p.CreateVolume(CreateVolumeReq{Name: "b", Claimed: 90 << 10, Unit: 4096})
	if !errors.Is(err, ErrOvercommit) {
		t.Fatalf("expected ErrOvercommit on create, got %v", err)
	}
	// Grow v1 beyond ceiling rejected; claim unchanged.
	_, err = p.ResizeVolume(v1.ID, 200<<10) // 120 -> 200 would make sum 200... ceiling 200: 200<=200 ok actually
	if err != nil {
		t.Fatalf("grow to exactly ceiling should pass: %v", err)
	}
	_, err = p.ResizeVolume(v1.ID, 201<<10)
	if !errors.Is(err, ErrOvercommit) {
		t.Fatalf("expected ErrOvercommit on grow, got %v", err)
	}
	view, _ := p.GetVolumeView(v1.ID)
	if view.Claimed != 200<<10 {
		t.Fatalf("rejected grow must not change claim, got %d", view.Claimed)
	}
}

func TestDeleteGradualReclaimAccounting(t *testing.T) {
	cfg := Config{MetaCapacity: 1 << 20, Seed: 3, ReclaimBatch: 4}
	p := newTestPool(t, []int64{64 << 20}, cfg)
	v, err := p.CreateVolume(CreateVolumeReq{Name: "del", Claimed: 128 << 10, Unit: 4096})
	if err != nil {
		t.Fatal(err)
	}
	// Allocate 8 units at distinct offsets.
	for k := 0; k < 8; k++ {
		if err := p.WriteVolume(v.ID, int64(k)*4096, bytes.Repeat([]byte{byte(k)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	usedBefore := p.Snapshot().Pool.Used
	job, err := p.DeleteVolume(v.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.TotalUnits != 8 {
		t.Fatalf("job units = %d want 8", job.TotalUnits)
	}
	if p.Snapshot().Pool.Used != usedBefore {
		t.Fatal("delete must not change used space immediately")
	}
	// First batch releases 4.
	n, done := p.ReclaimStep(4)
	if n != 4 || done {
		t.Fatalf("first batch n=%d done=%v", n, done)
	}
	if lr := p.VerifyLedger(); !lr.OK {
		t.Fatalf("ledger after batch: %s", lr.ProblemString())
	}
	// Mid-release reads of remaining units still correct via a surviving...
	// (the deleted volume is detached block-by-block; just finish and check).
	p.ReclaimAll()
	if _, err := p.GetVolumeView(v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("volume should be gone after reclaim, err=%v", err)
	}
	lr := p.VerifyLedger()
	if !lr.OK {
		t.Fatalf("ledger after reclaim: %s", lr.ProblemString())
	}
	if lr.DataBytesByVolumes != 0 {
		t.Fatalf("all data should be released, got %d", lr.DataBytesByVolumes)
	}
}

func TestGuaranteedVolumeRejectsWhenPoolCannotBackClaim(t *testing.T) {
	cfg := Config{MaxOvercommit: 10, SpareDisks: 0, MetaCapacity: 1 << 20, Seed: 4}
	p := newTestPool(t, []int64{8 << 20, 8 << 20}, cfg)
	g, err := p.CreateVolume(CreateVolumeReq{Name: "g", Claimed: 8 << 20, Unit: 4096, Guaranteed: true})
	if err != nil {
		t.Fatal(err)
	}
	h, err := p.CreateVolume(CreateVolumeReq{Name: "h", Claimed: 12 << 20, Unit: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.WriteVolume(g.ID, 0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := p.WriteVolume(h.ID, 0, make([]byte, 12<<20)); err != nil {
		t.Fatalf("hog fill should fit: %v", err)
	}
	err = p.WriteVolume(g.ID, 4096, make([]byte, 4096))
	if !errors.Is(err, ErrGuaranteeDenied) {
		t.Fatalf("expected ErrGuaranteeDenied, got %v", err)
	}
}

func TestProportionalAllocationSpreadsAcrossDisks(t *testing.T) {
	cfg := Config{MaxOvercommit: 100, MetaCapacity: 16 << 20, Seed: 123}
	p := newTestPool(t, []int64{100 * 4096, 300 * 4096}, cfg)
	v, err := p.CreateVolume(CreateVolumeReq{Name: "spread", Claimed: 2000 * 4096, Unit: 4096})
	if err != nil {
		t.Fatal(err)
	}
	for k := 0; k < 300; k++ {
		if err := p.WriteVolume(v.ID, int64(k)*4096, make([]byte, 4096)); err != nil {
			t.Fatalf("write %d: %v", k, err)
		}
	}
	lr := p.VerifyLedger()
	if !lr.OK {
		t.Fatal(lr.ProblemString())
	}
	d1, d2 := lr.DiskDataRecords["disk-1"], lr.DiskDataRecords["disk-2"]
	share := float64(d1) / float64(d1+d2)
	if share < 0.15 || share > 0.35 {
		t.Fatalf("disk-1 share %.2f outside proportional tolerance (d1=%d d2=%d)", share, d1, d2)
	}
}
