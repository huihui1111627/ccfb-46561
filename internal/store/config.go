// Package store implements a simulated block storage pool with thin-provisioned
// volumes, configurable allocation units, overcommit admission control,
// proportional multi-disk allocation, auto-expansion from spare disks,
// background space reclamation and pool/metadata alarms.
//
// All capacity accounting is exact byte/record bookkeeping; every data extent
// keeps an in-memory backing buffer so reads return exactly the bytes written.
package store

import (
	"errors"
	"fmt"
)

// AllowedUnits is the set of selectable allocation units (bytes). Larger units
// reduce ledger/management overhead; smaller units reduce internal fragmentation.
var AllowedUnits = []int64{512, 1024, 4096, 16384, 65536, 262144, 1048576}

// IsAllowedUnit reports whether u is a selectable allocation unit.
func IsAllowedUnit(u int64) bool {
	for _, x := range AllowedUnits {
		if x == u {
			return true
		}
	}
	return false
}

// Sentinel errors; callers use errors.Is.
var (
	ErrOvercommit      = errors.New("overcommit ratio limit exceeded")
	ErrNotFound        = errors.New("volume or resource not found")
	ErrBadRequest      = errors.New("invalid request")
	ErrBadUnit         = errors.New("unsupported allocation unit")
	ErrRange           = errors.New("write/read range outside volume claimed size")
	ErrPoolFull        = errors.New("storage pool has no usable space")
	ErrMetaFull        = errors.New("pool accounting space is full")
	ErrGuaranteeDenied = errors.New("guaranteed volume admission check failed")
	ErrShrinkUnsafe    = errors.New("shrink would truncate allocated blocks")
	ErrNameExists      = errors.New("volume name already exists")
	ErrSimBusy         = errors.New("selftest already running")
)

// Config is the tunable policy of a Pool.
type Config struct {
	// MaxOvercommit caps sum(claimed sizes) / raw pool capacity.
	MaxOvercommit float64 `json:"maxOvercommit"`
	// HighWatermark is the used/capacity ratio that triggers auto-expansion.
	HighWatermark float64 `json:"highWatermark"`
	// MetaHighWater is the meta-used/meta-capacity warning threshold.
	MetaHighWater float64 `json:"metaHighWater"`
	// ExpandRatio: each auto-expansion adds a disk of ExpandRatio*currentCapacity.
	ExpandRatio float64 `json:"expandRatio"`
	// SpareDisks is the number of spare disks still on the shelf.
	SpareDisks int `json:"spareDisks"`
	// MetaCapacity is the quota (bytes) for pool accounting records.
	MetaCapacity int64 `json:"metaCapacity"`
	// MetaRecordBytes is the accounting footprint charged per data extent.
	MetaRecordBytes int64 `json:"metaRecordBytes"`
	// VolumeMetaBytes is the accounting footprint charged per volume directory entry.
	VolumeMetaBytes int64 `json:"volumeMetaBytes"`
	// ReclaimBatch is the default number of extents released per ReclaimStep call.
	ReclaimBatch int `json:"reclaimBatch"`
	// Seed drives the proportional disk allocator (deterministic reproduction).
	Seed int64 `json:"seed"`
	// AlarmHysteresis prevents alarm flapping.
	AlarmHysteresis float64 `json:"alarmHysteresis"`
}

// DefaultConfig returns production-ish defaults (scale is simulation-sized).
func DefaultConfig() Config {
	return Config{
		MaxOvercommit:   3.0,
		HighWatermark:   0.80,
		MetaHighWater:   0.85,
		ExpandRatio:     0.25,
		SpareDisks:      4,
		MetaCapacity:    64 << 20,
		MetaRecordBytes: 64,
		VolumeMetaBytes: 256,
		ReclaimBatch:    32,
		Seed:            42,
		AlarmHysteresis: 0.05,
	}
}

// ApplyPatch returns a copy of c with the non-zero/valid fields of patch set.
// Pointer fields let the API distinguish "not provided" from "set to zero".
func (c Config) ApplyPatch(p Patch) Config {
	out := c
	if p.MaxOvercommit != nil && *p.MaxOvercommit > 0 {
		out.MaxOvercommit = *p.MaxOvercommit
	}
	if p.HighWatermark != nil && *p.HighWatermark > 0 && *p.HighWatermark < 1 {
		out.HighWatermark = *p.HighWatermark
	}
	if p.MetaHighWater != nil && *p.MetaHighWater > 0 && *p.MetaHighWater < 1 {
		out.MetaHighWater = *p.MetaHighWater
	}
	if p.ExpandRatio != nil && *p.ExpandRatio > 0 && *p.ExpandRatio < 10 {
		out.ExpandRatio = *p.ExpandRatio
	}
	if p.SpareDisks != nil && *p.SpareDisks >= 0 {
		out.SpareDisks = *p.SpareDisks
	}
	if p.MetaCapacity != nil && *p.MetaCapacity > 0 {
		out.MetaCapacity = *p.MetaCapacity
	}
	if p.ReclaimBatch != nil && *p.ReclaimBatch > 0 {
		out.ReclaimBatch = *p.ReclaimBatch
	}
	return out
}

// Patch is the runtime-config update payload.
type Patch struct {
	MaxOvercommit *float64 `json:"maxOvercommit,omitempty"`
	HighWatermark *float64 `json:"highWatermark,omitempty"`
	MetaHighWater *float64 `json:"metaHighWater,omitempty"`
	ExpandRatio   *float64 `json:"expandRatio,omitempty"`
	SpareDisks    *int     `json:"spareDisks,omitempty"`
	MetaCapacity  *int64   `json:"metaCapacity,omitempty"`
	ReclaimBatch  *int     `json:"reclaimBatch,omitempty"`
}

func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }

func wrap(sentinel error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", sentinel, fmt.Sprintf(format, args...))
}

// HumanBytes formats a byte count with binary units for the UI/logs.
func HumanBytes(b int64) string {
	if b < 0 {
		return fmt.Sprintf("-%s", HumanBytes(-b))
	}
	const (
		KiB = 1 << 10
		MiB = 1 << 20
		GiB = 1 << 30
		TiB = 1 << 40
	)
	switch {
	case b >= TiB:
		return fmt.Sprintf("%.2f TiB", float64(b)/TiB)
	case b >= GiB:
		return fmt.Sprintf("%.2f GiB", float64(b)/GiB)
	case b >= MiB:
		return fmt.Sprintf("%.2f MiB", float64(b)/MiB)
	case b >= KiB:
		return fmt.Sprintf("%.2f KiB", float64(b)/KiB)
	default:
		return fmt.Sprintf("%d B", b)
	}
}
