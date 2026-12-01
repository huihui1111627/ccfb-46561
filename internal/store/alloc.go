package store

import (
	"fmt"
	"time"
)

// pickDiskLocked chooses a disk for a charge of `need` bytes.
//
// Feature 4: new space is spread in proportion to each disk's CURRENT free
// space. Weights are free bytes, so a disk with 100 units free receives ~1/4
// of allocations while a disk with 300 free receives ~3/4. Because a chosen
// disk's weight shrinks as it fills, all disks approach full together instead
// of one disk filling while another sits idle. The injected seeded RNG makes
// the spread reproducible. Only disks with at least `need` free are eligible.
func (p *Pool) pickDiskLocked(need int64) *Disk {
	var eligible []*Disk
	var totalWeight int64
	for _, d := range p.disks {
		if d.Free() >= need {
			eligible = append(eligible, d)
			totalWeight += d.Free()
		}
	}
	if len(eligible) == 0 || totalWeight <= 0 {
		return nil
	}
	r := p.rng.Int63n(totalWeight)
	var acc int64
	for _, d := range eligible {
		acc += d.Free()
		if r < acc {
			return d
		}
	}
	return eligible[len(eligible)-1]
}

// allocDataRecLocked creates one live data extent record and charges the disk.
// The caller holds p.mu.
func (p *Pool) allocDataRecLocked(v *Volume, unit int64) (*Rec, error) {
	au := v.Unit
	if p.metaUsedLocked()+p.cfg.MetaRecordBytes > p.cfg.MetaCapacity {
		return nil, wrap(ErrMetaFull, "记账配额已满: 已用 %s / %s",
			HumanBytes(p.metaUsedLocked()), HumanBytes(p.cfg.MetaCapacity))
	}
	charge := au + p.cfg.MetaRecordBytes
	disk := p.pickDiskLocked(charge)
	if disk == nil {
		return nil, wrap(ErrPoolFull, "没有剩余空间 >= %s 的盘 (池可用 %s)",
			HumanBytes(charge), HumanBytes(p.freeLocked()))
	}
	p.nextRec++
	rec := &Rec{
		ID:        p.nextRec,
		Kind:      RecData,
		State:     RecLive,
		VolumeID:  v.ID,
		Unit:      unit,
		DiskID:    disk.ID,
		DataBytes: au,
		MetaBytes: p.cfg.MetaRecordBytes,
		Bytes:     charge,
		data:      make([]byte, au),
	}
	p.recs[rec.ID] = rec
	disk.Used += rec.Bytes
	return rec, nil
}

// removeRecLocked drops a record and returns its charge to its disk. Used for
// rollback of a failed write and for completed reclaim batches.
func (p *Pool) removeRecLocked(r *Rec) {
	if d, ok := p.disksByID[r.DiskID]; ok {
		d.Used -= r.Bytes
		if d.Used < 0 {
			d.Used = 0
		}
	}
	delete(p.recs, r.ID)
}

// ExpandInfo describes one auto-expansion.
type ExpandInfo struct {
	DiskID         string `json:"diskId"`
	AddedBytes     int64  `json:"addedBytes"`
	CapacityBefore int64  `json:"capacityBefore"`
	CapacityAfter  int64  `json:"capacityAfter"`
	SparesLeft     int    `json:"sparesLeft"`
}

// CheckAutoExpand evaluates the high-water mark and adds spare disks as
// configured. It is safe to call from HTTP handlers and the simulation tick.
func (p *Pool) CheckAutoExpand() []ExpandInfo {
	p.mu.Lock()
	defer p.mu.Unlock()
	exps := p.checkAutoExpandLocked()
	p.evaluateAlarmsLocked()
	return exps
}

// checkAutoExpandLocked loops while usage is at/above the watermark and spare
// disks remain. Each new disk's size is ExpandRatio * current capacity
// (feature 3: "每次扩多少按比例配置"). When spares are exhausted the alarm
// engine raises the critical spare-exhausted alarm instead of expanding.
func (p *Pool) checkAutoExpandLocked() []ExpandInfo {
	var exps []ExpandInfo
	for p.usageRatioLocked() >= p.cfg.HighWatermark {
		if p.sparesLeft <= 0 {
			break
		}
		before := p.capacityLocked()
		added := int64(float64(before) * p.cfg.ExpandRatio)
		if added < 1 {
			added = 1
		}
		p.sparesLeft--
		p.expansions++
		d := &Disk{
			ID:      fmt.Sprintf("disk-%d", len(p.disks)+1),
			Cap:     added,
			Used:    0,
			AddedAt: time.Now().UnixMilli(),
		}
		p.disks = append(p.disks, d)
		p.disksByID[d.ID] = d
		after := p.capacityLocked()
		info := ExpandInfo{
			DiskID: d.ID, AddedBytes: added, CapacityBefore: before,
			CapacityAfter: after, SparesLeft: p.sparesLeft,
		}
		exps = append(exps, info)
		p.addEventLocked("pool_expand", LevelInfo,
			fmt.Sprintf("用量超过 %.0f%% 阈值, 自动从备用盘扩容: 新增 %s (%s), 池容量 %s -> %s; 剩余备用盘 %d 块",
				p.cfg.HighWatermark*100, d.ID, HumanBytes(added), HumanBytes(before), HumanBytes(after), p.sparesLeft),
			map[string]any{
				"diskId": d.ID, "addedBytes": added, "before": before, "after": after,
				"sparesLeft": p.sparesLeft, "expandRatio": p.cfg.ExpandRatio,
			})
	}
	return exps
}
