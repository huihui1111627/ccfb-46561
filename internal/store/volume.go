package store

import (
	"fmt"
	"time"
)

// Volume is a thin-provisioned logical block volume. Claimed is the size the
// system sees; physical space is consumed one allocation unit at a time.
type Volume struct {
	ID         string
	Name       string
	System     string
	Unit       int64  // allocation unit (bytes)
	Claimed    int64  // claimed logical size (bytes)
	Guaranteed bool   // pre-write full-claim admission check
	Active     bool   // false once deletion has been requested
	Status     string // "active" | "deleting"
	CreatedAt  int64

	blocks    map[int64]*Rec // logical unit index -> live data record
	usedUnits int64
	metaRec   *Rec // volume directory accounting record
}

// PhysCapacity is the physical footprint if the whole claim is written,
// rounded up to whole allocation units.
func (v *Volume) PhysCapacity() int64 { return ceilDiv(v.Claimed, v.Unit) * v.Unit }

// UsedBytes is the data space currently held by allocated units.
func (v *Volume) UsedBytes() int64 { return v.usedUnits * v.Unit }

// CreateVolumeReq is a create-volume request.
type CreateVolumeReq struct {
	Name       string `json:"name"`
	System     string `json:"system"`
	Claimed    int64  `json:"claimed"` // bytes
	Unit       int64  `json:"unit"`    // bytes
	Guaranteed bool   `json:"guaranteed"`
}

// CreateVolume creates a thin volume after overcommit and accounting checks.
func (p *Pool) CreateVolume(req CreateVolumeReq) (*VolumeView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if req.Name == "" {
		return nil, wrap(ErrBadRequest, "卷名称不能为空")
	}
	if req.Claimed <= 0 {
		return nil, wrap(ErrBadRequest, "声称容量必须大于 0")
	}
	if !IsAllowedUnit(req.Unit) {
		return nil, wrap(ErrBadUnit, "分配单位 %d 不受支持, 可选: %v", req.Unit, AllowedUnits)
	}
	for _, v := range p.volumes {
		if v.Name == req.Name {
			return nil, wrap(ErrNameExists, "卷名 %q 已存在", req.Name)
		}
	}

	// Feature 1: overcommit cap admission on create.
	ceiling := int64(float64(p.capacityLocked()) * p.cfg.MaxOvercommit)
	current := p.overcommitClaimedLocked()
	if current+req.Claimed > ceiling {
		msg := fmt.Sprintf("新建卷被拒绝: 所有卷声称之和 %s + 新卷 %s = %s, 超过超配上限 %s (池容量 %s × %.2fx)",
			HumanBytes(current), HumanBytes(req.Claimed), HumanBytes(current+req.Claimed),
			HumanBytes(ceiling), HumanBytes(p.capacityLocked()), p.cfg.MaxOvercommit)
		p.addEventLocked("volume_reject", LevelWarn, msg, map[string]any{
			"reason": "overcommit", "currentClaimed": current, "requested": req.Claimed,
			"ceiling": ceiling, "maxOvercommit": p.cfg.MaxOvercommit,
		})
		p.evaluateAlarmsLocked()
		return nil, wrap(ErrOvercommit, "%s", msg)
	}

	// Feature 7: volume directory accounting must fit the meta quota.
	if p.metaUsedLocked()+p.cfg.VolumeMetaBytes > p.cfg.MetaCapacity {
		msg := fmt.Sprintf("新建卷被拒绝: 记账空间不足 (已用 %s / 配额 %s)",
			HumanBytes(p.metaUsedLocked()), HumanBytes(p.cfg.MetaCapacity))
		p.addEventLocked("volume_reject", LevelCritical, msg, map[string]any{"reason": "meta-full"})
		p.evaluateAlarmsLocked()
		return nil, wrap(ErrMetaFull, "%s", msg)
	}

	// Directory record itself occupies disk space via the proportional allocator.
	metaDisk := p.pickDiskLocked(p.cfg.VolumeMetaBytes)
	if metaDisk == nil {
		return nil, wrap(ErrPoolFull, "没有任何盘能容纳卷记账记录")
	}
	p.nextRec++
	metaRec := &Rec{
		ID: p.nextRec, Kind: RecVolumeMeta, State: RecLive,
		VolumeID: "", Unit: -1, DiskID: metaDisk.ID,
		DataBytes: 0, MetaBytes: p.cfg.VolumeMetaBytes, Bytes: p.cfg.VolumeMetaBytes,
	}
	// VolumeID is assigned after the id is known; set below.
	metaDisk.Used += metaRec.Bytes
	p.recs[metaRec.ID] = metaRec

	p.nextVol++
	id := fmt.Sprintf("vol-%04d", p.nextVol)
	metaRec.VolumeID = id

	v := &Volume{
		ID: id, Name: req.Name, System: req.System, Unit: req.Unit,
		Claimed: req.Claimed, Guaranteed: req.Guaranteed,
		Active: true, Status: "active", CreatedAt: time.Now().UnixMilli(),
		blocks: map[int64]*Rec{}, metaRec: metaRec,
	}
	p.volumes[id] = v

	guar := ""
	if v.Guaranteed {
		guar = ", 全量保障模式(写前校验整卷声称空间)"
	}
	p.addEventLocked("volume_create", LevelInfo,
		fmt.Sprintf("创建卷 %q (%s): 声称 %s, 分配单位 %s%s",
			v.Name, v.System, HumanBytes(v.Claimed), HumanBytes(v.Unit), guar),
		map[string]any{"volumeId": id, "claimed": v.Claimed, "unit": v.Unit, "guaranteed": v.Guaranteed})
	p.evaluateAlarmsLocked()
	p.sampleLocked()
	return p.volumeViewLocked(v), nil
}

// GetVolumeView returns one volume's view.
func (p *Pool) GetVolumeView(id string) (*VolumeView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.volumes[id]
	if !ok {
		return nil, wrap(ErrNotFound, "卷 %s 不存在", id)
	}
	return p.volumeViewLocked(v), nil
}

func (p *Pool) volumeViewLocked(v *Volume) *VolumeView {
	return &VolumeView{
		ID: v.ID, Name: v.Name, System: v.System, Unit: v.Unit,
		Claimed: v.Claimed, Used: v.UsedBytes(), UsedUnits: v.usedUnits,
		PhysCap: v.PhysCapacity(), Guaranteed: v.Guaranteed, Active: v.Active,
		Status: v.Status, CreatedAt: v.CreatedAt,
		Utilization: float64(v.UsedBytes()) / float64(v.Claimed),
		Trend:       append([]VolSample(nil), p.volSamples[v.ID]...),
	}
}

// ResizeVolume grows or safely shrinks a volume. Grow is subject to the
// overcommit cap (feature 1).
func (p *Pool) ResizeVolume(id string, newClaimed int64) (*VolumeView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.volumes[id]
	if !ok || !v.Active {
		return nil, wrap(ErrNotFound, "卷 %s 不存在或正在删除", id)
	}
	if newClaimed <= 0 {
		return nil, wrap(ErrBadRequest, "新容量必须大于 0")
	}

	if newClaimed < v.Claimed {
		// Shrink is only allowed when no allocated block lies beyond the new end.
		var maxEnd int64
		for u := range v.blocks {
			if end := (u + 1) * v.Unit; end > maxEnd {
				maxEnd = end
			}
		}
		if newClaimed < maxEnd {
			return nil, wrap(ErrShrinkUnsafe,
				"缩小到 %s 会截断已分配到 %s 的块, 请先删除卷内数据或删除重建卷",
				HumanBytes(newClaimed), HumanBytes(maxEnd))
		}
		old := v.Claimed
		v.Claimed = newClaimed
		p.addEventLocked("volume_resize", LevelInfo,
			fmt.Sprintf("卷 %q 容量调小: %s -> %s", v.Name, HumanBytes(old), HumanBytes(newClaimed)),
			map[string]any{"volumeId": id, "old": old, "new": newClaimed})
		p.sampleLocked()
		return p.volumeViewLocked(v), nil
	}

	// Grow: overcommit admission against current pool capacity.
	ceiling := int64(float64(p.capacityLocked()) * p.cfg.MaxOvercommit)
	currentOther := p.overcommitClaimedLocked() - v.Claimed
	if currentOther+newClaimed > ceiling {
		msg := fmt.Sprintf("调大卷 %q 被拒绝: 其他卷声称 %s + 新容量 %s = %s, 超过超配上限 %s (池容量 %s × %.2fx)",
			v.Name, HumanBytes(currentOther), HumanBytes(newClaimed), HumanBytes(currentOther+newClaimed),
			HumanBytes(ceiling), HumanBytes(p.capacityLocked()), p.cfg.MaxOvercommit)
		p.addEventLocked("volume_reject", LevelWarn, msg, map[string]any{
			"reason": "overcommit-grow", "volumeId": id, "requested": newClaimed, "ceiling": ceiling,
		})
		p.evaluateAlarmsLocked()
		return nil, wrap(ErrOvercommit, "%s", msg)
	}

	old := v.Claimed
	v.Claimed = newClaimed
	p.addEventLocked("volume_resize", LevelInfo,
		fmt.Sprintf("卷 %q 容量调大: %s -> %s", v.Name, HumanBytes(old), HumanBytes(newClaimed)),
		map[string]any{"volumeId": id, "old": old, "new": newClaimed})
	p.evaluateAlarmsLocked()
	p.sampleLocked()
	return p.volumeViewLocked(v), nil
}

// WriteVolume writes payload at offset into the volume. All touched allocation
// units are allocated on demand. The write is admission-checked and atomic
// with respect to allocation rollback.
func (p *Pool) WriteVolume(id string, offset int64, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.volumes[id]
	if !ok {
		return wrap(ErrNotFound, "卷 %s 不存在", id)
	}
	if !v.Active {
		return wrap(ErrNotFound, "卷 %s 已在删除流程中", id)
	}
	n := int64(len(payload))
	if offset < 0 || n < 0 || offset+n > v.Claimed {
		return wrap(ErrRange, "写入区间 [%d, %d) 超出卷声称大小 %s", offset, offset+n, HumanBytes(v.Claimed))
	}
	if n == 0 {
		return nil
	}
	p.Writes++

	au := v.Unit
	firstU := offset / au
	lastU := (offset + n - 1) / au
	var missing []int64
	for u := firstU; u <= lastU; u++ {
		if v.blocks[u] == nil {
			missing = append(missing, u)
		}
	}

	// Feature 6: guaranteed volumes confirm before EVERY write that the pool
	// can still back the ENTIRE claimed physical size (current occupancy plus
	// the volume's unallocated units must fit in pool free space). The check
	// and the allocation run under the same lock, so no other allocation can
	// sneak in between. When the condition fails the write is rejected before
	// any state change — even an overwrite of an already-allocated unit, since
	// the policy is an admission gate for the whole volume's survivability.
	if v.Guaranteed {
		remainingPhys := v.PhysCapacity() - v.UsedBytes()
		if p.freeLocked() < remainingPhys {
			msg := fmt.Sprintf("保障卷 %q 写入被拒绝: 存储池剩余 %s 不足以支撑该卷剩余全部声称空间 %s (整卷物理需求 %s, 已占 %s)",
				v.Name, HumanBytes(p.freeLocked()), HumanBytes(remainingPhys),
				HumanBytes(v.PhysCapacity()), HumanBytes(v.UsedBytes()))
			p.addEventLocked("write_reject", LevelCritical, msg, map[string]any{
				"reason": "guarantee", "volumeId": id, "free": p.freeLocked(), "remaining": remainingPhys,
			})
			return wrap(ErrGuaranteeDenied, "%s", msg)
		}
	}

	// Feature 7: accounting quota preflight for every new extent record.
	metaNeed := int64(len(missing)) * p.cfg.MetaRecordBytes
	if metaNeed > p.cfg.MetaCapacity-p.metaUsedLocked() {
		msg := fmt.Sprintf("写入被拒绝: 记账空间不足, 本写需要 %s 记账, 记账配额剩余 %s",
			HumanBytes(metaNeed), HumanBytes(p.cfg.MetaCapacity-p.metaUsedLocked()))
		p.addEventLocked("write_reject", LevelCritical, msg, map[string]any{"reason": "meta-full", "volumeId": id})
		p.evaluateAlarmsLocked()
		return wrap(ErrMetaFull, "%s", msg)
	}

	// Allocate all missing units; roll back the whole write's allocations if
	// any unit cannot be placed (e.g. pool hard-full with no spares).
	created := make([]*Rec, 0, len(missing))
	for _, u := range missing {
		rec, err := p.allocDataRecLocked(v, u)
		if err != nil {
			for _, r := range created {
				p.removeRecLocked(r)
			}
			p.evaluateAlarmsLocked()
			return err
		}
		created = append(created, rec)
		// Feature 3: crossing the high-water mark grows the pool from spares
		// immediately, mid-write if needed.
		p.checkAutoExpandLocked()
	}

	// Commit mappings and copy bytes into the backing unit buffers.
	for i, u := range missing {
		v.blocks[u] = created[i]
	}
	v.usedUnits += int64(len(missing))
	p.copyPayloadLocked(v, offset, payload, firstU, lastU)

	p.evaluateAlarmsLocked()
	return nil
}

// copyPayloadLocked copies payload segments into the per-unit backing buffers.
func (p *Pool) copyPayloadLocked(v *Volume, offset int64, payload []byte, firstU, lastU int64) {
	au := v.Unit
	end := offset + int64(len(payload))
	for u := firstU; u <= lastU; u++ {
		rec := v.blocks[u]
		if rec == nil || rec.data == nil {
			continue
		}
		us := u * au
		ue := us + au
		s := max64(offset, us)
		e := min64(end, ue)
		if e <= s {
			continue
		}
		dst := rec.data[s-us : e-us]
		src := payload[s-offset : e-offset]
		copy(dst, src)
	}
}

// ReadVolume reads n bytes at offset; unwritten regions read as zero.
func (p *Pool) ReadVolume(id string, offset, n int64) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.volumes[id]
	if !ok {
		return nil, wrap(ErrNotFound, "卷 %s 不存在", id)
	}
	if offset < 0 || n < 0 || offset+n > v.Claimed {
		return nil, wrap(ErrRange, "读取区间 [%d, %d) 超出卷声称大小 %s", offset, offset+n, HumanBytes(v.Claimed))
	}
	out := make([]byte, n)
	if n == 0 {
		return out, nil
	}
	au := v.Unit
	firstU := offset / au
	lastU := (offset + n - 1) / au
	end := offset + n
	for u := firstU; u <= lastU; u++ {
		rec := v.blocks[u]
		if rec == nil || rec.data == nil {
			continue
		}
		us := u * au
		ue := us + au
		s := max64(offset, us)
		e := min64(end, ue)
		if e <= s {
			continue
		}
		src := rec.data[s-us : e-us]
		dst := out[s-offset : e-offset]
		copy(dst, src)
	}
	return out, nil
}

// ReadAll reads the whole claimed range (used by the self-test verifier).
func (p *Pool) ReadAll(id string) ([]byte, error) {
	p.mu.Lock()
	v, ok := p.volumes[id]
	if !ok {
		p.mu.Unlock()
		return nil, wrap(ErrNotFound, "卷 %s 不存在", id)
	}
	claimed := v.Claimed
	p.mu.Unlock()
	return p.ReadVolume(id, 0, claimed)
}

// WritePattern is a convenience for deterministic test writes.
func WritePattern(seed int64, length int) []byte {
	b := make([]byte, length)
	// Simple deterministic LCG so tests don't need math/rand at call sites.
	x := uint64(seed)*6364136223846793005 + 1442695040888963407
	for i := range b {
		x = x*6364136223846793005 + 1442695040888963407
		b[i] = byte(x >> 33)
	}
	return b
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
