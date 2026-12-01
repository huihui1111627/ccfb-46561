package store

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
)

// LedgerReport is the exact accounting cross-check used by the self-test.
type LedgerReport struct {
	OK                  bool           `json:"ok"`
	Problems            []string       `json:"problems"`
	Disks               int            `json:"disks"`
	Records             int            `json:"records"`
	DataRecords         int            `json:"dataRecords"`
	VolumeMetaRecords   int            `json:"volumeMetaRecords"`
	Jobs                int            `json:"jobs"`
	ActiveVolumes       int            `json:"activeVolumes"`
	DeletingVolumes     int            `json:"deletingVolumes"`
	DiskUsedSum         int64          `json:"diskUsedSum"`
	RecordChargeSum     int64          `json:"recordChargeSum"`
	DataBytesByRecords  int64          `json:"dataBytesByRecords"`
	DataBytesByVolumes  int64          `json:"dataBytesByVolumes"`
	MetaBytesSum        int64          `json:"metaBytesSum"`
	MetaCapacity        int64          `json:"metaCapacity"`
	DiskDataRecords     map[string]int `json:"diskDataRecords"`
	ReclaimPendingUnits int            `json:"reclaimPendingUnits"`
	ReclaimPendingBytes int64          `json:"reclaimPendingBytes"`
}

// VerifyLedger checks every accounting invariant:
//   - per-disk Used equals the sum of live ledger charges on that disk;
//   - no disk is over capacity;
//   - each volume's block map matches its data records and used-unit counter;
//   - the sum of volume held blocks equals the sum of data records;
//   - reclaim jobs' pending extents are exactly the Reclaiming records;
//   - meta accounting usage is recomputed and within quota;
//   - global disk charges equal ledger charges.
func (p *Pool) VerifyLedger() *LedgerReport {
	p.mu.Lock()
	defer p.mu.Unlock()

	r := &LedgerReport{MetaCapacity: p.cfg.MetaCapacity, OK: true, DiskDataRecords: map[string]int{}}
	add := func(format string, args ...any) {
		r.OK = false
		r.Problems = append(r.Problems, fmt.Sprintf(format, args...))
	}

	r.Disks = len(p.disks)
	diskCharge := map[string]int64{}

	// 1. Walk the ledger.
	for _, rec := range p.recs {
		r.Records++
		diskCharge[rec.DiskID] += rec.Bytes
		r.RecordChargeSum += rec.Bytes
		r.MetaBytesSum += rec.MetaBytes
		switch rec.Kind {
		case RecData:
			r.DataRecords++
			r.DataBytesByRecords += rec.DataBytes
			r.DiskDataRecords[rec.DiskID]++
			if rec.State != RecLive && rec.State != RecReclaiming {
				add("记录 %d 状态非法: %d", rec.ID, rec.State)
			}
			if rec.data == nil {
				add("数据记录 %d 缺少后备缓冲区", rec.ID)
			} else if int64(len(rec.data)) != rec.DataBytes {
				add("数据记录 %d 缓冲区长度 %d != DataBytes %d", rec.ID, len(rec.data), rec.DataBytes)
			}
		case RecVolumeMeta:
			r.VolumeMetaRecords++
		}
	}

	// 2. Disk accounts.
	for _, d := range p.disks {
		r.DiskUsedSum += d.Used
		want := diskCharge[d.ID]
		if d.Used != want {
			add("盘 %s Used=%d 与账本 charges=%d 不一致", d.ID, d.Used, want)
		}
		if d.Used > d.Cap {
			add("盘 %s 超容量: Used=%d Cap=%d", d.ID, d.Used, d.Cap)
		}
		if d.Free() < 0 {
			add("盘 %s 剩余为负", d.ID)
		}
	}
	if r.DiskUsedSum != r.RecordChargeSum {
		add("全局盘已用 %d != 账本费用合计 %d", r.DiskUsedSum, r.RecordChargeSum)
	}

	// 3. Volume maps vs records.
	seenDataRec := map[uint64]bool{}
	for id, v := range p.volumes {
		if v.Active {
			r.ActiveVolumes++
		} else {
			r.DeletingVolumes++
		}
		var mapDataBytes int64
		if int64(len(v.blocks)) != v.usedUnits {
			add("卷 %s usedUnits=%d 与 blocks 长度 %d 不一致", id, v.usedUnits, len(v.blocks))
		}
		for u, rec := range v.blocks {
			if rec == nil {
				add("卷 %s 单元 %d 映射为空", id, u)
				continue
			}
			seenDataRec[rec.ID] = true
			if rec.Kind != RecData {
				add("卷 %s 单元 %d 指向非数据记录 %d", id, u, rec.ID)
			}
			if rec.VolumeID != id {
				add("记录 %d VolumeID=%q 与卷 %q 不符", rec.ID, rec.VolumeID, id)
			}
			if rec.Unit != u {
				add("记录 %d Unit=%d 与映射键 %d 不符", rec.ID, rec.Unit, u)
			}
			if rec.DataBytes != v.Unit {
				add("卷 %s 记录 %d DataBytes=%d != 卷单位 %d", id, rec.ID, rec.DataBytes, v.Unit)
			}
			if v.Active && rec.State != RecLive {
				add("活跃卷 %s 的记录 %d 状态为 Reclaiming", id, rec.ID)
			}
			if !v.Active && rec.State != RecReclaiming {
				add("删除中卷 %s 的记录 %d 状态不是 Reclaiming", id, rec.ID)
			}
			mapDataBytes += rec.DataBytes
		}
		r.DataBytesByVolumes += mapDataBytes
		if mapDataBytes != v.UsedBytes() {
			add("卷 %s 映射数据 %d != UsedBytes %d", id, mapDataBytes, v.UsedBytes())
		}
		if v.metaRec != nil {
			if _, ok := p.recs[v.metaRec.ID]; !ok {
				add("卷 %s 的记账记录 %d 不在账本中", id, v.metaRec.ID)
			}
		}
	}
	if r.DataBytesByRecords != r.DataBytesByVolumes {
		add("账本数据字节 %d != 所有卷实际占用 %d", r.DataBytesByRecords, r.DataBytesByVolumes)
	}
	// Every data record must be reachable from exactly one volume map.
	for id, rec := range p.recs {
		if rec.Kind != RecData {
			continue
		}
		if !seenDataRec[id] {
			add("数据记录 %d (卷 %s) 不被任何卷映射引用", id, rec.VolumeID)
		}
	}

	// 4. Reclaim jobs vs record states.
	for _, j := range p.jobs {
		r.Jobs++
		if j.Done {
			continue
		}
		pending := j.TotalUnits - j.ReleasedUnits
		r.ReclaimPendingUnits += pending
		for i := j.ReleasedUnits; i < j.TotalUnits; i++ {
			rid := j.RecIDs[i]
			rec, ok := p.recs[rid]
			if !ok {
				add("回收任务 %s 的待释放记录 %d 已不在账本", j.ID, rid)
				continue
			}
			if rec.State != RecReclaiming {
				add("回收任务 %s 记录 %d 状态不是 Reclaiming", j.ID, rid)
			}
			r.ReclaimPendingBytes += rec.Bytes
		}
		// Released prefix must be gone from the ledger.
		for i := 0; i < j.ReleasedUnits; i++ {
			rid := j.RecIDs[i]
			if _, ok := p.recs[rid]; ok {
				add("回收任务 %s 已释放前缀记录 %d 仍在账本", j.ID, rid)
			}
		}
	}

	// 5. Meta quota recomputation.
	if r.MetaBytesSum > p.cfg.MetaCapacity {
		add("记账用量 %d 超过配额 %d", r.MetaBytesSum, p.cfg.MetaCapacity)
	}

	return r
}

// ProblemString returns a newline-joined problem list.
func (r *LedgerReport) ProblemString() string {
	var b strings.Builder
	for i, p := range r.Problems {
		fmt.Fprintf(&b, "[%d] %s\n", i+1, p)
	}
	return b.String()
}

// CompareOp is one deterministic write in the unit-comparison workload.
type CompareOp struct {
	Offset int64 `json:"offset"`
	Len    int64 `json:"len"`
}

// UnitTrial is the result for one allocation unit size.
type UnitTrial struct {
	Unit           int64   `json:"unit"`
	UnitsTouched   int64   `json:"unitsTouched"`
	AllocatedData  int64   `json:"allocatedData"`
	MetaBytes      int64   `json:"metaBytes"`
	AllocatedTotal int64   `json:"allocatedTotal"`
	WrittenBytes   int64   `json:"writtenBytes"`
	TouchedBytes   int64   `json:"touchedBytes"`
	WasteBytes     int64   `json:"wasteBytes"`
	Amplification  float64 `json:"amplification"`
	ReadVerified   bool    `json:"readVerified"`
}

// CompareReport compares the SAME write workload under different units.
type CompareReport struct {
	RangeBytes   int64       `json:"rangeBytes"`
	Writes       int         `json:"writes"`
	Seed         int64       `json:"seed"`
	WrittenBytes int64       `json:"writtenBytes"`
	TouchedBytes int64       `json:"touchedBytes"`
	Ops          []CompareOp `json:"ops"`
	Trials       []UnitTrial `json:"trials"`
	OK           bool        `json:"ok"`
	Problems     []string    `json:"problems"`
}

// CompareUnits runs an identical seeded write plan on ephemeral pools whose
// volumes use each candidate allocation unit, verifies every read against a
// dense reference, and reports actual occupied space.
func CompareUnits(rangeBytes int64, nWrites int, seed int64, units []int64) (*CompareReport, error) {
	if rangeBytes <= 0 || nWrites <= 0 {
		return nil, wrap(ErrBadRequest, "对比需要正的范围和写入次数")
	}
	if len(units) == 0 {
		units = []int64{4096, 16384, 65536, 262144, 1048576}
	}
	sort.Slice(units, func(i, j int) bool { return units[i] < units[j] })

	// Build the shared plan and payloads once so every trial sees identical writes.
	rng := rand.New(rand.NewSource(seed))
	ops := make([]CompareOp, nWrites)
	payloads := make([][]byte, nWrites)
	var written int64
	for i := 0; i < nWrites; i++ {
		// Length mix: mostly small writes (fragmentation visible), some larger.
		var l int64
		switch rng.Intn(6) {
		case 0:
			l = 1 + rng.Int63n(512)
		case 1:
			l = 1 + rng.Int63n(4096)
		case 2:
			l = 1 + rng.Int63n(16384)
		case 3:
			l = 1 + rng.Int63n(65536)
		default:
			maxL := rangeBytes / 8
			if maxL < 1 {
				maxL = 1
			}
			l = 1 + rng.Int63n(maxL)
		}
		if l > rangeBytes {
			l = rangeBytes
		}
		off := rng.Int63n(rangeBytes - l + 1)
		ops[i] = CompareOp{Offset: off, Len: l}
		payloads[i] = WritePattern(seed*1000+int64(i)+1, int(l))
		written += l
	}
	touched := unionLength(ops)

	rep := &CompareReport{
		RangeBytes: rangeBytes, Writes: nWrites, Seed: seed,
		WrittenBytes: written, TouchedBytes: touched, Ops: ops, OK: true,
	}

	for _, u := range units {
		cfg := DefaultConfig()
		cfg.MaxOvercommit = 1e6
		cfg.SpareDisks = 0
		cfg.MetaCapacity = 1 << 30
		cfg.Seed = seed + u
		// One big disk for the trial; capacity is generous but accounting is exact.
		p, err := NewPool(cfg, []int64{rangeBytes*2 + 64<<20})
		if err != nil {
			return nil, err
		}
		name := fmt.Sprintf("cmp-%d", u)
		vv, err := p.CreateVolume(CreateVolumeReq{Name: name, System: "compare", Claimed: rangeBytes, Unit: u})
		if err != nil {
			return nil, err
		}
		ref := make([]byte, rangeBytes)
		var wErr error
		for i, op := range ops {
			if err := p.WriteVolume(vv.ID, op.Offset, payloads[i]); err != nil {
				wErr = err
				break
			}
			copy(ref[op.Offset:op.Offset+op.Len], payloads[i])
		}
		trial := UnitTrial{
			Unit: u, WrittenBytes: written, TouchedBytes: touched,
		}
		if wErr != nil {
			rep.OK = false
			rep.Problems = append(rep.Problems, fmt.Sprintf("单位 %d 写入失败: %v", u, wErr))
		} else {
			got, err := p.ReadAll(vv.ID)
			if err != nil {
				rep.OK = false
				rep.Problems = append(rep.Problems, err.Error())
			} else if !equalBytes(got, ref) {
				rep.OK = false
				rep.Problems = append(rep.Problems, fmt.Sprintf("单位 %d 读回数据与参照不一致", u))
			} else {
				trial.ReadVerified = true
			}
		}
		lr := p.VerifyLedger()
		if !lr.OK {
			rep.OK = false
			rep.Problems = append(rep.Problems, fmt.Sprintf("单位 %d 账本核对失败: %s", u, lr.ProblemString()))
		}
		// Refresh the view: vv is the creation-time snapshot, Used has changed.
		if cur, verr := p.GetVolumeView(vv.ID); verr == nil {
			vv = cur
		}
		trial.UnitsTouched = vv.UsedUnits
		trial.AllocatedData = vv.Used
		trial.MetaBytes = lr.MetaBytesSum
		trial.AllocatedTotal = trial.AllocatedData + trial.MetaBytes
		trial.WasteBytes = trial.AllocatedData - touched
		if touched > 0 {
			trial.Amplification = float64(trial.AllocatedData) / float64(touched)
		}
		rep.Trials = append(rep.Trials, trial)
	}
	return rep, nil
}

// unionLength returns the total length of the union of [Offset, Offset+Len).
func unionLength(ops []CompareOp) int64 {
	type iv struct{ s, e int64 }
	ivs := make([]iv, 0, len(ops))
	for _, o := range ops {
		ivs = append(ivs, iv{o.Offset, o.Offset + o.Len})
	}
	sort.Slice(ivs, func(i, j int) bool { return ivs[i].s < ivs[j].s })
	var total int64
	var cs, ce int64
	for i, x := range ivs {
		if i == 0 || x.s > ce {
			if i > 0 {
				total += ce - cs
			}
			cs, ce = x.s, x.e
		} else if x.e > ce {
			ce = x.e
		}
	}
	total += ce - cs
	return total
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
