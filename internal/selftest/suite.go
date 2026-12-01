// Package selftest runs the fixed-seed verification suite: the shared narrative
// scenario is executed step by step and after EVERY step every block of every
// volume is read back and compared against the dense no-saving reference, while
// the pool ledger is cross-checked against actual held blocks. Additional
// scenarios cover guaranteed admission, meta-space fullness, proportional
// disk spread and allocation-unit comparison.
package selftest

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"blkstore/internal/ref"
	"blkstore/internal/scenario"
	"blkstore/internal/store"
)

// ScenarioReport is the result of one scenario.
type ScenarioReport struct {
	Name          string               `json:"name"`
	OK            bool                 `json:"ok"`
	Detail        string               `json:"detail,omitempty"`
	Steps         []scenario.StepLog   `json:"steps,omitempty"`
	Checkpoints   int                  `json:"checkpoints"`
	BytesCompared int64                `json:"bytesCompared"`
	BlocksRead    int64                `json:"blocksRead"`
	LedgerChecks  int                  `json:"ledgerChecks"`
	Problems      []string             `json:"problems,omitempty"`
	Compare       *store.CompareReport `json:"compare,omitempty"`
}

// Report is the full suite result.
type Report struct {
	OK               bool             `json:"ok"`
	RanAt            string           `json:"ranAt"`
	Seed             int64            `json:"seed"`
	TotalSteps       int              `json:"totalSteps"`
	TotalCheckpoints int              `json:"totalCheckpoints"`
	TotalBytes       int64            `json:"totalBytesCompared"`
	TotalBlocks      int64            `json:"totalBlocksRead"`
	Scenarios        []ScenarioReport `json:"scenarios"`
	Problems         []string         `json:"problems,omitempty"`
}

var runMu sync.Mutex

// Run executes the whole suite. Safe to call from the web endpoint; calls are
// serialized.
func Run() *Report {
	runMu.Lock()
	defer runMu.Unlock()

	rep := &Report{RanAt: time.Now().Format("2006-01-02 15:04:05"), Seed: scenario.DefaultProfile().Seed}

	main := runMainScenario()
	guar := runGuaranteeScenario()
	meta := runMetaFullScenario()
	spread := runProportionalScenario()
	cmp := runCompareScenario()
	rep.Scenarios = []ScenarioReport{main, guar, meta, spread, cmp}

	for i := range rep.Scenarios {
		s := &rep.Scenarios[i]
		rep.TotalSteps += len(s.Steps)
		rep.TotalCheckpoints += s.Checkpoints
		rep.TotalBytes += s.BytesCompared
		rep.TotalBlocks += s.BlocksRead
		if !s.OK {
			rep.Problems = append(rep.Problems, fmt.Sprintf("[%s] 失败:", s.Name))
			rep.Problems = append(rep.Problems, s.Problems...)
		}
	}
	rep.OK = len(rep.Problems) == 0
	return rep
}

// ---- helpers ----

type checker struct {
	rep  *ScenarioReport
	p    *store.Pool
	refs map[string]*ref.Model
}

func (c *checker) verify(label string) {
	c.rep.Checkpoints++
	for id, m := range c.refs {
		vv, err := c.p.GetVolumeView(id)
		if err != nil || !vv.Active {
			continue
		}
		got, err := c.p.ReadAll(id)
		if err != nil {
			c.rep.Problems = append(c.rep.Problems, fmt.Sprintf("[%s] 卷 %s 读回失败: %v", label, id, err))
			continue
		}
		want := m.Bytes()
		c.rep.BytesCompared += int64(len(want))
		c.rep.BlocksRead += (vv.Claimed + vv.Unit - 1) / vv.Unit
		if len(got) != len(want) {
			c.rep.Problems = append(c.rep.Problems, fmt.Sprintf("[%s] 卷 %s 长度 %d != 参照 %d", label, id, len(got), len(want)))
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				c.rep.Problems = append(c.rep.Problems, fmt.Sprintf("[%s] 卷 %s 偏移 %d 数据不一致 (got=%d want=%d)", label, id, i, got[i], want[i]))
				break
			}
		}
	}
	lr := c.p.VerifyLedger()
	c.rep.LedgerChecks++
	if !lr.OK {
		c.rep.Problems = append(c.rep.Problems, fmt.Sprintf("[%s] 账本不一致:\n%s", label, lr.ProblemString()))
	}
}

func (c *checker) must(cond bool, format string, args ...any) {
	if !cond {
		c.rep.Problems = append(c.rep.Problems, fmt.Sprintf(format, args...))
	}
}

func fail(rep *ScenarioReport, format string, args ...any) {
	rep.Problems = append(rep.Problems, fmt.Sprintf(format, args...))
}

// ---- main shared scenario, verified after every step ----

func runMainScenario() ScenarioReport {
	rep := ScenarioReport{Name: "主场景 · 固定种子全流程 (随机写/建卷/拒配/扩容/删卷逐步释放)"}
	sc := scenario.New(scenario.DefaultProfile())

	for !sc.Done() {
		log := sc.Advance()
		rep.Steps = append(rep.Steps, log)
		b, blocks, problems := sc.Verify()
		rep.Checkpoints++
		rep.BytesCompared += b
		rep.BlocksRead += blocks
		rep.LedgerChecks++
		if !log.OK {
			fail(&rep, "步骤 %d %s 未达预期: %s", log.Index, log.Name, log.Detail)
		}
		for _, pr := range problems {
			fail(&rep, "步骤 %d %s 校验失败: %s", log.Index, log.Name, pr)
		}
	}
	rep.OK = len(rep.Problems) == 0
	if rep.OK {
		rep.Detail = fmt.Sprintf(
			"全部 %d 步通过; 每步后读回全部卷块并与稠密参照比对, 共 %d 个检查点, 累计比对 %s 逻辑字节 / %d 个分配块; 每检查点核对存储池账目与卷实际块数一致",
			len(rep.Steps), rep.Checkpoints, store.HumanBytes(rep.BytesCompared), rep.BlocksRead)
	} else {
		rep.Detail = fmt.Sprintf("%d 个问题", len(rep.Problems))
	}
	return rep
}

// ---- feature 6: guaranteed volume admission ----

func runGuaranteeScenario() ScenarioReport {
	rep := ScenarioReport{Name: "保障卷 · 写前整卷容量确认 (ErrGuaranteeDenied)"}
	cfg := store.DefaultConfig()
	cfg.MaxOvercommit = 10
	cfg.SpareDisks = 0
	cfg.HighWatermark = 0.9
	cfg.MetaCapacity = 1 << 20
	cfg.Seed = 7
	p, err := store.NewPool(cfg, []int64{8 << 20, 8 << 20})
	if err != nil {
		rep.OK = false
		rep.Problems = append(rep.Problems, err.Error())
		return rep
	}
	c := &checker{rep: &rep, p: p, refs: map[string]*ref.Model{}}

	gv, err := p.CreateVolume(store.CreateVolumeReq{Name: "保障播出卷", System: "播出", Claimed: 8 << 20, Unit: 4096, Guaranteed: true})
	c.must(err == nil, "创建保障卷失败: %v", err)
	gRef := ref.New(8 << 20)
	c.refs[gv.ID] = gRef

	hv, err := p.CreateVolume(store.CreateVolumeReq{Name: "挤占卷", System: "制作", Claimed: 12 << 20, Unit: 4096, Guaranteed: false})
	c.must(err == nil, "创建挤占卷失败: %v", err)
	hRef := ref.New(12 << 20)
	c.refs[hv.ID] = hRef

	// One known block on the guaranteed volume.
	g0 := store.WritePattern(1, 4096)
	c.must(p.WriteVolume(gv.ID, 0, g0) == nil, "保障卷首块写入失败")
	gRef.ApplyWrite(0, g0)
	c.verify("首块后")

	// Fill the hog completely; aggregate free drops below the guaranteed
	// volume's remaining full-claim requirement.
	hPayload := store.WritePattern(2, int(12<<20))
	if err := p.WriteVolume(hv.ID, 0, hPayload); err != nil {
		fail(&rep, "挤占卷全量写失败: %v", err)
	} else {
		hRef.ApplyWrite(0, hPayload)
	}
	c.verify("挤占卷写满后")

	free := p.Snapshot().Pool.Free
	rep.Detail = fmt.Sprintf("挤占后池可用 %s; 保障卷剩余整卷需求 %s",
		store.HumanBytes(free), store.HumanBytes(gv.PhysCap-gv.Used))

	// A new-block write must be rejected BEFORE allocation.
	err = p.WriteVolume(gv.ID, 4096, store.WritePattern(3, 4096))
	c.must(err != nil && errors.Is(err, store.ErrGuaranteeDenied),
		"保障卷在池不足以支撑整卷时应返回 ErrGuaranteeDenied, 实际: %v", err)

	// Strict pre-write check also guards overwrites of existing units.
	errOver := p.WriteVolume(gv.ID, 0, store.WritePattern(4, 4096))
	c.must(errOver != nil && errors.Is(errOver, store.ErrGuaranteeDenied),
		"严格模式下覆盖写也应先通过整卷确认, 实际: %v", errOver)

	// Existing data must still read back exactly (denied writes changed nothing).
	c.verify("拒绝后既有数据")
	got, _ := p.ReadVolume(gv.ID, 0, 4096)
	c.must(equalBytes(got, g0), "被拒绝的覆盖写不得改变已有块数据")

	// Delete the hog and release everything in the background (here: drain all).
	if _, err := p.DeleteVolume(hv.ID); err != nil {
		fail(&rep, "删除挤占卷失败: %v", err)
	}
	p.ReclaimAll()
	delete(c.refs, hv.ID)
	c.verify("挤占卷释放后")

	// Guarantee holds again; writes succeed and full volume verifies.
	g1 := store.WritePattern(5, 4096)
	c.must(p.WriteVolume(gv.ID, 4096, g1) == nil, "空间释放后保障卷写入应恢复")
	gRef.ApplyWrite(4096, g1)
	c.verify("恢复写入后")

	full := store.WritePattern(9, int(8<<20))
	c.must(p.WriteVolume(gv.ID, 0, full) == nil, "保障卷整卷写入失败")
	gRef.ApplyWrite(0, full)
	c.verify("保障卷整卷写满")

	rep.OK = len(rep.Problems) == 0
	if rep.OK && rep.Detail == "" {
		rep.Detail = "保障准入拒绝/恢复/既有数据可读全部验证通过"
	}
	return rep
}

// ---- feature 7: accounting space full keeps existing data readable ----

func runMetaFullScenario() ScenarioReport {
	rep := ScenarioReport{Name: "记账空间 · 配额告警/写满拒绝/已有数据可读/释放恢复"}
	cfg := store.DefaultConfig()
	cfg.MaxOvercommit = 10
	cfg.SpareDisks = 0
	cfg.MetaCapacity = 4096 // exactly 1 volume record (256) + 60 extent records (64 each)
	cfg.MetaRecordBytes = 64
	cfg.VolumeMetaBytes = 256
	cfg.Seed = 11
	p, err := store.NewPool(cfg, []int64{64 << 20})
	if err != nil {
		rep.OK = false
		rep.Problems = append(rep.Problems, err.Error())
		return rep
	}
	c := &checker{rep: &rep, p: p, refs: map[string]*ref.Model{}}

	vv, err := p.CreateVolume(store.CreateVolumeReq{Name: "小单位卷", System: "收录", Claimed: 1 << 20, Unit: 4096})
	c.must(err == nil, "创建卷失败: %v", err)
	m := ref.New(1 << 20)
	c.refs[vv.ID] = m

	metaHighSeen := false
	for k := 0; k < 60; k++ {
		payload := store.WritePattern(int64(k+1), 4096)
		err := p.WriteVolume(vv.ID, int64(k)*4096, payload)
		c.must(err == nil, "第 %d 个块写入失败: %v", k+1, err)
		if err == nil {
			m.ApplyWrite(int64(k)*4096, payload)
		}
		c.verify(fmt.Sprintf("meta-block-%d", k+1))
		snap := p.Snapshot()
		for _, a := range snap.Alarms {
			if a.Key == "meta-high" {
				metaHighSeen = true
			}
		}
	}
	c.must(metaHighSeen, "记账用量越过 85%% 时应出现 meta-high 告警")

	// 61st extent record: quota exactly exhausted after 60 (+volume record).
	err = p.WriteVolume(vv.ID, 60*4096, store.WritePattern(99, 4096))
	c.must(err != nil && errors.Is(err, store.ErrMetaFull), "记账满后新块应返回 ErrMetaFull, 实际: %v", err)
	snap := p.Snapshot()
	metaFullAlarm := false
	for _, a := range snap.Alarms {
		if a.Key == "meta-full" && a.Active {
			metaFullAlarm = true
		}
	}
	c.must(metaFullAlarm, "记账满应触发 meta-full 严重告警")

	// Existing data must still read back exactly.
	c.verify("记账满后既有数据")
	got, rerr := p.ReadAll(vv.ID)
	c.must(rerr == nil, "记账满后读取失败: %v", rerr)
	c.must(equalBytes(got, m.Bytes()), "记账满后已有数据与参照不一致")

	// Delete + full release frees accounting slots; a new volume works again.
	if _, err := p.DeleteVolume(vv.ID); err != nil {
		fail(&rep, "删除卷失败: %v", err)
	}
	p.ReclaimAll()
	delete(c.refs, vv.ID)
	lr := p.VerifyLedger()
	c.must(lr.OK, "释放后账本不一致: %s", lr.ProblemString())
	c.must(lr.MetaBytesSum == 0, "释放后记账用量应为 0, got %d", lr.MetaBytesSum)

	v2, err := p.CreateVolume(store.CreateVolumeReq{Name: "新卷", System: "应急", Claimed: 64 << 10, Unit: 4096})
	c.must(err == nil, "记账释放后创建新卷失败: %v", err)
	m2 := ref.New(64 << 10)
	c.refs[v2.ID] = m2
	payload := store.WritePattern(77, 4096)
	c.must(p.WriteVolume(v2.ID, 0, payload) == nil, "记账释放后写入应恢复")
	m2.ApplyWrite(0, payload)
	c.verify("记账释放恢复")

	rep.OK = len(rep.Problems) == 0
	if rep.OK {
		rep.Detail = "记账高水位告警、记账满拒绝新记账、满额时已有数据逐字节可读、删除释放后恢复 全部验证通过"
	}
	return rep
}

// ---- feature 4: proportional spread across disks ----

func runProportionalScenario() ScenarioReport {
	rep := ScenarioReport{Name: "多盘摊开 · 按剩余空间比例加权分配"}
	cfg := store.DefaultConfig()
	cfg.MaxOvercommit = 100
	cfg.SpareDisks = 0
	cfg.MetaCapacity = 16 << 20
	cfg.Seed = 123
	// Two disks with a 1:3 capacity (and initial free) ratio.
	p, err := store.NewPool(cfg, []int64{100 * 4096, 300 * 4096})
	if err != nil {
		rep.OK = false
		rep.Problems = append(rep.Problems, err.Error())
		return rep
	}
	c := &checker{rep: &rep, p: p, refs: map[string]*ref.Model{}}

	vv, err := p.CreateVolume(store.CreateVolumeReq{Name: "摊开卷", System: "收录", Claimed: 2000 * 4096, Unit: 4096})
	c.must(err == nil, "创建摊开卷失败: %v", err)
	m := ref.New(2000 * 4096)
	c.refs[vv.ID] = m

	const N = 300
	for k := 0; k < N; k++ {
		payload := store.WritePattern(int64(k+1), 4096)
		if err := p.WriteVolume(vv.ID, int64(k)*4096, payload); err != nil {
			fail(&rep, "第 %d 个单位写入失败: %v", k, err)
			break
		}
		m.ApplyWrite(int64(k)*4096, payload)
	}
	c.verify("300 单位分配后")

	lr := p.VerifyLedger()
	d1 := lr.DiskDataRecords["disk-1"]
	d2 := lr.DiskDataRecords["disk-2"]
	total := d1 + d2
	share1 := float64(d1) / float64(total)
	rep.Detail = fmt.Sprintf("300 个单位落盘: disk-1(100 单位容量) %d 块 (%.1f%%), disk-2(300 单位容量) %d 块 (%.1f%%); 期望比例约 1:3",
		d1, share1*100, d2, (1-share1)*100)
	c.must(d1 > 0 && d2 > 0, "两块盘都应分到空间")
	c.must(share1 > 0.15 && share1 < 0.35, "disk-1 实际占比 %.2f 偏离剩余比例 25%% 过远", share1)
	c.must(lr.OK, "比例场景账本不一致: %s", lr.ProblemString())

	// Fill a fresh identical pool to the edge: allocation must stop only when
	// BOTH disks are nearly full (never one full while the other idle).
	p2, err := store.NewPool(cfg, []int64{100 * 4096, 300 * 4096})
	c.must(err == nil, "创建第二个池失败: %v", err)
	v2, err := p2.CreateVolume(store.CreateVolumeReq{Name: "填满卷", System: "收录", Claimed: 4000 * 4096, Unit: 4096})
	c.must(err == nil, "创建填满卷失败: %v", err)
	filled := 0
	for k := 0; k < 4000; k++ {
		err := p2.WriteVolume(v2.ID, int64(k)*4096, store.WritePattern(int64(k)+5000, 4096))
		if errors.Is(err, store.ErrPoolFull) {
			break
		}
		if err != nil {
			fail(&rep, "填满过程第 %d 块出现非预期错误: %v", k, err)
			break
		}
		filled++
	}
	lr2 := p2.VerifyLedger()
	c.must(lr2.OK, "填满场景账本不一致: %s", lr2.ProblemString())
	for _, d := range p2.Snapshot().Pool.Disks {
		c.must(d.Free < 2*4160, "盘 %s 在分配停止后剩余 %d, 应也接近写满 (不能一块满一块空)", d.ID, d.Free)
	}
	rep.Detail += fmt.Sprintf("; 连续分配到物理边缘共 %d 块后停止, 两盘剩余均 < 2 个分配费用单位", filled)

	rep.OK = len(rep.Problems) == 0
	return rep
}

// ---- feature 2: allocation-unit comparison with read-back oracle ----

func runCompareScenario() ScenarioReport {
	rep := ScenarioReport{Name: "分配单位对比 · 同一份写入在 4KiB~1MiB 下的实际占用"}
	cr, err := store.CompareUnits(8<<20, 120, 99, []int64{4096, 16384, 65536, 262144, 1048576})
	if err != nil {
		rep.OK = false
		rep.Problems = append(rep.Problems, err.Error())
		return rep
	}
	rep.Compare = cr
	// Each trial reads back the whole logical range and cross-checks its ledger.
	rep.Checkpoints = len(cr.Trials)
	rep.BytesCompared = cr.RangeBytes * int64(len(cr.Trials))
	for _, t := range cr.Trials {
		rep.BlocksRead += (cr.RangeBytes + t.Unit - 1) / t.Unit
	}
	for _, pr := range cr.Problems {
		fail(&rep, "%s", pr)
	}
	for _, t := range cr.Trials {
		if !t.ReadVerified {
			fail(&rep, "单位 %d 的对比试验未通过读回校验", t.Unit)
		}
	}
	for i := 1; i < len(cr.Trials); i++ {
		if cr.Trials[i].AllocatedData < cr.Trials[i-1].AllocatedData {
			fail(&rep, "单位增大后实际占用反而下降: %d -> %d",
				cr.Trials[i-1].Unit, cr.Trials[i].Unit)
		}
	}
	if len(cr.Trials) > 0 {
		first := cr.Trials[0]
		last := cr.Trials[len(cr.Trials)-1]
		rep.Detail = fmt.Sprintf("同一写入计划 (逻辑范围 %s, %d 次写, 去重触及 %s): 4KiB 单位实占 %s (放大 %.2fx), 1MiB 单位实占 %s (放大 %.2fx); 各试验读回均与稠密参照一致",
			store.HumanBytes(cr.RangeBytes), cr.Writes, store.HumanBytes(cr.TouchedBytes),
			store.HumanBytes(first.AllocatedData), first.Amplification,
			store.HumanBytes(last.AllocatedData), last.Amplification)
	}
	rep.OK = len(rep.Problems) == 0
	return rep
}

// ---- text rendering for the CLI ----

// RenderText renders the report as a human-readable console transcript.
func RenderText(r *Report) string {
	var b strings.Builder
	b.WriteString("================================================================\n")
	b.WriteString(" 块存储卷管理器 · 固定种子自测报告\n")
	b.WriteString("================================================================\n")
	fmt.Fprintf(&b, "运行时间: %s   主种子: %d\n", r.RanAt, r.Seed)
	fmt.Fprintf(&b, "场景数: %d   脚本步骤总数: %d   读回检查点: %d\n",
		len(r.Scenarios), r.TotalSteps, r.TotalCheckpoints)
	fmt.Fprintf(&b, "累计读回比对: %s 逻辑字节, %d 个逻辑块; 账本核对 %d 次\n\n",
		store.HumanBytes(r.TotalBytes), r.TotalBlocks, countLedgerChecks(r))

	for si := range r.Scenarios {
		s := &r.Scenarios[si]
		status := "PASS"
		if !s.OK {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "[%s] %s\n", status, s.Name)
		if s.Detail != "" {
			fmt.Fprintf(&b, "    %s\n", s.Detail)
		}
		for _, st := range s.Steps {
			mark := "ok "
			if !st.OK {
				mark = "BAD"
			}
			fmt.Fprintf(&b, "    %03d %s %-38s %s\n", st.Index, mark, truncate(st.Name, 38), st.Detail)
		}
		if s.Compare != nil {
			b.WriteString("    分配单位对比明细:\n")
			b.WriteString("      单位      已分配块      数据实占      记账      浪费(相对触及)  放大倍数  读回\n")
			for _, t := range s.Compare.Trials {
				fmt.Fprintf(&b, "      %-8s %-12d %-12s %-8s %-14s %.2fx     %v\n",
					store.HumanBytes(t.Unit), t.UnitsTouched, store.HumanBytes(t.AllocatedData),
					store.HumanBytes(t.MetaBytes), store.HumanBytes(t.WasteBytes), t.Amplification, t.ReadVerified)
			}
		}
		for _, pr := range s.Problems {
			fmt.Fprintf(&b, "    ✗ %s\n", strings.ReplaceAll(pr, "\n", "\n      "))
		}
		b.WriteString("\n")
	}
	if r.OK {
		b.WriteString("================================================================\n")
		b.WriteString(" 全部自测通过: 每个步骤后所有卷每个块读回与参照一致,\n")
		b.WriteString(" 存储池分配账目与所有卷实际占着的块数完全对上。\n")
		b.WriteString("================================================================\n")
	} else {
		b.WriteString("================================================================\n")
		b.WriteString(" 自测存在失败项, 见上方 ✗。\n")
		b.WriteString("================================================================\n")
	}
	return b.String()
}

func countLedgerChecks(r *Report) int {
	n := 0
	for i := range r.Scenarios {
		n += r.Scenarios[i].LedgerChecks
	}
	return n
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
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
