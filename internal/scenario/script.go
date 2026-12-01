// Package scenario defines the fixed-seed narrative workload shared by the
// strict self-test harness and the live web simulation: several TV systems
// create large thin volumes, perform seeded random writes, hit the overcommit
// cap, drive the pool across the high-water mark (auto-expansion, then spare
// exhaustion), grow volumes (with OC rejection), fill to the physical edge,
// delete a volume and watch background release, then keep writing.
//
// Every write is also applied to a dense reference model; Script.Verify reads
// every block of every still-active volume and cross-checks the ledger.
package scenario

import (
	"errors"
	"fmt"
	"math/rand"

	"blkstore/internal/ref"
	"blkstore/internal/store"
)

// Profile scales the scenario. The default profile is simulation-sized
// (MiB) so the whole verified scenario runs in seconds with real backing
// buffers while exercising every mechanism exactly.
type Profile struct {
	Name         string
	Seed         int64
	DiskCaps     []int64
	Cfg          store.Config
	FuzzWrites   int // per fuzz phase (phase A before fills)
	FinalFuzz    int // after reclaim
	ChunkSize    int64
	ChunkCount   int // chunks covering the grown ingest range
	ReclaimSteps int // gradual reclaim ticks
	ReclaimBatch int // extents per reclaim step
}

// DefaultProfile is the deterministic main scenario used by both the CLI
// self-test and the web live simulator.
func DefaultProfile() Profile {
	cfg := store.DefaultConfig()
	cfg.MaxOvercommit = 2.0 // claims may be at most 2x raw capacity
	cfg.HighWatermark = 0.80
	cfg.MetaHighWater = 0.85
	cfg.ExpandRatio = 0.5      // each expansion adds half of current capacity
	cfg.SpareDisks = 2         // two spare disks -> two expansions then critical
	cfg.MetaCapacity = 8 << 20 // 8 MiB accounting quota
	cfg.MetaRecordBytes = 64
	cfg.VolumeMetaBytes = 256
	cfg.ReclaimBatch = 16
	cfg.Seed = 20261202 // pool proportional allocator seed
	return Profile{
		Name:         "tv-systems-fixed-seed",
		Seed:         20261202,
		DiskCaps:     []int64{10 << 20, 20 << 20, 30 << 20}, // 60 MiB raw
		Cfg:          cfg,
		FuzzWrites:   24,
		FinalFuzz:    12,
		ChunkSize:    1 << 20, // 1 MiB chunks
		ChunkCount:   80,      // grown ingest range is 80 MiB
		ReclaimSteps: 14,
		ReclaimBatch: 128,
	}
}

// StepLog is the result of one script step.
type StepLog struct {
	Index    int    `json:"index"`
	Name     string `json:"name"`
	OK       bool   `json:"ok"`
	Detail   string `json:"detail"`
	Expected string `json:"expected,omitempty"`
}

type stepFn func(s *Script) (detail string, err error)

// Script is a deterministically ordered scenario driver.
type Script struct {
	Profile Profile
	Pool    *store.Pool
	RNG     *rand.Rand

	refs map[string]*ref.Model

	names    []string
	expected []string
	steps    []stepFn
	idx      int
	Logs     []StepLog

	Exhausted      bool
	ExpansionsSeen int
}

// New builds the pool and the ordered step list (nothing is executed yet).
func New(p Profile) *Script {
	s := &Script{
		Profile: p,
		RNG:     rand.New(rand.NewSource(p.Seed + 1)),
		refs:    map[string]*ref.Model{},
	}
	pool, err := store.NewPool(p.Cfg, p.DiskCaps)
	if err != nil {
		panic(fmt.Sprintf("scenario: cannot create pool: %v", err))
	}
	s.Pool = pool
	s.build()
	return s
}

// Done reports whether all steps ran.
func (s *Script) Done() bool { return s.idx >= len(s.steps) }

// Progress returns completed/total step counts.
func (s *Script) Progress() (int, int) { return s.idx, len(s.steps) }

// AddStep appends a named step (used by tests/extensions).
func (s *Script) AddStep(name, expected string, fn stepFn) {
	s.names = append(s.names, name)
	s.expected = append(s.expected, expected)
	s.steps = append(s.steps, fn)
}

// Advance executes the next step and returns its log. It always advances.
func (s *Script) Advance() StepLog {
	if s.Done() {
		return StepLog{Index: s.idx, Name: "finished", OK: true, Detail: "script complete"}
	}
	i := s.idx
	name := s.names[i]
	expected := s.expected[i]
	detail, err := s.steps[i](s)
	log := StepLog{Index: i + 1, Name: name, Expected: expected, OK: err == nil, Detail: detail}
	if err != nil {
		log.Detail = "UNEXPECTED ERROR: " + err.Error()
	}
	s.Logs = append(s.Logs, log)
	s.idx++
	return log
}

// Verify reads every block of every active script volume and compares with the
// dense reference, then cross-checks the pool ledger. It returns totals and
// any problems.
func (s *Script) Verify() (bytesCompared int64, blocksRead int64, problems []string) {
	for id, m := range s.refs {
		vv, err := s.Pool.GetVolumeView(id)
		if err != nil || !vv.Active {
			continue // deleted / deleting volumes are not part of the oracle set
		}
		got, err := s.Pool.ReadAll(id)
		if err != nil {
			problems = append(problems, fmt.Sprintf("卷 %s 读回失败: %v", id, err))
			continue
		}
		want := m.Bytes()
		bytesCompared += int64(len(want))
		blocksRead += ceilDivInt64(vv.Claimed, vv.Unit)
		if len(got) != len(want) {
			problems = append(problems, fmt.Sprintf("卷 %s 读回长度 %d != 参照 %d", id, len(got), len(want)))
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				problems = append(problems, fmt.Sprintf("卷 %s 偏移 %d 数据不一致 (got %d want %d)", id, i, got[i], want[i]))
				break
			}
		}
	}
	lr := s.Pool.VerifyLedger()
	if !lr.OK {
		problems = append(problems, "账本核对失败:\n"+lr.ProblemString())
	}
	return bytesCompared, blocksRead, problems
}

func ceilDivInt64(a, b int64) int64 { return (a + b - 1) / b }

// create is a script helper that creates a volume and registers its reference.
func (s *Script) create(name, system string, claimed, unit int64, guaranteed bool) (*store.VolumeView, *ref.Model, error) {
	vv, err := s.Pool.CreateVolume(store.CreateVolumeReq{
		Name: name, System: system, Claimed: claimed, Unit: unit, Guaranteed: guaranteed,
	})
	if err != nil {
		return nil, nil, err
	}
	m := ref.New(claimed)
	s.refs[vv.ID] = m
	return vv, m, nil
}

// write applies a write to the pool and, on success, to the reference.
func (s *Script) write(vid string, m *ref.Model, off int64, p []byte) error {
	if err := s.Pool.WriteVolume(vid, off, p); err != nil {
		return err
	}
	m.ApplyWrite(off, p)
	return nil
}

// randomPayload returns n deterministic random bytes from the script RNG.
func (s *Script) randomPayload(n int) []byte {
	b := make([]byte, n)
	_, _ = s.RNG.Read(b)
	return b
}

func (s *Script) build() {
	p := s.Profile

	// ---- Phase 1: the three existing TV systems claim big volumes ----
	s.AddStep("create-broadcast", "ok", func(s *Script) (string, error) {
		vv, _, err := s.create("播出系统-主播出卷", "播出", 12<<20, 4096, true)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("播出卷 %s: 声称 12 MiB / 单位 4 KiB / 全量保障", vv.ID), nil
	})
	s.AddStep("create-production", "ok", func(s *Script) (string, error) {
		vv, _, err := s.create("制作系统-素材卷", "制作", 24<<20, 16384, false)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("制作卷 %s: 声称 24 MiB / 单位 16 KiB", vv.ID), nil
	})
	s.AddStep("create-ingest", "ok", func(s *Script) (string, error) {
		vv, _, err := s.create("收录系统-采集卷", "收录", 40<<20, 65536, false)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("收录卷 %s: 声称 40 MiB / 单位 64 KiB", vv.ID), nil
	})

	// ---- Phase 2: the new emergency system is denied by the OC cap ----
	s.AddStep("reject-emergency-overcommit", "ErrOvercommit", func(s *Script) (string, error) {
		_, _, err := s.create("应急广播-应急卷", "应急广播", 60<<20, 4096, false)
		if !errors.Is(err, store.ErrOvercommit) {
			return "", fmt.Errorf("期望 ErrOvercommit, 实际 %v", err)
		}
		s.Pool.NoteEvent("story", "warn",
			"应急广播系统申请 60 MiB 卷被超配上限拒绝: 老三套系统早已把容量比例占满 (对应现场: 新系统要不到空间)", nil)
		return "应急卷 60 MiB 创建被正确拒绝 (超配 2.0x 上限)", nil
	})

	// ---- Phase 3: out-of-range write is rejected, nothing changes ----
	s.AddStep("reject-out-of-range", "ErrRange", func(s *Script) (string, error) {
		bc := s.volumeIDByName("播出系统-主播出卷")
		err := s.Pool.WriteVolume(bc, 12<<20, []byte{1})
		if !errors.Is(err, store.ErrRange) {
			return "", fmt.Errorf("期望 ErrRange, 实际 %v", err)
		}
		return "越界写被拒绝 (偏移=卷声称大小)", nil
	})

	// ---- Phase 4: seeded random writes across the three systems ----
	volPick := []struct {
		key   string
		claim int64
		unit  int64
	}{
		{"播出系统-主播出卷", 12 << 20, 4096},
		{"制作系统-素材卷", 24 << 20, 16384},
		{"收录系统-采集卷", 40 << 20, 65536},
	}
	for i := 0; i < p.FuzzWrites; i++ {
		i := i
		s.AddStep(fmt.Sprintf("fuzz-write-%02d", i+1), "ok", func(s *Script) (string, error) {
			pick := volPick[s.RNG.Intn(len(volPick))]
			vv, err := s.Pool.GetVolumeView(s.volumeIDByName(pick.key))
			if err != nil {
				return "", err
			}
			// Length mix biased to small writes so allocation-unit effects show.
			maxLen := int64(8 << 10)
			switch s.RNG.Intn(4) {
			case 0:
				maxLen = 512
			case 1:
				maxLen = 4096
			case 2:
				maxLen = 16 << 10
			}
			n := int64(1 + s.RNG.Int63n(maxLen))
			if n > vv.Claimed {
				n = vv.Claimed
			}
			off := s.RNG.Int63n(vv.Claimed - n + 1)
			payload := s.randomPayload(int(n))
			m := s.refs[vv.ID]
			if err := s.write(vv.ID, m, off, payload); err != nil {
				return "", fmt.Errorf("fuzz 写失败: %w", err)
			}
			return fmt.Sprintf("%s 写 @%d +%d B", pick.key, off, n), nil
		})
	}

	// ---- Phase 5: bulk-fill ingest and production; auto-expand fires ----
	s.AddStep("fill-ingest-full", "ok", func(s *Script) (string, error) {
		id := s.volumeIDByName("收录系统-采集卷")
		m := s.refs[id]
		payload := store.WritePattern(p.Seed+101, int(40<<20))
		if err := s.write(id, m, 0, payload); err != nil {
			return "", fmt.Errorf("收录全量写失败: %w", err)
		}
		return "收录卷 40 MiB 全量写入完成 (64 KiB 单位)", nil
	})
	s.AddStep("fill-production-full", "ok+expand", func(s *Script) (string, error) {
		id := s.volumeIDByName("制作系统-素材卷")
		m := s.refs[id]
		before := len(s.Pool.Snapshot().Pool.Disks)
		payload := store.WritePattern(p.Seed+202, int(24<<20))
		if err := s.write(id, m, 0, payload); err != nil {
			return "", fmt.Errorf("制作全量写失败: %w", err)
		}
		after := s.Pool.Snapshot().Pool
		if len(after.Disks) <= before {
			return "", fmt.Errorf("制作卷写入越过水位但未触发扩容 (disks %d -> %d)", before, len(after.Disks))
		}
		s.ExpansionsSeen++
		return fmt.Sprintf("制作卷 24 MiB 全量写入; 写入途中触发第 1 次自动扩容, 盘数 %d->%d, 池容量 %s",
			before, len(after.Disks), store.HumanBytes(after.Capacity)), nil
	})
	s.AddStep("assert-expansion-1", "ok", func(s *Script) (string, error) {
		pv := s.Pool.Snapshot().Pool
		if pv.Expansions != 1 || pv.SparesLeft != 1 {
			return "", fmt.Errorf("期望 expansions=1 spares=1, got expansions=%d spares=%d", pv.Expansions, pv.SparesLeft)
		}
		if pv.Capacity != 90<<20 {
			return "", fmt.Errorf("第 1 次扩容后期望容量 90 MiB, got %s", store.HumanBytes(pv.Capacity))
		}
		return fmt.Sprintf("扩容账目正确: 容量 60 -> 90 MiB (新增 30 MiB = 50%%), 备用盘剩 1"), nil
	})

	// ---- Phase 6: emergency volume now fits after expansion ----
	s.AddStep("create-emergency", "ok", func(s *Script) (string, error) {
		vv, _, err := s.create("应急广播-应急卷", "应急广播", 20<<20, 4096, false)
		if err != nil {
			return "", fmt.Errorf("扩容后应急卷创建失败: %w", err)
		}
		return fmt.Sprintf("应急广播卷 %s 创建成功: 声称 20 MiB / 4 KiB 单位 (扩容腾出超配空间)", vv.ID), nil
	})
	s.AddStep("fill-emergency-full", "ok+expand", func(s *Script) (string, error) {
		id := s.volumeIDByName("应急广播-应急卷")
		m := s.refs[id]
		before := s.Pool.Snapshot().Pool.Expansions
		payload := store.WritePattern(p.Seed+303, int(20<<20))
		if err := s.write(id, m, 0, payload); err != nil {
			return "", fmt.Errorf("应急卷全量写失败: %w", err)
		}
		pv := s.Pool.Snapshot().Pool
		if pv.Expansions <= before {
			return "", fmt.Errorf("应急卷写入未触发第 2 次扩容")
		}
		s.ExpansionsSeen++
		return fmt.Sprintf("应急卷 20 MiB 全量写入; 触发第 2 次自动扩容, 容量 -> %s, 备用盘耗尽", store.HumanBytes(pv.Capacity)), nil
	})
	s.AddStep("assert-expansion-2", "ok", func(s *Script) (string, error) {
		pv := s.Pool.Snapshot().Pool
		if pv.Expansions != 2 || pv.SparesLeft != 0 || pv.Capacity != 135<<20 {
			return "", fmt.Errorf("期望 expansions=2 spares=0 cap=135MiB, got exp=%d spare=%d cap=%d",
				pv.Expansions, pv.SparesLeft, pv.Capacity)
		}
		return "第二次扩容: 90 -> 135 MiB (新增 45 MiB); 两块备用盘用完", nil
	})

	// ---- Phase 7: resize admission ----
	s.AddStep("grow-ingest-reject-overcommit", "ErrOvercommit", func(s *Script) (string, error) {
		id := s.volumeIDByName("收录系统-采集卷")
		_, err := s.Pool.ResizeVolume(id, 260<<20)
		if !errors.Is(err, store.ErrOvercommit) {
			return "", fmt.Errorf("期望 ErrOvercommit, 实际 %v", err)
		}
		return "收录卷 40 -> 260 MiB 被超配上限拒绝 (总和 316 > 上限 270)", nil
	})
	s.AddStep("grow-ingest-ok", "ok", func(s *Script) (string, error) {
		id := s.volumeIDByName("收录系统-采集卷")
		vv, err := s.Pool.ResizeVolume(id, 120<<20)
		if err != nil {
			return "", err
		}
		s.refs[id].Resize(vv.Claimed)
		return "收录卷 40 -> 120 MiB 调大成功 (调大同样受超配上限约束), 参照镜像同步扩展", nil
	})

	// ---- Phase 8: chunked fill of the new 80 MiB; pool approaches hard edge,
	// spare-exhausted critical alarm fires; later chunks are rejected ----
	for k := 0; k < p.ChunkCount; k++ {
		k := k
		s.AddStep(fmt.Sprintf("chunk-fill-%02d", k+1), "write-or-poolfull", func(s *Script) (string, error) {
			id := s.volumeIDByName("收录系统-采集卷")
			m := s.refs[id]
			off := int64(40<<20) + int64(k)*p.ChunkSize
			payload := store.WritePattern(p.Seed+400+int64(k), int(p.ChunkSize))
			err := s.write(id, m, off, payload)
			if err == nil {
				return fmt.Sprintf("新增长区间 chunk %02d @%s 写入成功", k+1, store.HumanBytes(off)), nil
			}
			if errors.Is(err, store.ErrPoolFull) {
				s.Exhausted = true
				return fmt.Sprintf("chunk %02d 写入被拒: 存储池物理写满且无备用盘 (%v)", k+1, err), nil
			}
			if errors.Is(err, store.ErrMetaFull) {
				s.Exhausted = true
				return fmt.Sprintf("chunk %02d 被记账空间拒绝 (%v)", k+1, err), nil
			}
			return "", fmt.Errorf("chunk %02d 出现非预期错误: %w", k+1, err)
		})
	}
	s.AddStep("assert-spare-exhausted-alarm", "critical alarm", func(s *Script) (string, error) {
		snap := s.Pool.Snapshot()
		var crit, warn bool
		for _, a := range snap.Alarms {
			if a.Key == "spare-exhausted" && a.Level == store.LevelCritical && a.Active {
				crit = true
			}
			if a.Key == "data-high" && a.Active {
				warn = true
			}
		}
		pv := snap.Pool
		if pv.SparesLeft != 0 {
			return "", fmt.Errorf("备用盘应为 0, got %d", pv.SparesLeft)
		}
		if !crit {
			return "", fmt.Errorf("未发现 active critical spare-exhausted 告警; alarms=%+v", snap.Alarms)
		}
		if !warn {
			return "", errors.New("未发现 active data-high 告警")
		}
		return fmt.Sprintf("水位 %.1f%%; data-high 告警 + spare-exhausted 严重告警均在 (备用盘用完才真正告警)", pv.UsageRatio*100), nil
	})

	// ---- Phase 9: delete ingest; immediate return + gradual release ----
	s.AddStep("delete-ingest", "immediate", func(s *Script) (string, error) {
		id := s.volumeIDByName("收录系统-采集卷")
		before := s.Pool.Snapshot().Pool.Used
		job, err := s.Pool.DeleteVolume(id)
		if err != nil {
			return "", err
		}
		after := s.Pool.Snapshot().Pool.Used
		if after != before {
			return "", fmt.Errorf("删除返回瞬间池已用发生变化: %d -> %d (应为 0, 块仍在账上)", before, after)
		}
		if job.TotalUnits <= 0 {
			return "", errors.New("回收任务块数为 0")
		}
		return fmt.Sprintf("收录卷删除立即返回: 回收任务 %s 含 %d 个块 / 数据 %s; 删除瞬间池用量不变, 释放将逐步进行",
			job.ID, job.TotalUnits, store.HumanBytes(job.TotalBytes)), nil
	})
	for k := 0; k < p.ReclaimSteps; k++ {
		k := k
		s.AddStep(fmt.Sprintf("reclaim-%02d", k+1), "gradual", func(s *Script) (string, error) {
			n, done := s.Pool.ReclaimStep(p.ReclaimBatch)
			pv := s.Pool.Snapshot().Pool
			return fmt.Sprintf("本批释放 %d 块; 池已用 %s, 可用 %s; 全部完成=%v",
				n, store.HumanBytes(pv.Used), store.HumanBytes(pv.Free), done), nil
		})
	}
	s.AddStep("assert-reclaim-complete", "ok+alarms-clear", func(s *Script) (string, error) {
		id := s.volumeIDByName("收录系统-采集卷")
		if _, err := s.Pool.GetVolumeView(id); !errors.Is(err, store.ErrNotFound) {
			return "", fmt.Errorf("回收完成后卷应已移除, err=%v", err)
		}
		lr := s.Pool.VerifyLedger()
		if !lr.OK {
			return "", fmt.Errorf("账本不一致: %s", lr.ProblemString())
		}
		snap := s.Pool.Snapshot()
		for _, a := range snap.Alarms {
			if a.Active && (a.Key == "spare-exhausted" || a.Key == "data-high") {
				return "", fmt.Errorf("释放后告警应解除, 仍有 active %s", a.Key)
			}
		}
		return fmt.Sprintf("回收完成: 收录卷已移除, 账本一致 (%d 条记录), 池可用回升到 %s, 高水位/备用盘告警解除",
			lr.Records, store.HumanBytes(snap.Pool.Free)), nil
	})

	// ---- Phase 10: continued seeded writes on surviving systems ----
	survivors := []string{"播出系统-主播出卷", "制作系统-素材卷", "应急广播-应急卷"}
	for i := 0; i < p.FinalFuzz; i++ {
		i := i
		s.AddStep(fmt.Sprintf("final-write-%02d", i+1), "ok", func(s *Script) (string, error) {
			key := survivors[s.RNG.Intn(len(survivors))]
			vv, err := s.Pool.GetVolumeView(s.volumeIDByName(key))
			if err != nil {
				return "", err
			}
			n := int64(1 + s.RNG.Int63n(8<<10))
			off := s.RNG.Int63n(vv.Claimed - n + 1)
			payload := s.randomPayload(int(n))
			if err := s.write(vv.ID, s.refs[vv.ID], off, payload); err != nil {
				return "", fmt.Errorf("收尾写失败: %w", err)
			}
			return fmt.Sprintf("%s 收尾写 @%d +%d B", key, off, n), nil
		})
	}
	s.AddStep("final-ledger", "ok", func(s *Script) (string, error) {
		lr := s.Pool.VerifyLedger()
		if !lr.OK {
			return "", fmt.Errorf("最终账本核对失败: %s", lr.ProblemString())
		}
		return fmt.Sprintf("最终账目一致: 盘已用 %s == 账本费用 %s; 卷实际数据 %s == 账本数据 %s; 记录 %d",
			store.HumanBytes(lr.DiskUsedSum), store.HumanBytes(lr.RecordChargeSum),
			store.HumanBytes(lr.DataBytesByVolumes), store.HumanBytes(lr.DataBytesByRecords), lr.Records), nil
	})
}

// volumeIDByName resolves a script volume's ID by its unique name.
func (s *Script) volumeIDByName(name string) string {
	snap := s.Pool.Snapshot()
	for _, v := range snap.Volumes {
		if v.Name == name {
			return v.ID
		}
	}
	// Deleting volume still appears? Snapshot includes all volumes (incl deleting)
	// because p.volumes still holds them until job done.
	for _, j := range snap.Jobs {
		if j.VolumeName == name {
			return j.VolumeID
		}
	}
	panic(fmt.Sprintf("script volume %q not found", name))
}
