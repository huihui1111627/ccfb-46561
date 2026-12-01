package store

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// Disk is one physical disk in the pool. Used includes both volume data
// extents and the accounting bytes charged to those extents.
type Disk struct {
	ID      string `json:"id"`
	Cap     int64  `json:"cap"`
	Used    int64  `json:"used"`
	AddedAt int64  `json:"addedAt"`
}

// Free returns remaining bytes on the disk.
func (d *Disk) Free() int64 { return d.Cap - d.Used }

// RecState is the lifecycle state of a ledger record.
type RecState int

const (
	RecLive RecState = iota
	RecReclaiming
)

// RecKind distinguishes volume data extents from volume directory records.
type RecKind int

const (
	RecData RecKind = iota
	RecVolumeMeta
)

// Rec is one allocation ledger row. A data record consumes DataBytes of
// volume payload plus MetaBytes of pool accounting space; both are charged
// against its disk (accounting itself occupies pool space).
type Rec struct {
	ID        uint64   `json:"id"`
	Kind      RecKind  `json:"kind"`
	State     RecState `json:"state"`
	VolumeID  string   `json:"volumeId"`
	Unit      int64    `json:"unit"` // logical allocation-unit index; -1 for volume meta
	DiskID    string   `json:"diskId"`
	DataBytes int64    `json:"dataBytes"`
	MetaBytes int64    `json:"metaBytes"`
	Bytes     int64    `json:"bytes"` // total disk charge = DataBytes + MetaBytes
	data      []byte   // backing bytes for data records (never serialized)
}

// Alarm levels.
const (
	LevelWarn     = "warn"
	LevelCritical = "critical"
	LevelInfo     = "info"
)

// Alarm is a deduplicated, stateful alarm.
type Alarm struct {
	Key       string `json:"key"`
	Level     string `json:"level"`
	Title     string `json:"title"`
	Message   string `json:"message"`
	RaisedAt  int64  `json:"raisedAt"`
	UpdatedAt int64  `json:"updatedAt"`
	Active    bool   `json:"active"`
	Count     int    `json:"count"`
}

// Event is an immutable log entry.
type Event struct {
	Seq     uint64         `json:"seq"`
	Time    int64          `json:"time"`
	Kind    string         `json:"kind"`
	Level   string         `json:"level"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// PoolSample is one pool history point.
type PoolSample struct {
	T          int64   `json:"t"`
	Cap        int64   `json:"cap"`
	Used       int64   `json:"used"`
	DataUsed   int64   `json:"dataUsed"`
	MetaUsed   int64   `json:"metaUsed"`
	Free       int64   `json:"free"`
	UsageRatio float64 `json:"usageRatio"`
	OCRatio    float64 `json:"ocRatio"`
}

// VolSample is one per-volume history point.
type VolSample struct {
	T       int64 `json:"t"`
	Claimed int64 `json:"claimed"`
	Used    int64 `json:"used"`
}

const (
	maxEvents  = 300
	maxSamples = 360
	maxVolPts  = 240
)

// Pool is the storage pool: disks, allocation ledger, volumes, alarms, events,
// history and the background reclaimer state. All methods are goroutine-safe.
type Pool struct {
	mu sync.Mutex

	cfg Config
	rng *rand.Rand

	disks     []*Disk
	disksByID map[string]*Disk

	recs    map[uint64]*Rec
	nextRec uint64
	nextVol int
	nextJob int
	nextSeq uint64

	volumes map[string]*Volume
	jobs    map[string]*ReclaimJob

	alarms map[string]*Alarm
	events []Event

	samples    []PoolSample
	volSamples map[string][]VolSample

	sparesLeft int
	spareTotal int
	expansions int

	// stats
	Writes int64 `json:"-"`
}

// NewPool creates a pool with the given initial disk capacities and policy.
func NewPool(cfg Config, diskCaps []int64) (*Pool, error) {
	if cfg.MaxOvercommit <= 0 {
		cfg = DefaultConfig()
	}
	if cfg.MetaRecordBytes <= 0 {
		cfg.MetaRecordBytes = 64
	}
	if cfg.VolumeMetaBytes <= 0 {
		cfg.VolumeMetaBytes = 256
	}
	if cfg.ReclaimBatch <= 0 {
		cfg.ReclaimBatch = 32
	}
	if cfg.AlarmHysteresis <= 0 || cfg.AlarmHysteresis >= 1 {
		cfg.AlarmHysteresis = 0.05
	}
	if len(diskCaps) == 0 {
		return nil, wrap(ErrBadRequest, "pool needs at least one disk")
	}
	p := &Pool{
		cfg:        cfg,
		rng:        rand.New(rand.NewSource(cfg.Seed)),
		disksByID:  map[string]*Disk{},
		recs:       map[uint64]*Rec{},
		volumes:    map[string]*Volume{},
		jobs:       map[string]*ReclaimJob{},
		alarms:     map[string]*Alarm{},
		volSamples: map[string][]VolSample{},
		sparesLeft: cfg.SpareDisks,
		spareTotal: cfg.SpareDisks,
	}
	now := time.Now().UnixMilli()
	for i, cap := range diskCaps {
		if cap <= 0 {
			return nil, wrap(ErrBadRequest, "disk %d has non-positive capacity", i+1)
		}
		d := &Disk{ID: fmt.Sprintf("disk-%d", i+1), Cap: cap, AddedAt: now}
		p.disks = append(p.disks, d)
		p.disksByID[d.ID] = d
	}
	p.addEventLocked("pool_init", LevelInfo,
		fmt.Sprintf("存储池初始化: %d 块盘, 总容量 %s, 超配上限 %.2fx, 备用盘 %d 块",
			len(p.disks), HumanBytes(p.capacityLocked()), cfg.MaxOvercommit, p.sparesLeft),
		map[string]any{"disks": diskCaps})
	p.sampleLocked()
	return p, nil
}

// Config returns a copy of the current policy.
func (p *Pool) Config() Config {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cfg
}

// UpdateConfig applies a patch at runtime.
func (p *Pool) UpdateConfig(patch Patch) Config {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cfg = p.cfg.ApplyPatch(patch)
	p.addEventLocked("config_update", LevelInfo, "存储池策略已更新", map[string]any{
		"maxOvercommit": p.cfg.MaxOvercommit,
		"highWatermark": p.cfg.HighWatermark,
		"expandRatio":   p.cfg.ExpandRatio,
		"spareDisks":    p.cfg.SpareDisks,
		"metaCapacity":  p.cfg.MetaCapacity,
	})
	p.evaluateAlarmsLocked()
	return p.cfg
}

// AddSpare adds one spare disk to the shelf (manual replenishment).
func (p *Pool) AddSpare(count int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if count <= 0 {
		count = 1
	}
	p.sparesLeft += count
	p.spareTotal += count
	p.addEventLocked("spare_added", LevelInfo, fmt.Sprintf("备用盘上架 %d 块, 剩余备用盘 %d 块", count, p.sparesLeft), nil)
	p.evaluateAlarmsLocked()
	return p.sparesLeft
}

// ---- accounting helpers (caller holds p.mu) ----

func (p *Pool) capacityLocked() int64 {
	var c int64
	for _, d := range p.disks {
		c += d.Cap
	}
	return c
}

func (p *Pool) usedLocked() int64 {
	var u int64
	for _, d := range p.disks {
		u += d.Used
	}
	return u
}

func (p *Pool) freeLocked() int64 { return p.capacityLocked() - p.usedLocked() }

func (p *Pool) dataUsedLocked() int64 {
	var u int64
	for _, r := range p.recs {
		if r.Kind == RecData {
			u += r.DataBytes
		}
	}
	return u
}

func (p *Pool) metaUsedLocked() int64 {
	var u int64
	for _, r := range p.recs {
		u += r.MetaBytes
	}
	return u
}

func (p *Pool) usageRatioLocked() float64 {
	c := p.capacityLocked()
	if c <= 0 {
		return 0
	}
	return float64(p.usedLocked()) / float64(c)
}

func (p *Pool) overcommitClaimedLocked() int64 {
	var c int64
	for _, v := range p.volumes {
		if v.Active {
			c += v.Claimed
		}
	}
	return c
}

func (p *Pool) overcommitRatioLocked() float64 {
	c := p.capacityLocked()
	if c <= 0 {
		return 0
	}
	return float64(p.overcommitClaimedLocked()) / float64(c)
}

func (p *Pool) metaRatioLocked() float64 {
	if p.cfg.MetaCapacity <= 0 {
		return 0
	}
	return float64(p.metaUsedLocked()) / float64(p.cfg.MetaCapacity)
}

// ---- events / alarms ----

func (p *Pool) addEventLocked(kind, level, msg string, details map[string]any) Event {
	p.nextSeq++
	e := Event{Seq: p.nextSeq, Time: time.Now().UnixMilli(), Kind: kind, Level: level, Message: msg, Details: details}
	p.events = append(p.events, e)
	if len(p.events) > maxEvents {
		p.events = p.events[len(p.events)-maxEvents:]
	}
	return e
}

// NoteEvent appends a custom event from the simulation driver.
func (p *Pool) NoteEvent(kind, level, msg string, details map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addEventLocked(kind, level, msg, details)
}

func (p *Pool) raiseAlarmLocked(key, level, title, msg string) {
	now := time.Now().UnixMilli()
	if a, ok := p.alarms[key]; ok {
		a.Active = true
		a.Level = level
		a.Title = title
		a.Message = msg
		a.UpdatedAt = now
		a.Count++
		return
	}
	a := &Alarm{Key: key, Level: level, Title: title, Message: msg, RaisedAt: now, UpdatedAt: now, Active: true, Count: 1}
	p.alarms[key] = a
	p.addEventLocked("alarm_raise", level, "告警: "+title+" — "+msg, map[string]any{"key": key})
}

func (p *Pool) clearAlarmLocked(key string) {
	if a, ok := p.alarms[key]; ok && a.Active {
		a.Active = false
		a.UpdatedAt = time.Now().UnixMilli()
		p.addEventLocked("alarm_clear", LevelInfo, "告警解除: "+a.Title, map[string]any{"key": key})
	}
}

// RefreshAlarms re-evaluates all alarm conditions and auto-expansion.
func (p *Pool) RefreshAlarms() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.checkAutoExpandLocked()
	p.evaluateAlarmsLocked()
	p.sampleLocked()
}

func (p *Pool) evaluateAlarmsLocked() {
	ratio := p.usageRatioLocked()
	hwm := p.cfg.HighWatermark
	if ratio >= hwm {
		p.raiseAlarmLocked("data-high", LevelWarn, "存储池数据用量过高",
			fmt.Sprintf("已用 %s / %s (%.1f%%), 达到阈值 %.0f%%",
				HumanBytes(p.usedLocked()), HumanBytes(p.capacityLocked()), ratio*100, hwm*100))
	} else if ratio < hwm-p.cfg.AlarmHysteresis {
		p.clearAlarmLocked("data-high")
	}

	if ratio >= hwm && p.sparesLeft <= 0 {
		p.raiseAlarmLocked("spare-exhausted", LevelCritical, "备用盘已用完",
			fmt.Sprintf("用量 %.1f%% 仍高于阈值 %.0f%%, 且没有备用盘可以扩容, 请尽快添置磁盘或删除/回收数据",
				ratio*100, hwm*100))
	} else {
		p.clearAlarmLocked("spare-exhausted")
	}

	mr := p.metaRatioLocked()
	mh := p.cfg.MetaHighWater
	switch {
	case mr >= 1:
		p.raiseAlarmLocked("meta-full", LevelCritical, "记账空间已满",
			fmt.Sprintf("记账已用 %s / 配额 %s (%.1f%%); 新卷/新块记账将被拒绝, 已有数据仍可正常读取",
				HumanBytes(p.metaUsedLocked()), HumanBytes(p.cfg.MetaCapacity), mr*100))
		p.raiseAlarmLocked("meta-high", LevelWarn, "记账空间接近上限",
			fmt.Sprintf("记账用量 %.1f%%", mr*100))
	case mr >= mh:
		p.raiseAlarmLocked("meta-high", LevelWarn, "记账空间接近上限",
			fmt.Sprintf("记账已用 %s / %s (%.1f%%), 阈值 %.0f%%",
				HumanBytes(p.metaUsedLocked()), HumanBytes(p.cfg.MetaCapacity), mr*100, mh*100))
		p.clearAlarmLocked("meta-full")
	default:
		p.clearAlarmLocked("meta-high")
		p.clearAlarmLocked("meta-full")
	}

	if p.overcommitRatioLocked() > p.cfg.MaxOvercommit+1e-9 {
		p.raiseAlarmLocked("overcommit-exceeded", LevelWarn, "超配比例超过策略上限",
			fmt.Sprintf("声称总和 %s / 池容量 %s = %.2fx, 上限 %.2fx",
				HumanBytes(p.overcommitClaimedLocked()), HumanBytes(p.capacityLocked()),
				p.overcommitRatioLocked(), p.cfg.MaxOvercommit))
	} else {
		p.clearAlarmLocked("overcommit-exceeded")
	}
}

// ---- history sampling ----

// Sample appends a history point for the pool and all volumes.
func (p *Pool) Sample() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sampleLocked()
}

func (p *Pool) sampleLocked() {
	s := PoolSample{
		T:          time.Now().UnixMilli(),
		Cap:        p.capacityLocked(),
		Used:       p.usedLocked(),
		DataUsed:   p.dataUsedLocked(),
		MetaUsed:   p.metaUsedLocked(),
		Free:       p.freeLocked(),
		UsageRatio: p.usageRatioLocked(),
		OCRatio:    p.overcommitRatioLocked(),
	}
	p.samples = append(p.samples, s)
	if len(p.samples) > maxSamples {
		p.samples = p.samples[len(p.samples)-maxSamples:]
	}
	for _, v := range p.volumes {
		vs := VolSample{T: s.T, Claimed: v.Claimed, Used: v.UsedBytes()}
		p.volSamples[v.ID] = append(p.volSamples[v.ID], vs)
		if len(p.volSamples[v.ID]) > maxVolPts {
			p.volSamples[v.ID] = p.volSamples[v.ID][len(p.volSamples[v.ID])-maxVolPts:]
		}
	}
}

// ---- snapshot DTOs ----

// DiskView is the JSON view of a disk.
type DiskView struct {
	ID        string  `json:"id"`
	Cap       int64   `json:"cap"`
	Used      int64   `json:"used"`
	Free      int64   `json:"free"`
	UsedRatio float64 `json:"usedRatio"`
	AddedAt   int64   `json:"addedAt"`
}

// PoolView is the JSON view of pool accounting.
type PoolView struct {
	Capacity          int64        `json:"capacity"`
	Used              int64        `json:"used"`
	DataUsed          int64        `json:"dataUsed"`
	MetaUsed          int64        `json:"metaUsed"`
	Free              int64        `json:"free"`
	UsageRatio        float64      `json:"usageRatio"`
	MetaCapacity      int64        `json:"metaCapacity"`
	MetaFree          int64        `json:"metaFree"`
	MetaRatio         float64      `json:"metaRatio"`
	OvercommitClaimed int64        `json:"overcommitClaimed"`
	OvercommitRatio   float64      `json:"overcommitRatio"`
	MaxOvercommit     float64      `json:"maxOvercommit"`
	OvercommitCeiling int64        `json:"overcommitCeiling"`
	HighWatermark     float64      `json:"highWatermark"`
	MetaHighWater     float64      `json:"metaHighWater"`
	ExpandRatio       float64      `json:"expandRatio"`
	SparesLeft        int          `json:"sparesLeft"`
	SpareTotal        int          `json:"spareTotal"`
	Expansions        int          `json:"expansions"`
	Disks             []DiskView   `json:"disks"`
	Samples           []PoolSample `json:"samples"`
}

// VolumeView is the JSON view of a volume.
type VolumeView struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	System      string      `json:"system"`
	Unit        int64       `json:"unit"`
	Claimed     int64       `json:"claimed"`
	Used        int64       `json:"used"`
	UsedUnits   int64       `json:"usedUnits"`
	PhysCap     int64       `json:"physCap"`
	Guaranteed  bool        `json:"guaranteed"`
	Active      bool        `json:"active"`
	Status      string      `json:"status"`
	CreatedAt   int64       `json:"createdAt"`
	Utilization float64     `json:"utilization"`
	Trend       []VolSample `json:"trend"`
}

// JobView is the JSON view of a background reclaim job.
type JobView struct {
	ID            string  `json:"id"`
	VolumeID      string  `json:"volumeId"`
	VolumeName    string  `json:"volumeName"`
	TotalUnits    int     `json:"totalUnits"`
	ReleasedUnits int     `json:"releasedUnits"`
	TotalBytes    int64   `json:"totalBytes"`
	FreedBytes    int64   `json:"freedBytes"`
	Progress      float64 `json:"progress"`
	Done          bool    `json:"done"`
	CreatedAt     int64   `json:"createdAt"`
}

// Snapshot is the full dashboard state.
type Snapshot struct {
	Now     int64        `json:"now"`
	Config  Config       `json:"config"`
	Pool    PoolView     `json:"pool"`
	Volumes []VolumeView `json:"volumes"`
	Jobs    []JobView    `json:"jobs"`
	Alarms  []Alarm      `json:"alarms"`
	Events  []Event      `json:"events"`
}

// Snapshot builds a consistent dashboard snapshot.
func (p *Pool) Snapshot() Snapshot {
	p.mu.Lock()
	defer p.mu.Unlock()

	pv := PoolView{
		Capacity:          p.capacityLocked(),
		Used:              p.usedLocked(),
		DataUsed:          p.dataUsedLocked(),
		MetaUsed:          p.metaUsedLocked(),
		Free:              p.freeLocked(),
		UsageRatio:        p.usageRatioLocked(),
		MetaCapacity:      p.cfg.MetaCapacity,
		MetaFree:          p.cfg.MetaCapacity - p.metaUsedLocked(),
		MetaRatio:         p.metaRatioLocked(),
		OvercommitClaimed: p.overcommitClaimedLocked(),
		OvercommitRatio:   p.overcommitRatioLocked(),
		MaxOvercommit:     p.cfg.MaxOvercommit,
		OvercommitCeiling: int64(float64(p.capacityLocked()) * p.cfg.MaxOvercommit),
		HighWatermark:     p.cfg.HighWatermark,
		MetaHighWater:     p.cfg.MetaHighWater,
		ExpandRatio:       p.cfg.ExpandRatio,
		SparesLeft:        p.sparesLeft,
		SpareTotal:        p.spareTotal,
		Expansions:        p.expansions,
		Disks:             []DiskView{},
		Samples:           append([]PoolSample{}, p.samples...),
	}
	for _, d := range p.disks {
		pv.Disks = append(pv.Disks, DiskView{
			ID: d.ID, Cap: d.Cap, Used: d.Used, Free: d.Free(),
			UsedRatio: float64(d.Used) / float64(d.Cap), AddedAt: d.AddedAt,
		})
	}

	vols := []VolumeView{}
	for _, v := range p.volumes {
		trend := p.volSamples[v.ID]
		vv := VolumeView{
			ID: v.ID, Name: v.Name, System: v.System, Unit: v.Unit,
			Claimed: v.Claimed, Used: v.UsedBytes(), UsedUnits: v.usedUnits,
			PhysCap: v.PhysCapacity(), Guaranteed: v.Guaranteed, Active: v.Active,
			Status: v.Status, CreatedAt: v.CreatedAt,
			Utilization: float64(v.UsedBytes()) / float64(v.Claimed),
			Trend:       append([]VolSample{}, trend...),
		}
		vols = append(vols, vv)
	}
	sort.Slice(vols, func(i, j int) bool { return vols[i].CreatedAt < vols[j].CreatedAt })

	jobs := []JobView{}
	for _, j := range p.jobs {
		jobs = append(jobs, j.View())
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].CreatedAt > jobs[j].CreatedAt })

	alarms := []Alarm{}
	for _, a := range p.alarms {
		if a.Active {
			alarms = append(alarms, *a)
		}
	}
	sort.Slice(alarms, func(i, j int) bool {
		// critical first, then newest
		if alarms[i].Level != alarms[j].Level {
			return alarms[i].Level == LevelCritical
		}
		return alarms[i].RaisedAt > alarms[j].RaisedAt
	})

	events := append([]Event{}, p.events...)
	sort.Slice(events, func(i, j int) bool { return events[i].Seq > events[j].Seq })
	if len(events) > 120 {
		events = events[:120]
	}

	return Snapshot{Now: time.Now().UnixMilli(), Config: p.cfg, Pool: pv, Volumes: vols, Jobs: jobs, Alarms: alarms, Events: events}
}

// ActiveVolumeIDs returns the IDs of active (non-deleting) volumes.
func (p *Pool) ActiveVolumeIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var ids []string
	for _, v := range p.volumes {
		if v.Active {
			ids = append(ids, v.ID)
		}
	}
	return ids
}
