// Package sim runs the fixed-seed narrative scenario inside the web server
// process on a paced ticker, so the dashboard shows the TV systems creating
// volumes, writing, hitting policy limits, expanding and deleting in real
// time. Each tick also drains a little reclaim work and samples history.
package sim

import (
	"math/rand"
	"sync"
	"time"

	"blkstore/internal/scenario"
	"blkstore/internal/store"
)

// Status is the runner state exposed to the UI.
type Status struct {
	Running        bool              `json:"running"`
	Paused         bool              `json:"paused"`
	Tick           int64             `json:"tick"`
	Step           int               `json:"step"`
	TotalSteps     int               `json:"totalSteps"`
	ScriptDone     bool              `json:"scriptDone"`
	IntervalMS     int               `json:"intervalMs"`
	ReclaimBatch   int               `json:"reclaimBatch"`
	LastStep       *scenario.StepLog `json:"lastStep,omitempty"`
	VerifyProblems []string          `json:"verifyProblems,omitempty"`
	AmbientWrites  int64             `json:"ambientWrites"`
}

// Runner drives one live scenario pool.
type Runner struct {
	mu       sync.Mutex
	tickMu   sync.Mutex // serializes beats from the ticker and manual "step"
	script   *scenario.Script
	rng      *rand.Rand
	interval time.Duration

	ticker *time.Ticker
	stopCh chan struct{}
	wg     sync.WaitGroup
	alive  bool
	paused bool

	tickCount      int64
	ambientWrites  int64
	reclaimBatch   int
	lastLog        *scenario.StepLog
	verifyProblems []string
}

// NewRunner creates a runner with the default deterministic profile.
func NewRunner() *Runner {
	r := &Runner{
		interval:     700 * time.Millisecond,
		reclaimBatch: 16,
		rng:          rand.New(rand.NewSource(987654321)),
	}
	r.resetLocked()
	return r
}

func (r *Runner) resetLocked() {
	r.script = scenario.New(scenario.DefaultProfile())
	r.tickCount = 0
	r.ambientWrites = 0
	r.lastLog = nil
	r.verifyProblems = nil
}

// Pool returns the live pool (safe for concurrent store API use).
func (r *Runner) Pool() *store.Pool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.script.Pool
}

// Status returns a snapshot of runner state.
func (r *Runner) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := Status{
		Running:       r.alive,
		Paused:        r.paused,
		Tick:          r.tickCount,
		IntervalMS:    int(r.interval / time.Millisecond),
		ReclaimBatch:  r.reclaimBatch,
		AmbientWrites: r.ambientWrites,
		ScriptDone:    r.script.Done(),
	}
	if r.lastLog != nil {
		l := *r.lastLog
		st.LastStep = &l
	}
	if r.verifyProblems != nil {
		st.VerifyProblems = append([]string(nil), r.verifyProblems...)
	}
	if r.script != nil {
		st.Step, st.TotalSteps = r.script.Progress()
	}
	return st
}

// Start launches the tick loop (idempotent).
func (r *Runner) Start() {
	r.mu.Lock()
	if r.alive {
		r.mu.Unlock()
		return
	}
	r.alive = true
	r.paused = false
	r.ticker = time.NewTicker(r.interval)
	r.stopCh = make(chan struct{})
	r.wg.Add(1)
	go r.loop()
	r.mu.Unlock()
}

// Stop halts the tick loop.
func (r *Runner) Stop() {
	r.mu.Lock()
	if !r.alive {
		r.mu.Unlock()
		return
	}
	close(r.stopCh)
	r.alive = false
	t := r.ticker
	r.mu.Unlock()
	if t != nil {
		t.Stop()
	}
	r.wg.Wait()
}

// SetPaused pauses or resumes automatic ticks.
func (r *Runner) SetPaused(paused bool) {
	r.mu.Lock()
	r.paused = paused
	r.mu.Unlock()
}

// Reset rebuilds the scenario and pool (keeps the loop running).
func (r *Runner) Reset() {
	r.mu.Lock()
	r.resetLocked()
	r.paused = false
	r.mu.Unlock()
}

// Control handles UI actions.
func (r *Runner) Control(action string) Status {
	switch action {
	case "start", "resume":
		r.SetPaused(false)
		r.Start()
	case "pause":
		r.SetPaused(true)
	case "step":
		r.TickOnce()
	case "reset":
		r.Reset()
	}
	return r.Status()
}

func (r *Runner) loop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.ticker.C:
			r.mu.Lock()
			paused := r.paused
			r.mu.Unlock()
			if paused {
				continue
			}
			r.TickOnce()
		}
	}
}

// TickOnce performs one simulation beat: drain reclaim a little, advance one
// script step (or ambient writes after the script finishes), verify and sample.
// Beats are serialized so a manual "step" cannot race the automatic ticker.
func (r *Runner) TickOnce() Status {
	r.tickMu.Lock()
	defer r.tickMu.Unlock()

	r.mu.Lock()
	sc := r.script
	batch := r.reclaimBatch
	r.mu.Unlock()

	// Background reclamation progresses every beat so deletes release space
	// visibly over many ticks.
	sc.Pool.ReclaimStep(batch)

	if !sc.Done() {
		log := sc.Advance()
		// The live process continuously cross-checks the same invariants the
		// CLI suite checks exhaustively.
		_, _, problems := sc.Verify()
		r.mu.Lock()
		l := log
		r.lastLog = &l
		r.verifyProblems = problems
		r.tickCount++
		r.mu.Unlock()
	} else {
		r.ambientBeat(sc.Pool)
		r.mu.Lock()
		r.tickCount++
		r.mu.Unlock()
	}
	sc.Pool.Sample()
	return r.Status()
}

// ambientBeat keeps the dashboard alive after the scripted narrative ends:
// occasional small seeded writes to random surviving volumes.
func (r *Runner) ambientBeat(p *store.Pool) {
	snap := p.Snapshot()
	var active []store.VolumeView
	for _, v := range snap.Volumes {
		if v.Active {
			active = append(active, v)
		}
	}
	if len(active) == 0 {
		return
	}
	r.mu.Lock()
	rv := r.rng
	r.mu.Unlock()
	v := active[rv.Intn(len(active))]
	n := int64(1 + rv.Int63n(8<<10))
	if n > v.Claimed {
		n = v.Claimed
	}
	off := rv.Int63n(v.Claimed - n + 1)
	payload := store.WritePattern(rv.Int63(), int(n))
	if err := p.WriteVolume(v.ID, off, payload); err == nil {
		r.mu.Lock()
		r.ambientWrites++
		r.mu.Unlock()
	}
}
