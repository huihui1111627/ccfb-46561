package store

import (
	"fmt"
	"time"
)

// ReclaimJob is a background space-release job for a deleted volume.
// Deletion returns immediately; extents are released in batches so pool free
// space moves truthfully as the job progresses.
type ReclaimJob struct {
	ID            string   `json:"id"`
	VolumeID      string   `json:"volumeId"`
	VolumeName    string   `json:"volumeName"`
	RecIDs        []uint64 `json:"-"`
	TotalUnits    int      `json:"totalUnits"`
	ReleasedUnits int      `json:"releasedUnits"`
	TotalBytes    int64    `json:"totalBytes"` // data bytes held
	FreedBytes    int64    `json:"freedBytes"` // disk bytes returned (data + meta)
	Done          bool     `json:"done"`
	CreatedAt     int64    `json:"createdAt"`
}

// View returns the JSON DTO.
func (j *ReclaimJob) View() JobView {
	prog := 0.0
	if j.TotalUnits > 0 {
		prog = float64(j.ReleasedUnits) / float64(j.TotalUnits)
	}
	return JobView{
		ID: j.ID, VolumeID: j.VolumeID, VolumeName: j.VolumeName,
		TotalUnits: j.TotalUnits, ReleasedUnits: j.ReleasedUnits,
		TotalBytes: j.TotalBytes, FreedBytes: j.FreedBytes,
		Progress: prog, Done: j.Done, CreatedAt: j.CreatedAt,
	}
}

// DeleteVolume marks a volume deleted and creates a reclaim job. The call
// returns immediately with the job; blocks stay accounted until reclaimed.
func (p *Pool) DeleteVolume(id string) (*JobView, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.volumes[id]
	if !ok {
		return nil, wrap(ErrNotFound, "卷 %s 不存在", id)
	}
	if !v.Active {
		// Idempotent: return the existing job.
		for _, j := range p.jobs {
			if j.VolumeID == id && !j.Done {
				jv := j.View()
				return &jv, nil
			}
		}
	}

	v.Active = false
	v.Status = "deleting"

	ids := make([]uint64, 0, len(v.blocks))
	var dataBytes int64
	for _, r := range v.blocks {
		ids = append(ids, r.ID)
		r.State = RecReclaiming
		dataBytes += r.DataBytes
	}
	// Deterministic release order: by record id (allocation order).
	sortUint64s(ids)

	p.nextJob++
	job := &ReclaimJob{
		ID:         fmt.Sprintf("job-%04d", p.nextJob),
		VolumeID:   id,
		VolumeName: v.Name,
		RecIDs:     ids,
		TotalUnits: len(ids),
		TotalBytes: dataBytes,
		CreatedAt:  time.Now().UnixMilli(),
	}
	p.jobs[job.ID] = job

	p.addEventLocked("volume_delete", LevelWarn,
		fmt.Sprintf("卷 %q (%s) 已删除, 立即返回; %d 个块 (%s) 将在后台逐步释放",
			v.Name, v.System, job.TotalUnits, HumanBytes(dataBytes)),
		map[string]any{"volumeId": id, "jobId": job.ID, "units": job.TotalUnits, "bytes": dataBytes})
	p.evaluateAlarmsLocked()
	p.sampleLocked()
	jv := job.View()
	return &jv, nil
}

// ReclaimStep releases up to batch extents across pending jobs (oldest job
// first). It returns the number of extents actually released and whether all
// jobs are finished.
func (p *Pool) ReclaimStep(batch int) (released int, allDone bool) {
	if batch <= 0 {
		batch = p.cfg.ReclaimBatch
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	// Stable order by creation: map iteration is random, collect and sort.
	jobs := make([]*ReclaimJob, 0, len(p.jobs))
	for _, j := range p.jobs {
		jobs = append(jobs, j)
	}
	sortJobsByCreated(jobs)

	budget := batch
	for _, j := range jobs {
		if j.Done || budget <= 0 {
			continue
		}
		remain := j.TotalUnits - j.ReleasedUnits
		n := remain
		if n > budget {
			n = budget
		}
		base := j.ReleasedUnits
		for i := 0; i < n; i++ {
			rid := j.RecIDs[base+i]
			if r, ok := p.recs[rid]; ok {
				j.FreedBytes += r.Bytes
				// Detach the block from its volume so reads during release
				// see the freed unit as zero and the map stays balanced.
				if v, ok := p.volumes[j.VolumeID]; ok && r.Kind == RecData && r.Unit >= 0 {
					delete(v.blocks, r.Unit)
					if v.usedUnits > 0 {
						v.usedUnits--
					}
				}
				p.removeRecLocked(r)
			}
			released++
		}
		j.ReleasedUnits += n
		budget -= n

		if j.ReleasedUnits == j.TotalUnits {
			j.Done = true
			// Release the volume directory accounting record too.
			if v, ok := p.volumes[j.VolumeID]; ok {
				if v.metaRec != nil {
					p.removeRecLocked(v.metaRec)
					v.metaRec = nil
				}
				delete(p.volumes, j.VolumeID)
				delete(p.volSamples, j.VolumeID)
			}
			p.addEventLocked("reclaim_done", LevelInfo,
				fmt.Sprintf("卷 %q 的空间已全部释放: %d 个块, 归还 %s (含记账)",
					j.VolumeName, j.TotalUnits, HumanBytes(j.FreedBytes)),
				map[string]any{"jobId": j.ID, "volumeId": j.VolumeID, "freedBytes": j.FreedBytes})
		}
	}

	p.evaluateAlarmsLocked()
	p.sampleLocked()

	allDone = true
	for _, j := range p.jobs {
		if !j.Done {
			allDone = false
			break
		}
	}
	return released, allDone
}

// ReclaimAll releases every pending extent immediately (used by the self-test
// and the "release now" control).
func (p *Pool) ReclaimAll() int {
	total := 0
	for {
		n, done := p.ReclaimStep(1 << 30)
		total += n
		if done || n == 0 {
			return total
		}
	}
}

// PendingJobs returns active reclaim job views.
func (p *Pool) PendingJobs() []JobView {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []JobView
	for _, j := range p.jobs {
		if !j.Done {
			out = append(out, j.View())
		}
	}
	sortJobViews(out)
	return out
}

func sortUint64s(s []uint64) {
	// insertion sort is fine (jobs may hold thousands; use sort package via
	// small local wrapper to avoid another import cycle concerns).
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func sortJobsByCreated(jobs []*ReclaimJob) {
	for i := 1; i < len(jobs); i++ {
		for j := i; j > 0 && jobs[j].CreatedAt < jobs[j-1].CreatedAt; j-- {
			jobs[j], jobs[j-1] = jobs[j-1], jobs[j]
		}
	}
}

func sortJobViews(vs []JobView) {
	for i := 1; i < len(vs); i++ {
		for j := i; j > 0 && vs[j].CreatedAt > vs[j-1].CreatedAt; j-- {
			vs[j], vs[j-1] = vs[j-1], vs[j]
		}
	}
}
