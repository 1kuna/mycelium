package myce

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// BusyPercent is allocation occupancy: GPU-hours assigned to started work over
// observed online time. It is not device utilization.
type UsageSummary struct {
	Name        string  `json:"name"`
	GPUHours    float64 `json:"gpu_hours"`
	BusyPercent float64 `json:"busy_percent"`
	IdleHours   float64 `json:"idle_hours"`
}

// ProjectUsage has no occupancy: a project has no observed-time denominator.
type ProjectUsage struct {
	Name     string  `json:"name"`
	GPUHours float64 `json:"gpu_hours"`
}

type DailyUsage struct {
	Date     string  `json:"date"`
	Project  string  `json:"project,omitempty"`
	Machine  string  `json:"machine,omitempty"`
	GPUHours float64 `json:"gpu_hours"`
	// Allocation occupancy, on machine rows only.
	BusyPercent *float64 `json:"busy_percent,omitempty" jsonschema:"nullable"`
}
type UsageReport struct {
	Since    time.Time      `json:"since"`
	Until    time.Time      `json:"until"`
	Projects []ProjectUsage `json:"projects"`
	Machines []UsageSummary `json:"machines"`
	Daily    []DailyUsage   `json:"daily"`
}
type usageSample struct {
	At                            int64
	Span                          int
	Machine, Device, Project, Job string
	// Tier/family/Fair are internal fairness dimensions; reporting keeps its
	// existing started-work GPU-hour semantics.
	Tier, Family                 string
	Fair                         float64
	FairAllocation               string
	Busy, Idle, Memory, Observed float64
}

// targetUsage is one target's allocations, read by planner fairness and
// physical recording. Simultaneous work is attributed equally: one device
// never contributes more than one GPU-second per second.
func (q *Queue) targetUsage(m *Machine) []usageSample {
	rows := []usageSample{}
	active, allocated := 0, 0
	for _, j := range q.liveJobs() {
		if (batchOnTarget(j, m) || m.Devices != nil && m.GPU == "cpu" && j.Machine == m.ID && j.Spec.Needs.cpuOnly()) && batchReservesCapacity(j) {
			busy, fair := 0.0, 1.0
			if j.Spec.Needs.cpuOnly() {
				fair = float64(jobCPUCharge(j, m))
			}
			if j.StartedAt != nil && !j.Spec.Needs.cpuOnly() {
				busy = 1
				active++
			}
			rows = append(rows, usageSample{FairAllocation: fairAllocationKey(m, j.ID, fmt.Sprint(j.Attempt)), Project: j.Spec.Project, Job: j.ID, Memory: j.Spec.Needs.MemoryGB, Busy: busy, Fair: fair, Tier: q.priorityMatch(j.Spec).Tier, Family: fairResourceFamily(j.Spec)})
			if !j.Spec.Needs.cpuOnly() {
				allocated++
			}
		}
	}
	if active > 0 {
		for i := range rows {
			rows[i].Busy /= float64(active)
			rows[i].Observed = rows[i].Busy
		}
	}
	if active == 0 && m.GPU != "cpu" {
		rows = append(rows, usageSample{Idle: 1, Observed: 1})
	}
	for i := range rows {
		if allocated > 0 && rows[i].Family != "cpu" {
			rows[i].Fair /= float64(allocated)
		}
		rows[i].Machine = m.ID
		rows[i].Device = m.Device
	}
	return rows
}

func (q *Queue) accountUsage(now time.Time) {
	from := q.s.UsageAt
	if from.IsZero() || now.Before(from) {
		q.s.UsageAt = now
		return
	}
	if q.s.FairUsage == nil {
		q.s.FairUsage = map[string]FairUsage{}
	}
	q.accountFairHistory(from, now)
	if !now.After(from) {
		return
	}
	// Record physical cards, never synthetic placement groups.
	var targets []*Machine
	for _, m := range q.s.Machines {
		targets = append(targets, q.machineTargets(m)...)
	}
	for _, m := range targets {
		if m.Gone || q.unreported[m.ID] || m.MemoryError != "" {
			continue
		}
		// Heartbeats define observation coverage. Unknown outage time is not idle.
		end := minTime(now, m.LastSeen.Add(q.machineLossTimeout(m.ID)))
		if !end.After(from) {
			continue
		}
		rows := q.targetUsage(m)
		for start := from; start.Before(end); {
			stop := minTime(end, start.Truncate(time.Minute).Add(time.Minute))
			seconds := stop.Sub(start).Seconds()
			for _, r := range rows {
				r.At = start.Truncate(time.Minute).Unix()
				r.Span = 60
				r.Busy *= seconds
				r.Idle *= seconds
				r.Memory *= seconds
				r.Observed *= seconds
				q.usageWrites = append(q.usageWrites, r)
			}
			start = stop
		}
	}
	q.s.UsageAt = now

}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Encode the group's changed rows off the physical lock, then commit them.
// Usage samples are bookkeeping: only a maintenance tick's group records them,
// so worker and client commits carry their own rows and the root alone.
func (q *Queue) persistUsage() error {
	var batch queueWriteBatch
	var next *queuePersistenceUpdate
	var stateRecord *readRecord
	var samples []usageSample
	if q.usageFlush {
		samples = q.usageWrites
	}
	prepare := func() error {
		// The table adds every write into its bucket, so one row per key.
		type bucket struct {
			at                            int64
			span                          int
			machine, device, project, job string
		}
		rows := map[bucket]*usageSample{}
		var order []*usageSample
		for _, r := range samples {
			k := bucket{r.At, r.Span, r.Machine, r.Device, r.Project, r.Job}
			if o := rows[k]; o != nil {
				o.Busy, o.Idle, o.Memory, o.Observed = o.Busy+r.Busy, o.Idle+r.Idle, o.Memory+r.Memory, o.Observed+r.Observed
				continue
			}
			rows[k] = &r
			order = append(order, &r)
		}
		for _, r := range order {
			// The model and pinned columns stay for the previous release's reader.
			batch.add(`INSERT INTO usage_samples VALUES(?,?,?,?,?,?,'',?,?,0,?,?) ON CONFLICT(at,span,machine,device,project,job,model) DO UPDATE SET busy=busy+excluded.busy,idle=idle+excluded.idle,memory_seconds=memory_seconds+excluded.memory_seconds,observed=observed+excluded.observed`, r.At, r.Span, r.Machine, r.Device, r.Project, r.Job, r.Busy, r.Idle, r.Memory, r.Observed)
		}
		if err := q.memoryEvidencePending.prepareWrite(&batch); err != nil {
			return err
		}
		var err error
		next, err = q.prepareStateWrite(&batch)
		if err == nil && q.readRoot != nil {
			if _, changed := next.records["state"]; changed {
				stateRecord = q.preparePublishedStateRoot()
			}
		}
		return err
	}
	if err := q.withoutQueueMutex(prepare); err != nil {
		return err
	}
	if err := q.commitRows(context.Background(), &batch, true); err != nil {
		return err
	}
	if q.usageFlush {
		q.usageWrites, q.usageFlush = nil, false
	}
	if q.memoryEvidencePending != nil {
		q.memoryEvidencePending.writes = nil
		q.memoryEvidencePending.gpuSharingWrites = nil
		q.memoryEvidence = q.memoryEvidencePending
	}
	if q.persisted == nil {
		q.persisted = map[string][]byte{}
	}
	q.commitPersistenceRoot(next)
	for key, value := range next.records {
		if key != "state" {
			if cold, ok := q.coldRecords[key]; ok {
				q.replaceEvidenceBytes(cold.size, len(value))
				if strings.HasPrefix(key, "jobs/") {
					q.enqueueEvidence(key)
				}
			} else {
				q.noteEvidenceRecord(key, q.persisted[key], value)
			}
		}
		delete(q.coldRecords, key)
		if value == nil {
			delete(q.persisted, key)
		} else {
			q.persisted[key] = value
		}
	}
	if q.readRoot == nil {
		q.publishReadRecords(q.persisted)
	} else {
		q.publishReadRecordChanges(next.records, stateRecord)
	}
	return nil
}

// readUsage is the last seven days of started-work GPU-hours from the usage
// table: per project, per machine with allocation occupancy, and per day.
func readUsage(ctx context.Context, db *sql.DB, now time.Time) (UsageReport, error) {
	since := now.Add(-7 * 24 * time.Hour)
	out := UsageReport{Since: since, Until: now, Projects: []ProjectUsage{}, Machines: []UsageSummary{}, Daily: []DailyUsage{}}
	rows, e := db.QueryContext(ctx, `SELECT at,span,machine,device,project,busy,observed FROM usage_samples WHERE at+span>? AND at<?`, since.Unix(), now.Unix()+1)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	projects := map[string]*ProjectUsage{}
	machines := map[string]*UsageSummary{}
	days := map[string]*DailyUsage{}
	coverage := map[string]float64{}
	dayCoverage := map[string]float64{}
	// Observation coverage is per bucket and physical card.
	type bucketKey struct {
		at              int64
		span            int
		machine, device string
	}
	cards := map[bucketKey]usageSample{}
	for rows.Next() {
		var r usageSample
		if e = rows.Scan(&r.At, &r.Span, &r.Machine, &r.Device, &r.Project, &r.Busy, &r.Observed); e != nil {
			return out, e
		}
		// Boundary buckets are proportional estimates (hourly after downsampling).
		overlap := minTime(now, time.Unix(r.At+int64(r.Span), 0)).Sub(maxTime(since, time.Unix(r.At, 0))).Seconds()
		factor := max(0, min(1, overlap/float64(r.Span)))
		// Current partial minute has actual seconds, so do not scale its end again.
		if r.At >= since.Unix() {
			factor = 1
		}
		r.Busy *= factor
		r.Observed *= factor
		key := bucketKey{r.At, r.Span, r.Machine, r.Device}
		card := cards[key]
		card.Busy += r.Busy
		card.Observed += r.Observed
		cards[key] = card
		if r.Project != "" {
			date := time.Unix(r.At, 0).UTC().Format("2006-01-02")
			p := projects[r.Project]
			if p == nil {
				p = &ProjectUsage{Name: r.Project}
				projects[r.Project] = p
			}
			p.GPUHours += r.Busy / 3600
			pk := date + "/project/" + r.Project
			d := days[pk]
			if d == nil {
				d = &DailyUsage{Date: date, Project: r.Project}
				days[pk] = d
			}
			d.GPUHours += r.Busy / 3600
		}
	}
	if e = rows.Err(); e != nil {
		return out, e
	}
	for key, sample := range cards {
		if sample.Observed == 0 && sample.Busy == 0 {
			continue
		} // CPU rows.
		busy := min(sample.Busy, sample.Observed)
		m := machines[key.machine]
		if m == nil {
			m = &UsageSummary{Name: key.machine}
			machines[key.machine] = m
		}
		m.GPUHours += busy / 3600
		m.IdleHours += max(0, sample.Observed-busy) / 3600
		coverage[key.machine] += sample.Observed
		date := time.Unix(key.at, 0).UTC().Format("2006-01-02")
		mk := date + "/machine/" + key.machine
		d := days[mk]
		if d == nil {
			d = &DailyUsage{Date: date, Machine: key.machine}
			days[mk] = d
		}
		d.GPUHours += busy / 3600
		dayCoverage[mk] += sample.Observed
	}
	for _, m := range machines {
		if coverage[m.Name] > 0 {
			m.BusyPercent = m.GPUHours * 3600 / coverage[m.Name] * 100
		}
		out.Machines = append(out.Machines, *m)
	}
	for _, p := range projects {
		out.Projects = append(out.Projects, *p)
	}
	for key, d := range days {
		if dayCoverage[key] > 0 {
			busy := d.GPUHours * 3600 / dayCoverage[key] * 100
			d.BusyPercent = &busy
		}
		out.Daily = append(out.Daily, *d)
	}
	sort.Slice(out.Machines, func(i, j int) bool { return out.Machines[i].Name < out.Machines[j].Name })
	sort.Slice(out.Projects, func(i, j int) bool { return out.Projects[i].Name < out.Projects[j].Name })
	sort.Slice(out.Daily, func(i, j int) bool {
		a, b := out.Daily[i], out.Daily[j]
		return a.Date+a.Machine+a.Project < b.Date+b.Machine+b.Project
	})
	return out, nil
}
