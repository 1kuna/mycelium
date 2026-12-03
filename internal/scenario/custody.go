package scenario

import (
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// cardHost is a discrete-accelerator host whose cards report measured free memory.
const cardHost fleetRole = "card-host"

const cardGB = 8

func (f *scenarioFleet) joinCards(platform string, cards int) {
	f.joinCardsSized(platform, cards, cardGB)
}

func (f *scenarioFleet) joinCardsSized(platform string, cards int, cardGB float64) {
	f.joinCardsAt(cardHost, platform, cards, cardGB)
}

// joinCardsAt joins a card host with the given role.
func (f *scenarioFleet) joinCardsAt(role fleetRole, platform string, cards int, cardGB float64) {
	f.t.Helper()
	id := string(role)
	m := Machine{
		ID: id, HostID: id, Session: "session-" + id, GPU: platform, CPUIsolation: "select-none",
		Capabilities: []string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability,
			"pooled_memory_v1", "sampled_memory_pool_v1"},
		FreeMemoryGB: cardGB, HostMemoryMeasured: true, HostAvailableMemoryGB: 64, FreeHostMemoryGB: 64,
		CapabilityProfile: &CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8,
			SystemMemoryBytes: 64 << 30, Accelerators: []AcceleratorProfile{{Type: platform, MemoryBytes: uint64(cardGB) << 30}}},
	}
	for i := range cards {
		n := strconv.Itoa(i)
		m.Devices = append(m.Devices, Device{ID: n, Platform: platform, Identity: "card-" + n, Fingerprint: "fixture", Selector: n,
			MemoryMode: "measured", TotalMemoryGB: cardGB, BudgetGB: cardGB, FreeMemoryGB: cardGB, Measured: true})
	}
	f.workers[role] = m
	f.cardsAt(role, cardReport{})
}

// Capabilities of a worker that measures its Linux RAM and XPU cards, and
// sizes multi-card groups from those measurements.
const (
	measuredRAMCapability   = "measured_linux_ram_v1"
	measuredCardCapability  = "measured_xpu_card_v1"
	measuredGroupCapability = "measured_xpu_group_v1"
)

// measureCards switches the card host to measured RAM and card admission,
// or back to the previous release's capabilities when on is false.
func (f *scenarioFleet) measureCards(on bool) {
	f.t.Helper()
	m := f.workers[cardHost]
	m.Capabilities = slices.DeleteFunc(slices.Clone(m.Capabilities), func(c string) bool {
		return c == measuredRAMCapability || c == measuredCardCapability || c == measuredGroupCapability
	})
	m.MemoryContainment = nil
	if on {
		m.Capabilities = append(m.Capabilities, measuredRAMCapability, measuredCardCapability, measuredGroupCapability)
		m.MemoryContainment = &MemoryContainment{State: "available"}
	}
	f.workers[cardHost] = m
}

// cardPool is an idle sampled card pool: free is the room above keep, all
// of it unspent.
func cardPool(id string, capacity, keep, free float64) *MemoryPool {
	return &MemoryPool{Name: "card/" + id, CapacityGB: capacity, KeepGB: keep, FreeGB: gib(free), SlackGB: gib(free)}
}

// cardUse is a running attempt and the card memory it holds on each of its cards.
type cardUse struct {
	job *Job
	gb  float64
}

// cards reports the card host with each running attempt's card and RAM use.
func (f *scenarioFleet) cards(uses ...cardUse) Reply { return f.cardsReport(cardReport{}, uses...) }

// cardReport is a card-host check-in's sampled pools: any card pools, an
// optional replacement for the RAM pool, and the sample's age.
type cardReport struct {
	cards []*MemoryPool
	ram   *MemoryPool
	age   time.Duration
}

func (f *scenarioFleet) cardsReport(r cardReport, uses ...cardUse) Reply {
	f.t.Helper()
	return f.cardsAt(cardHost, r, uses...)
}

// cardsAt reports the card host with the given role.
func (f *scenarioFleet) cardsAt(role fleetRole, r cardReport, uses ...cardUse) Reply {
	f.t.Helper()
	m := f.workers[role]
	m.Devices = slices.Clone(m.Devices)
	c := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	pool := MemoryPool{Name: "ram", CapacityGB: 64, FreeGB: gib(64 - float64(len(uses)))}
	for _, u := range uses {
		gb := u.gb
		for i := range c.Machine.Devices {
			if slices.Contains(u.job.AllocatedDevices, c.Machine.Devices[i].ID) {
				c.Machine.Devices[i].FreeMemoryGB = max(0, c.Machine.Devices[i].FreeMemoryGB-gb)
			}
		}
		c.Attempts = append(c.Attempts, AttemptReport{Execution: Execution{ID: u.job.ID, Attempt: u.job.Attempt}, Session: u.job.Session, Started: true,
			Memory: &CurrentHostMemory{SampleID: f.now().UnixNano(), NonreclaimableGB: 1, FootprintGB: gib(1), DeviceGB: &gb}})
		commitment, hold := 1.0, 0.0
		pool.Attempts = append(pool.Attempts, MemoryAttempt{ID: u.job.ID, Attempt: u.job.Attempt, FootprintGB: gib(1), HighWaterGB: 1, HoldGB: &hold, CommitmentGB: &commitment})
		pool.FootprintGB++
		pool.CommitmentGB++
	}
	pool.SlackGB = pool.FreeGB
	if r.ram != nil {
		pool = *r.ram
	}
	c.Machine.MemoryShadow = &MemorySample{Pools: []MemoryPool{pool}, ReactionSeconds: 11, Age: r.age}
	for _, card := range r.cards {
		c.Machine.MemoryShadow.Pools = append(c.Machine.MemoryShadow.Pools, *card)
	}
	var reply Reply
	f.call("/api/workers/checkin", c, &reply)
	return reply
}

func cardJob(platform string, gb float64) Spec {
	s := scenarioAccelerator()
	s.Needs.Platform.Any = false
	s.Needs.Platform.Required = []string{platform}
	s.Needs.MemoryGB = gb
	return s
}

func (f *scenarioFleet) setPolicy(policy map[string]any) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", map[string]any{"expected_revision": current.Revision, "policy": policy}, nil); err != nil {
		f.t.Fatal(err)
	}
}

func defaultTiers() []map[string]any {
	return []map[string]any{
		{"name": "production", "selectors": []string{"*/production"}},
		{"name": "other", "selectors": []string{"*/*"}},
	}
}

func (suite suite) custody(t *testing.T) {
	for _, platform := range []string{"cuda", "xpu"} {
		t.Run("a cold job holds its "+platform+" card until it is measured", func(t *testing.T) {
			f := suite.newScenarioFleet(t)
			f.joinCards(platform, 1)
			a := f.submit(cardJob(platform, 0))
			f.advance(time.Second)
			b := f.submit(cardJob(platform, 0))
			reply := f.cards()
			if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != a.ID {
				t.Fatalf("cold work did not take the card one at a time: %d offers", len(jobs))
			}
			holder := f.launchOffer(cardHost, a.ID, reply)
			// Sampled footprints don't release the card; completion does.
			for range 3 {
				f.noOffers(f.cards(cardUse{holder, 0.5}), "second cold job on a held card")
				f.advance(20 * time.Second)
			}
			f.succeed(holder, cardHost)
			f.launchOffer(cardHost, b.ID, f.cards())
		})
	}

	t.Run("a job on two cards keeps both from a single-card joiner", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		holderID := f.submit(cardJob("xpu", 1.5*cardGB)).ID
		holder := f.launchOffer(cardHost, holderID, f.cards())
		if len(holder.AllocatedDevices) != 2 {
			t.Fatalf("a job larger than one card got %v", holder.AllocatedDevices)
		}
		f.advance(time.Second)
		joiner := f.submit(cardJob("xpu", cardGB/2))
		f.noOffers(f.cards(cardUse{holder, cardGB / 2}), "single-card joiner beside a two-card holder")
		f.succeed(holder, cardHost)
		f.launchOffer(cardHost, joiner.ID, f.cards())
	})

	// A two-card group assigned under the previous release's capabilities
	// keeps both cards after the same session starts measuring: its frozen
	// sizing has no per-card measurement to share by, so a measured joiner
	// waits for its release even when each card reports room.
	t.Run("a two-card group assigned before measurement keeps both cards from a measured joiner", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCardsSized("xpu", 2, 32)
		f.measureCards(true)
		joiner := cardJob("xpu", 0)
		joiner.Name = "measured-joiner"
		idle := func() cardReport {
			return cardReport{cards: []*MemoryPool{cardPool("0", 32, 7, 25), cardPool("1", 32, 7, 25)}}
		}
		calibration := f.launchOffer(cardHost, f.submit(joiner).ID, f.cardsReport(idle()))
		f.advance(time.Minute)
		done := scenarioResult(calibration)
		done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
		done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}, Card: LearnedPeak{PeakGB: 4, Complete: true}}}
		f.call("/api/workers/complete", done, nil)

		// The previous release: no measured capabilities and no sampled pools.
		f.measureCards(false)
		wide := cardJob("xpu", 0)
		wide.Name = "frozen-group"
		wide.Needs.MinDeviceMemoryGB = 40
		f.advance(time.Second)
		first := f.start(cardHost, f.submit(wide).ID)
		f.advance(time.Minute)
		done = scenarioResult(first)
		done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
		done.MemoryPeak = &MemoryPeak{HostGB: 1, DeviceGB: 8}
		f.call("/api/workers/complete", done, nil)
		f.advance(time.Second)
		group := f.start(cardHost, f.submit(wide).ID)
		var memory struct {
			MeasuredRAM bool `json:"measured_ram"`
			Card        *struct {
				Alone bool `json:"alone"`
			} `json:"card"`
		}
		// Otherwise the card's own custody, not the group rule, would hold the joiner.
		if err := json.Unmarshal(group.Memory, &memory); err != nil || len(group.AllocatedDevices) != 2 || memory.MeasuredRAM || memory.Card == nil || memory.Card.Alone {
			t.Fatalf("the legacy group: cards %v, memory %s", group.AllocatedDevices, group.Memory)
		}

		// The same session restores measurement; each card has room for 4 GiB.
		f.measureCards(true)
		f.advance(time.Second)
		waiting := f.submit(joiner)
		held := func() cardReport {
			r := cardReport{}
			for _, id := range group.AllocatedDevices {
				commitment, hold := 20.0, 16.0
				r.cards = append(r.cards, &MemoryPool{Name: "card/" + id, CapacityGB: 32, KeepGB: 7, FreeGB: gib(21), SlackGB: gib(5),
					FootprintGB: 4, HeldGB: hold, CommitmentGB: commitment,
					Attempts: []MemoryAttempt{{ID: group.ID, Attempt: group.Attempt, ExpectedGB: 20, FootprintGB: gib(4), HighWaterGB: 4, HoldGB: &hold, CommitmentGB: &commitment}}})
			}
			return r
		}
		f.noOffers(f.cardsReport(held(), cardUse{group, 4}), "a measured joiner beside a frozen two-card group")
		f.advance(time.Second)
		f.noOffers(f.cardsReport(held(), cardUse{group, 4}), "a measured joiner beside a frozen two-card group")
		f.succeed(group, cardHost)
		f.advance(time.Second)
		f.launchOffer(cardHost, waiting.ID, f.cardsReport(idle()))
	})

	// #2664: advanced.exclusive: device and both exclusive_device spellings
	// keep a measured card to one job; the control shows the card is shared.
	// Each step names the job a check-in offers, "-" for none.
	deviceTrace := func(t *testing.T, mark func(*Spec)) string {
		f := suite.newScenarioFleet(t)
		f.joinCardsSized("cuda", 1, 32)
		var trace []string
		var running []*Job
		named := func(name string, exclusive bool) Spec {
			s := cardJob("cuda", 0)
			s.Name = "card-sharing" // One name keeps one memory-evidence identity.
			s.SubmissionKey = name
			if exclusive {
				mark(&s)
			}
			return s
		}
		names := map[string]string{}
		submit := func(name string, exclusive bool) { names[f.submit(named(name, exclusive)).ID] = name }
		offer := func() {
			f.advance(time.Second)
			uses := make([]cardUse, len(running))
			for i, j := range running {
				uses[i] = cardUse{j, 2}
			}
			jobs := offered(f.cards(uses...))
			if len(jobs) == 0 {
				trace = append(trace, "-")
				return
			}
			trace = append(trace, names[jobs[0].ID])
			running = append(running, f.launch(cardHost, jobs[0]))
		}
		finishAll := func() {
			f.advance(time.Second)
			for _, j := range running {
				done := scenarioResult(j)
				done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
				done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}, Card: LearnedPeak{PeakGB: 2, Complete: true}}}
				f.call("/api/workers/complete", done, nil)
			}
			running = nil
		}
		submit("calibration", false) // One complete run measures the card.
		offer()
		finishAll()
		submit("holder", false)
		offer()
		f.advance(time.Second)
		submit("exclusive", true)
		f.advance(time.Second)
		submit("sharer", false)
		offer()
		offer()
		finishAll()
		offer()
		f.advance(time.Second)
		submit("late", false)
		offer()
		finishAll()
		offer()
		return strings.Join(trace, " ")
	}
	t.Run("an exclusive device job keeps its card in every spelling", func(t *testing.T) {
		const shared, exclusive = "calibration holder exclusive sharer - late -", "calibration holder sharer - exclusive - late"
		if got := deviceTrace(t, func(*Spec) {}); got != shared {
			t.Errorf("control: offers %q, want %q", got, shared)
		}
		for name, mark := range map[string]func(*Spec){
			"wire exclusive_device":     func(s *Spec) { s.ExclusiveDevice = true },
			"advanced exclusive_device": func(s *Spec) { s.Advanced = &Advanced{ExclusiveDevice: true} },
			"advanced exclusive device": func(s *Spec) { s.Advanced = &Advanced{Exclusive: "device"} },
		} {
			if got := deviceTrace(t, mark); got != exclusive {
				t.Errorf("%s: offers %q, want %q", name, got, exclusive)
			}
		}
	})

	t.Run("a learned card peak above the card's capacity needs the submitter", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 1)
		s := cardJob("xpu", 0)
		first := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
		f.advance(time.Minute)
		done := scenarioResult(first)
		done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
		done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}, Card: LearnedPeak{PeakGB: 20, Complete: true}}}
		f.call("/api/workers/complete", done, nil)
		j := f.submit(s)
		f.noOffers(f.cards(), "a 20 GiB learned peak on an 8 GiB card")
		got := f.expect(j.ID, "queued", "")
		// The need and the card's reach, not the wording between them.
		if got.DiagnosticCode != "memory_capacity" || got.Hold == nil || got.Hold.Kind != "needs_you" ||
			!strings.HasPrefix(got.Reason, "needs you: card needs 20.000 GiB;") || !strings.HasSuffix(got.Reason, "reach 8.000 GiB") {
			t.Fatalf("learned peak above the card: %s %q %+v", got.DiagnosticCode, got.Reason, got.Hold)
		}
	})

	t.Run("a quarantined card takes no work", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		m := f.workers[cardHost]
		m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
		f.workers[cardHost] = m
		id := f.submit(cardJob("xpu", 0)).ID
		j := f.launchOffer(cardHost, id, f.cards())
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("work was placed on %v beside a quarantined card", j.AllocatedDevices)
		}
		f.advance(time.Second)
		f.submit(cardJob("xpu", 1.5*cardGB))
		f.noOffers(f.cards(cardUse{j, 1}), "a two-card job with one card quarantined")
	})

	// The #2643 cases: a card attempt sized from a 25 GiB learned peak on a
	// 32 GiB XPU card with a 6 GiB reserve. A forecast stop needs a fresh
	// measured footprint beyond the expectation plus the reserve; an actual
	// reserve crossing stops whatever the forecast.
	const placeholder = 1.0 / (1 << 14) // The 64 KiB cold admission charge.
	// The calibration run's check-in gap: the longest the session has shown,
	// so the session's learned loss allowance covers it twice.
	const calibrationGap = time.Minute
	for _, tc := range []struct {
		name                 string
		used, free, forecast float64
		expected             float64 // The attempt's reported expectation; 0 is the learned 25 GiB.
		noFootprint, noFree  bool
		age                  time.Duration
		ownerGrowth          bool // A RAM shortage that only the owner's growth explains.
		trigger              string
	}{
		{name: "a measured card attempt inside its expectation keeps running", used: 9, free: 7},
		{name: "a card below its reserve stops its attempt", used: 9, free: -1, trigger: "below_reserve"},
		{name: "a card forecast inside the expectation does not stop", used: 9, free: 7, forecast: -2},
		{name: "a card forecast beyond expectation and reserve stops", used: 18, free: 7, forecast: -2, expected: 10, trigger: "attempt_forecast"},
		{name: "a card overage inside the reserve does not stop", used: 13, free: 7, forecast: -2, expected: 10},
		{name: "a 64 KiB placeholder expectation is not an overage", used: 13, free: 19, forecast: -2, expected: placeholder},
		{name: "a card forecast without a free reading does not stop", used: 18, free: 7, forecast: -2, expected: 10, noFree: true},
		{name: "a card below its reserve does not stop an attempt without a footprint", used: 9, free: -1, noFootprint: true},
		{name: "a stale card forecast does not stop", used: 18, free: 7, forecast: -2, expected: 10, age: 3 * time.Second},
		{name: "owner-only RAM growth does not stop an XPU attempt", used: 13, free: 37, forecast: -2, expected: 5, ownerGrowth: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := suite.newScenarioFleet(t)
			f.joinCardsSized("xpu", 1, 32)
			s := cardJob("xpu", 0)
			first := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
			f.advance(calibrationGap)
			done := scenarioResult(first)
			done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
			done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}, Card: LearnedPeak{PeakGB: 25, Complete: true}}}
			f.call("/api/workers/complete", done, nil)
			j := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
			f.advance(time.Second)
			const keep = 6
			expected := tc.expected
			if expected == 0 {
				expected = 25
			}
			commitment, hold := max(expected, tc.used), max(expected, tc.used)-tc.used
			attempt := MemoryAttempt{ID: j.ID, Attempt: j.Attempt, ExpectedGB: expected, FootprintGB: gib(tc.used), HighWaterGB: tc.used, HoldGB: &hold, CommitmentGB: &commitment}
			if tc.noFootprint {
				attempt.FootprintGB, attempt.HoldGB, attempt.CommitmentGB = nil, nil, nil
			}
			pool := MemoryPool{Name: "card/0", CapacityGB: 32, KeepGB: keep, FreeGB: gib(tc.free), FootprintGB: tc.used, HeldGB: hold, CommitmentGB: commitment,
				Attempts: []MemoryAttempt{attempt}}
			if tc.noFree {
				pool.FreeGB = nil
			}
			if tc.forecast != 0 {
				pool.ForecastFreeGB = gib(tc.forecast)
			}
			report := cardReport{cards: []*MemoryPool{&pool}, age: tc.age}
			if tc.ownerGrowth {
				// RAM forecast -2 GiB, all of it the owner growing 10 -> 13 GiB.
				ram := pool
				ram.Name, ram.CapacityGB, ram.OwnersGB, ram.OwnersForecast = "ram", 64, 10, 13
				report = cardReport{ram: &ram}
			}
			reply := f.cardsReport(report, cardUse{j, tc.used})
			if tc.trigger == "" {
				f.noStop(reply, "card attempt")
				f.expect(j.ID, "running", cardHost)
				return
			}
			// Today's directive: a cooperative stop naming the card and its
			// overage. A command that cannot save gets the session's control
			// grace: one expected check-in plus one missed-arrival confirmation,
			// so at least twice the advertised period. The rest is learned from
			// past gaps and decays, so it is not pinned here.
			d, stop := f.memoryStop(reply, j)
			if d.Kill || d.SaveAndExit || d.GraceSeconds < 2*checkinPeriod.Seconds() || stop.DevicePool == nil || stop.DevicePool.Trigger != tc.trigger ||
				stop.Demand != "device/0" || stop.DevicePool.OverageGB != max(0, tc.used-expected) {
				t.Fatalf("%s stop: %+v %s", tc.trigger, d, *d.PriorityStop)
			}
			if j := f.expect(j.ID, "stopping", cardHost); j.Reason != "memory_pressure" {
				t.Fatalf("stopping reason %q", j.Reason)
			}
		})
	}

	// Measured XPU admission spends a card sample only while it is fresh:
	// check-ins are 1 s apart, so a 3 s old sample admits nothing, and the
	// same sample at age zero admits the job with measured RAM.
	t.Run("a measured card admits only from a fresh sample", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCardsSized("xpu", 1, 32)
		f.measureCards(true)
		j := f.submit(cardJob("xpu", 5))
		sample := cardReport{cards: []*MemoryPool{cardPool("0", 32, 7, 25)}}
		f.advance(time.Second)
		stale := sample
		stale.age = 3 * time.Second
		f.noOffers(f.cardsReport(stale), "a 3 s old card sample")
		f.advance(time.Second)
		got := f.launchOffer(cardHost, j.ID, f.cardsReport(sample))
		var memory struct {
			MeasuredRAM bool `json:"measured_ram"`
		}
		if err := json.Unmarshal(got.Memory, &memory); err != nil || !memory.MeasuredRAM {
			t.Fatalf("fresh measured card offer: %s", got.Memory)
		}
	})

	// A declared card size is a hint: with one card left, the job takes it.
	t.Run("a disabled card takes no work until enabled", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		path := "/api/hosts/" + string(cardHost) + "/devices/maintenance"
		revision := uint64(0)
		f.call(path, map[string]any{"action": "disable", "platform": "xpu", "identity": "card-0", "reason": "fixture", "if_revision": &revision}, nil)
		wide := f.submit(cardJob("xpu", 1.5*cardGB))
		r := f.cards()
		j := f.launchOffer(cardHost, wide.ID, r)
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("work was placed on %v beside a disabled card", j.AllocatedDevices)
		}
		f.succeed(j, cardHost)
		revision = 1
		f.call(path, map[string]any{"action": "enable", "platform": "xpu", "identity": "card-0", "if_revision": &revision}, nil)
		f.advance(time.Second)
		wide = f.submit(cardJob("xpu", 1.5*cardGB))
		if j := f.launchOffer(cardHost, wide.ID, f.cards()); len(j.AllocatedDevices) != 2 {
			t.Fatalf("the enabled card did not return: %v", j.AllocatedDevices)
		}
	})

	t.Run("cold production preparation stops lower-tier work for its turn", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		builder := f.workers[cpuNode]
		builder.MaxJobs = 0
		builder.EnvironmentBuilder = true
		builder.CapabilityProfile.LogicalCPUs = 2
		f.workers[cpuNode] = builder
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"hosts": map[string]any{string(cpuNode): map[string]any{"production_hold": true, "production_hold_scope": "device"}}})
		low := scenarioJob()
		low.Needs.CPUCores = 2
		holder := f.start(cpuNode, f.submit(low).ID)
		demand := scenarioJob()
		demand.Name, demand.Class = "cold production", "production"
		demand.Needs.CPUCores = 1
		demand.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture-production==1.0.0\n")}}
		d := f.submit(demand)
		reply := f.noOffer(cpuNode, holder)
		stop := f.directive(reply, holder)
		if stop == nil || !stop.Stop || stop.PriorityStop == nil || len(reply.EnvironmentPlan) != 0 {
			w, _ := f.client.GetJobForStatus(f.ctx, d.ID)
			t.Fatalf("expected a priority stop and no preparation before release: %+v %+v; demand %s %q %+v", reply.Attempts, reply.EnvironmentPlan, w.State, w.Reason, w.Hold)
		}
		f.advance(time.Minute)
		if reply := f.noOffer(cpuNode); len(reply.EnvironmentPlan) != 0 {
			t.Fatal("preparation started without the exact release")
		}
		release := scenarioResult(holder)
		release.Interrupted = true
		f.call("/api/workers/complete", release, nil)
		if requeued := f.expect(holder.ID, "queued", ""); requeued.Losses != 0 || requeued.InfrastructureRetries != 0 {
			t.Fatalf("the yield was charged to the holder: %+v", requeued)
		}
		reply = f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != d.ID {
			t.Fatalf("the production preparation did not get the next turn: %+v", reply.EnvironmentPlan)
		}
		builder.Environments = []string{reply.EnvironmentPlan[0].Key}
		f.workers[cpuNode] = builder
		f.succeed(f.start(cpuNode, d.ID), cpuNode)
	})

	t.Run("an owner pause holds queued work and leaves running work alone", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		running := f.start(cpuNode, f.submit(scenarioJob()).ID)
		err := f.client.Call(f.ctx, http.MethodPost, "/api/jobs/"+running.ID+"/pause", PauseJobRequest{Reason: "owner request"}, nil)
		f.expectRefusal(err, http.StatusConflict)
		f.noStop(f.noOffer(cpuNode, running), "a refused pause")
		queued := f.submit(scenarioJob())
		f.control(queued.ID, "pause", PauseJobRequest{Reason: "owner request"})
		paused := f.expect(queued.ID, "paused", "")
		f.advance(time.Hour)
		f.noOffer(peerCPU)
		f.control(queued.ID, "resume", ResumeJobRequest{IfRevision: paused.PauseRevision})
		f.succeed(f.start(peerCPU, queued.ID), peerCPU)
		f.succeed(running, cpuNode)
	})

	t.Run("work needing disk waits until the volume clears the floor", func(t *testing.T) {
		f := suite.newScenarioFleet(t, largeGPU)
		const total, need = uint64(1 << 40), uint64(6 << 30)
		floor := min(uint64(40<<30), total/4)
		volume := func(free uint64) {
			m := f.workers[largeGPU]
			m.DiskVolumes = []DiskVolume{{ID: "data-volume", Roots: []string{"data"}, TotalBytes: total, FreeBytes: free,
				PayloadFloorBytes: floor, SampledAt: f.now()}}
			f.workers[largeGPU] = m
		}
		volume(floor + need - 512<<20)
		s := cardJob("xpu", 0)
		s.Class = "production"
		s.Advanced = &Advanced{Disk: &DiskNeeds{MinScratchBytes: need}}
		j := f.submit(s)
		f.noOffer(largeGPU)
		f.advance(time.Second)
		volume(floor + need + 512<<20)
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})

	t.Run("a fan-out stage short of disk names the headroom and moves to room", func(t *testing.T) {
		const peer fleetRole = "roomy-accelerator"
		f := suite.newScenarioFleet(t, largeGPU)
		const total, need = uint64(1 << 40), uint64(6 << 30)
		floor := min(uint64(40<<30), total/4)
		volume := func(role fleetRole, free uint64) {
			m := f.workers[role]
			m.DiskVolumes = []DiskVolume{{ID: "data-volume", Roots: []string{"data"}, TotalBytes: total, FreeBytes: free,
				PayloadFloorBytes: floor, SampledAt: f.now()}}
			f.workers[role] = m
		}
		short := floor + need - 512<<20
		volume(largeGPU, short)
		s := cardJob("xpu", 0)
		s.Class = "production"
		s.Advanced = &Advanced{Disk: &DiskNeeds{MinScratchBytes: need}}
		s.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "a"}, {Key: "b"}}}
		parent := f.submit(s)
		f.noOffer(largeGPU)
		// The need is the scratch floor plus the 7-byte staged source input.
		staged := need + uint64(len("source\n"))
		// Submit dispatches the pieces, so each piece carries the disk hold.
		dispatched := f.expect(parent.ID, "queued", "")
		if dispatched.FanOut == nil || len(dispatched.FanOut.Children) != 2 || dispatched.DiagnosticCode != "fan_out_dispatched" {
			t.Fatalf("fan-out parent status: %s %+v", dispatched.DiagnosticCode, dispatched.FanOut)
		}
		for _, id := range dispatched.FanOut.Children {
			got := f.expect(id, "queued", "")
			if got.DiagnosticCode != "disk_headroom" || got.Hold == nil {
				t.Fatalf("fan-out piece status: %s %+v", got.DiagnosticCode, got.Hold)
			}
			for _, want := range []string{"free=" + strconv.FormatUint(short, 10), "floor=" + strconv.FormatUint(floor, 10), "need=" + strconv.FormatUint(staged, 10)} {
				if !strings.Contains(got.Hold.Detail, want) {
					t.Fatalf("hold detail %q lacks %s", got.Hold.Detail, want)
				}
			}
		}
		// The blocked worker is told how much to reclaim.
		var demand []struct {
			Roots []string `json:"roots"`
			Bytes uint64   `json:"bytes"`
		}
		f.call("/api/workers/disk-demand", map[string]string{"machine": string(largeGPU), "session": f.workers[largeGPU].Session}, &demand)
		if len(demand) != 1 || demand[0].Bytes != staged || !slices.Equal(demand[0].Roots, []string{"data"}) {
			t.Fatalf("disk demand for the blocked worker: %+v", demand)
		}
		// A peer with room takes a piece; the blocked worker takes the next
		// once it has reclaimed space.
		m := f.workers[largeGPU]
		m.ID, m.HostID, m.Session = string(peer), string(peer), "session-"+string(peer)
		f.workers[peer] = m
		volume(peer, floor+4*need)
		if j := f.start(peer, ""); j.Batch == nil || j.Batch.Parent != parent.ID {
			t.Fatalf("the roomy peer did not take a piece: %+v", j.Batch)
		}
		f.advance(time.Second)
		volume(largeGPU, floor+4*need)
		if j := f.start(largeGPU, ""); j.Batch == nil || j.Batch.Parent != parent.ID {
			t.Fatalf("the worker did not take a piece after reclaiming: %+v", j.Batch)
		}
	})

	t.Run("accelerator work with a CPU fallback prefers a card and falls back to CPU", func(t *testing.T) {
		fallback := func() Spec {
			s := scenarioAccelerator()
			s.Advanced = &Advanced{AllowCPUFallback: true}
			return s
		}
		f := suite.newScenarioFleet(t, cpuNode)
		alone := f.submit(fallback())
		f.succeed(f.start(cpuNode, alone.ID), cpuNode)
		f.join(smallGPU)
		f.advance(time.Second)
		j := f.submit(fallback())
		f.noOffer(cpuNode)
		f.succeed(f.start(smallGPU, j.ID), smallGPU)
	})
	t.Run("ci isolation runs only on a worker that offers it", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		m := f.workers[peerCPU]
		m.Capabilities = append(slices.Clone(m.Capabilities), "native_isolation_ci")
		f.workers[peerCPU] = m
		f.check(peerCPU)
		s := scenarioJob()
		s.Advanced = &Advanced{Isolation: "ci"}
		j := f.submit(s)
		f.noOffer(cpuNode)
		f.succeed(f.start(peerCPU, j.ID), peerCPU)
	})

	t.Run("measured speed places work on the faster idle host", func(t *testing.T) {
		const fast fleetRole = "zz-fast-cpu" // Sorts after the slow host.
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.Name = "timed"
		f.learnOn(cpuNode, s, 1, 100*time.Second)
		f.advance(5 * time.Second)
		m := f.workers[cpuNode]
		m.ID, m.HostID, m.Session = string(fast), string(fast), "session-"+string(fast)
		profile := *m.CapabilityProfile
		profile.OS, profile.Arch = "darwin", "arm64"
		m.CapabilityProfile = &profile
		f.workers[fast] = m
		f.learnOn(fast, s, 1, 10*time.Second)
		f.check(cpuNode)
		f.check(fast)
		j := f.submit(s)
		f.noOffer(cpuNode)
		f.succeed(f.start(fast, j.ID), fast)
	})

	// A warm shared-input cache breaks a tie between equally fast hosts, but
	// never outweighs measured speed. Either way the job goes to the host
	// that sorts last, so ID order alone would pick the other one.
	for _, tc := range []struct {
		name       string
		slow, fast time.Duration // Learned runtimes on cpuNode and the fast host.
		warm       fleetRole     // The host that holds the input.
	}{
		{name: "a warm shared-input cache decides between equally fast hosts", slow: 10 * time.Second, fast: 10 * time.Second, warm: "zz-fast-cpu"},
		{name: "a warm shared-input cache never outweighs a faster host", slow: 100 * time.Second, fast: 10 * time.Second, warm: cpuNode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const fast fleetRole = "zz-fast-cpu"
			f := suite.newScenarioFleet(t, cpuNode)
			input := f.upload("shared input\n")
			s := scenarioJob()
			s.Name = "timed-shared"
			s.SharedInputs = map[string]SharedInput{"data": {SHA256: input.SHA256, SizeBytes: input.SizeBytes}}
			f.learnOn(cpuNode, s, 1, tc.slow)
			f.advance(5 * time.Second)
			m := f.workers[cpuNode]
			m.ID, m.HostID, m.Session = string(fast), string(fast), "session-"+string(fast)
			profile := *m.CapabilityProfile
			profile.OS, profile.Arch = "darwin", "arm64"
			m.CapabilityProfile = &profile
			f.workers[fast] = m
			f.learnOn(fast, s, 1, tc.fast)
			warm := f.workers[tc.warm]
			warm.CachedSharedInputs = []string{s.SharedInputs["data"].cacheKey()}
			f.workers[tc.warm] = warm
			f.check(cpuNode)
			f.check(fast)
			j := f.submit(s)
			f.noOffer(cpuNode)
			f.succeed(f.start(fast, j.ID), fast)
		})
	}

	t.Run("one-card jobs fill distinct cards without extra starts", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		s := cardJob("xpu", 0.75*cardGB)
		a := f.submit(s)
		f.advance(time.Second)
		b := f.submit(s)
		f.advance(time.Second)
		third := f.submit(s)
		// Today one cold card job starts per check-in, each on its own card.
		reply := f.cards()
		if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != a.ID {
			t.Fatalf("first check-in: want one offer for the oldest, got %d", len(jobs))
		}
		first := f.launchOffer(cardHost, a.ID, reply)
		reply = f.cards(cardUse{first, 6})
		if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != b.ID {
			t.Fatalf("second check-in: want one offer for the next, got %d", len(jobs))
		}
		second := f.launchOffer(cardHost, b.ID, reply)
		if len(first.AllocatedDevices) != 1 || len(second.AllocatedDevices) != 1 || first.AllocatedDevices[0] == second.AllocatedDevices[0] {
			t.Fatalf("one-card jobs share a card: %v %v", first.AllocatedDevices, second.AllocatedDevices)
		}
		f.noOffers(f.cards(cardUse{first, 6}, cardUse{second, 6}), "a third one-card job with both cards held")
		f.expect(third.ID, "queued", "")
	})

	pinned := func(p Pin) Spec {
		s := scenarioJob()
		p.Reason = "data_residency: the recordings stay on this machine"
		s.Advanced = &Advanced{Pin: &p}
		return s
	}
	t.Run("a host pin runs only on its host", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		j := f.submit(pinned(Pin{Host: string(peerCPU)}))
		f.noOffer(cpuNode)
		f.succeed(f.start(peerCPU, j.ID), peerCPU)
	})
	t.Run("a target pin runs only on that kind of machine", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, unifiedGPU)
		j := f.submit(pinned(Pin{Target: "darwin/arm64"}))
		f.noOffer(cpuNode)
		f.succeed(f.start(unifiedGPU, j.ID), unifiedGPU)
	})
	t.Run("a device pin runs only on that card", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		s := pinned(Pin{Device: "1"})
		s.Needs.Platform.Required = []string{"xpu"}
		j := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("a job pinned to card 1 got %v", j.AllocatedDevices)
		}
	})
	t.Run("a pin without a hard reason is refused", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := pinned(Pin{Host: string(cpuNode)})
		s.Advanced.Pin.Reason = "waiting: it was free last time"
		_, err := f.requestSubmit(s)
		f.expectRefusal(err, http.StatusBadRequest)
	})

	t.Run("a heavier project's work starts first at equal use", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"projects": map[string]any{"heavy": map[string]any{"weight": 4}, "light": map[string]any{"weight": 1}}})
		job := func(project string) Spec {
			s := scenarioJob()
			s.Project = project
			return s
		}
		// Both projects run the same minute side by side, so their usage
		// histories match and only the weight separates them.
		h := f.start(cpuNode, f.submit(job("heavy")).ID)
		l := f.start(peerCPU, f.submit(job("light")).ID)
		f.advance(time.Second)
		f.succeed(h, cpuNode)
		f.succeed(l, peerCPU)
		f.leave(peerCPU, false)
		light := f.submit(job("light"))
		f.advance(time.Second)
		heavy := f.submit(job("heavy"))
		f.succeed(f.start(cpuNode, heavy.ID), cpuNode)
		f.succeed(f.start(cpuNode, light.ID), cpuNode)
	})
	t.Run("lower-ranked work uses room higher-ranked work cannot", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		high := scenarioAccelerator()
		high.Class = "production"
		waiting := f.submit(high)
		f.advance(time.Second)
		low := f.submit(scenarioJob())
		f.succeed(f.start(cpuNode, low.ID), cpuNode)
		f.expect(waiting.ID, "queued", "")
	})

	// Rank orders starts (MY-70): both compatible jobs start in one check-in,
	// the higher-ranked first, though the lower-ranked one is older.
	t.Run("two compatible jobs both start, the higher-ranked first", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinUnifiedCUDA()
		lowSpec, highSpec := cpuMemoryJob("low", 5), productionJob(memoryJob("high", 5, true))
		f.learn(unifiedCUDA, lowSpec, 5, time.Minute)
		f.learn(unifiedCUDA, highSpec, 5, time.Minute)
		low := f.submit(lowSpec)
		f.advance(time.Second)
		high := f.submit(highSpec)
		reply := f.memory(unifiedCUDA, unifiedIdleFree, 0)
		if jobs := offered(reply); len(jobs) != 2 || jobs[0].ID != high.ID || jobs[1].ID != low.ID {
			t.Fatalf("two compatible jobs: want the higher-ranked then the lower-ranked offer, got %d", len(jobs))
		}
	})

	t.Run("a ready continuation starts before an older fresh root in its project", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		producer := f.start(cpuNode, f.submit(scenarioJob()).ID)
		f.advance(time.Second)
		root := f.submit(scenarioJob())
		f.advance(time.Second)
		next := scenarioJob()
		next.After = &PieceDependency{Job: producer.ID, Outputs: map[string]string{"upstream.txt": "result.txt"}}
		consumer := f.submit(next)
		f.succeed(producer, cpuNode)
		f.advance(time.Second)
		f.succeed(f.start(cpuNode, consumer.ID), cpuNode)
		f.succeed(f.start(cpuNode, root.ID), cpuNode)
	})
	t.Run("a project at its concurrency limit leaves room for others", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"projects": map[string]any{"limited": map[string]any{"weight": 1, "max_concurrent": 1}}})
		job := func(project string) Spec {
			s := scenarioJob()
			s.Project = project
			return s
		}
		first := f.start(cpuNode, f.submit(job("limited")).ID)
		f.advance(time.Second)
		second := f.submit(job("limited"))
		f.advance(time.Second)
		other := f.submit(job("other"))
		f.succeed(f.start(peerCPU, other.ID), peerCPU)
		f.expect(second.ID, "queued", "")
		f.succeed(first, cpuNode)
		f.succeed(f.start(cpuNode, second.ID), cpuNode)
	})
}
