package scenario

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// rankBypass holds the start-order cases from #2677 and the planner review
// that followed it (MY-70): paths outside the planner's offer order that let
// lower-ranked work take capacity a ready higher-ranked job needs. Each case
// also keeps the concurrency MY-70 promises: work that fits elsewhere, or
// ends before the higher-ranked job's turn, still starts.
func (suite suite) rankBypass(t *testing.T) {
	t.Run("a lower-ranked extension setup does not take a higher-ranked build turn", func(t *testing.T) {
		// The higher-ranked project already runs its limit elsewhere. Its
		// next job's environment still builds ahead on the card, and that
		// build takes the worker's one build turn before a lower-ranked
		// extension's card setup.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		const peer fleetRole = "rank-peer"
		peerMachine := rankBase(peer, "cpu", 64, CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8})
		peerMachine.FreeMemoryGB, peerMachine.TotalMemoryGB = 64, 64
		f.workers[peer] = peerMachine
		f.check(peer)
		f.setProjects(map[string]map[string]float64{rankHigh: {"weight": 4, "max_concurrent": 1}, rankLow: {"weight": 1}})
		f.call("/api/extensions", map[string]any{"files": rankExtensionFiles("cuda")}, nil)
		first := f.rankJob(rankCPU(4)(rankHigh), "high-running")
		running := f.fill(peer)
		f.expectRunning(peer, running, first)

		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		f.check(h.role)
		spec := h.unit(rankHigh)
		spec.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture-high==1.0.0\n")}}
		high := f.rankJob(spec, "high-ahead")
		f.advance(time.Second)
		low := f.rankJob(Spec{Name: "cold extension", Project: rankLow, Kind: "sample"}, "low-extension")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != high.ID {
			t.Fatalf("expected the weight-4 build ahead, got %+v (high %s, low extension %s)", reply.EnvironmentPlan, high.ID, low.ID)
		}
	})
	t.Run("an extension setup still takes the build turn no higher-ranked demand wants", func(t *testing.T) {
		// Control for the case above: with no higher-ranked build waiting,
		// the setup keeps the turn.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		f.check(h.role)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		f.call("/api/extensions", map[string]any{"files": rankExtensionFiles("cuda")}, nil)
		low := f.rankJob(Spec{Name: "cold extension", Project: rankLow, Kind: "sample"}, "low-extension")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != low.ID {
			t.Fatalf("expected the extension setup, got %+v (low extension %s)", reply.EnvironmentPlan, low.ID)
		}
	})
	t.Run("a released multi-card reclaim does not outrank a higher-ranked single-card job", func(t *testing.T) {
		// A weight-2 job that needs both cards reclaims them from weight-1
		// work. A weight-4 single-card job arrives before the cards release;
		// once both have, the weight-4 job starts first.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		f.workers[h.role] = h.machine()
		f.check(h.role)
		f.setWeights(map[string]float64{"rank-holder": 1, "rank-group": 2, rankHigh: 4})
		resumable := func(project string) Spec {
			s := h.unit(project)
			s.Advanced = &Advanced{Resumable: true}
			return s
		}
		holders := f.rankJobs(resumable, "rank-holder", "holder", 2)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, holders...)
		group := f.rankJob(h.wide("rank-group"), "group")
		f.advance(150*time.Second + time.Second)
		reply := f.check(h.role, running...)
		for _, j := range running {
			if d := f.directive(reply, j); d == nil || !d.Stop {
				t.Fatalf("want a rank-reclaim stop on every card for the group, got %+v", reply.Attempts)
			}
		}
		high := f.rankJob(h.unit(rankHigh), "high")
		for _, j := range running {
			// Each holder saves and leaves; it is queued again.
			stopped := scenarioResult(j)
			stopped.Interrupted = true
			f.call("/api/workers/complete", stopped, nil)
			f.expect(j.ID, "queued", "")
		}
		running = f.fill(h.role)
		f.expectRunning(h.role, running, high)
		f.expect(group.ID, "queued", "")
		// The group's other card stays withheld from the weight-1 holders
		// it reclaimed; it starts once the weight-4 job finishes.
		f.finishAll(h.role, running)
		f.expectRunning(h.role, f.fill(h.role), group)
	})
	t.Run("a waiting head keeps its card from longer lower-ranked work", func(t *testing.T) {
		// Card 0 holds a measured 4 GiB job with a known 60 s run. A weight-4
		// 6 GiB job pinned to card 0 waits for that release. A weight-1
		// 3 GiB job with a 60 s run would fit beside the holder, but would
		// still hold card 0 when the holder releases it.
		for _, tc := range []struct {
			name string
			pin  string // the backfill's card pin, or "" for any card
			took time.Duration
			want string // the card the backfill starts on, or "" to wait
		}{
			{name: "a backfill free to use the idle card starts there", took: time.Minute, want: "1"},
			{name: "a backfill pinned to the head's card waits", pin: "0", took: time.Minute},
			{name: "a backfill that ends before the head's turn shares the card", pin: "0", took: 10 * time.Second, want: "0"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.joinCards("xpu", 2)
				f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
				// gb 0 sizes the job from its learned card peak.
				job := func(name, project, pin string, gb float64) Spec {
					s := cardJob("xpu", gb)
					s.Name, s.Project = name, project
					if pin != "" {
						s.Advanced = &Advanced{Pin: &Pin{Device: pin, Reason: "data_residency: the fixture's data is on this card"}}
					}
					return s
				}
				holderSpec := job("holder", rankLow, "0", 0)
				backfillSpec := job("backfill", rankLow, tc.pin, 0)
				f.cardLearn(holderSpec, 4, time.Minute)
				f.cardLearn(backfillSpec, 3, tc.took)

				holder := f.launchOffer(cardHost, f.rankJob(holderSpec, "holder").ID, f.cards())
				f.advance(5 * time.Second)
				head := f.rankJob(job("head", rankHigh, "0", 6), "head")
				f.advance(time.Second)
				backfill := f.rankJob(backfillSpec, "backfill")
				reply := f.cards(cardUse{holder, 4})
				jobs := offered(reply)
				if tc.want == "" {
					if len(jobs) != 0 {
						t.Fatalf("offered %v on %v while the head waits for card 0", f.rankLabels(jobs), jobs[0].AllocatedDevices)
					}
				} else if len(jobs) != 1 || jobs[0].ID != backfill.ID || !slices.Equal(jobs[0].AllocatedDevices, []string{tc.want}) {
					var where [][]string
					for _, j := range jobs {
						where = append(where, j.AllocatedDevices)
					}
					t.Fatalf("want the backfill on card %s, got %v on %v", tc.want, f.rankLabels(jobs), where)
				}
				uses := []cardUse{{holder, 4}}
				if len(jobs) == 1 {
					uses = append(uses, cardUse{f.launch(cardHost, jobs[0]), 3})
				}
				// The head starts at the holder's release.
				f.advance(time.Minute - 6*time.Second)
				f.succeed(holder, cardHost)
				uses = uses[1:]
				if tc.want == "0" {
					// The short backfill has already finished.
					f.succeed(uses[0].job, cardHost)
					uses = nil
				}
				reply = f.cards(uses...)
				started := f.launchOffer(cardHost, head.ID, reply)
				if !slices.Equal(started.AllocatedDevices, []string{"0"}) {
					t.Fatalf("the head started on %v", started.AllocatedDevices)
				}
			})
		}
	})
	t.Run("a waiting head keeps only the card that frees first", func(t *testing.T) {
		// Both cards hold measured 4 GiB jobs: card 0's ends in 60 s, card
		// 1's in 120 s. A weight-4 6 GiB job that can use either card will
		// take card 0, so a weight-1 3 min job pinned to card 1 still starts.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		pinned := func(name, pin string) Spec {
			s := cardJob("xpu", 0)
			s.Name, s.Project = name, rankLow
			s.Advanced = &Advanced{Pin: &Pin{Device: pin, Reason: "data_residency: the fixture's data is on this card"}}
			return s
		}
		short, long, backfillSpec := pinned("short-holder", "0"), pinned("long-holder", "1"), pinned("backfill", "1")
		f.cardLearn(short, 4, time.Minute)
		f.cardLearn(long, 4, 2*time.Minute)
		f.cardLearn(backfillSpec, 3, 3*time.Minute)
		first := f.launchOffer(cardHost, f.rankJob(short, "short-holder").ID, f.cards())
		second := f.launchOffer(cardHost, f.rankJob(long, "long-holder").ID, f.cards(cardUse{first, 4}))
		f.advance(time.Second)
		headSpec := cardJob("xpu", 6)
		headSpec.Name, headSpec.Project = "head", rankHigh
		head := f.rankJob(headSpec, "head")
		backfill := f.rankJob(backfillSpec, "backfill")
		started := f.launchOffer(cardHost, backfill.ID, f.cards(cardUse{first, 4}, cardUse{second, 4}))
		f.advance(time.Minute)
		f.succeed(first, cardHost)
		if j := f.launchOffer(cardHost, head.ID, f.cards(cardUse{second, 4}, cardUse{started, 3})); !slices.Equal(j.AllocatedDevices, []string{"0"}) {
			t.Fatalf("the head started on %v", j.AllocatedDevices)
		}
	})
	t.Run("a backfill that leaves the waiting head its room shares the card", func(t *testing.T) {
		// Card 0 holds a measured 5 GiB job for 60 s. A measured weight-4
		// 4 GiB job pinned there waits for it. A measured weight-1 2 GiB job
		// with a 3 min run fits beside the holder now and beside the head
		// later, so it starts and the head still starts at the release.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 1)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		measured := func(name, project string) Spec {
			s := cardJob("xpu", 0)
			s.Name, s.Project = name, project
			return s
		}
		holderSpec, headSpec, backfillSpec := measured("holder", rankLow), measured("head", rankHigh), measured("backfill", rankLow)
		f.cardLearn(holderSpec, 5, time.Minute)
		f.cardLearn(headSpec, 4, time.Minute)
		f.cardLearn(backfillSpec, 2, 3*time.Minute)
		holder := f.launchOffer(cardHost, f.rankJob(holderSpec, "holder").ID, f.cards())
		f.advance(time.Second)
		head := f.rankJob(headSpec, "head")
		backfill := f.rankJob(backfillSpec, "backfill")
		started := f.launchOffer(cardHost, backfill.ID, f.cards(cardUse{holder, 5}))
		f.advance(time.Minute)
		f.succeed(holder, cardHost)
		f.launchOffer(cardHost, head.ID, f.cards(cardUse{started, 2}))
	})
	t.Run("a higher-ranked job that can start on an idle peer reserves nothing here", func(t *testing.T) {
		// The card holds a measured 4 GiB job for 60 s. A weight-4 6 GiB job
		// fits the idle peer card now, so the weight-1 60 s job pinned to
		// this host starts beside the holder, and the peer takes the head.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 1)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		holderSpec, backfillSpec := cardJob("xpu", 0), cardJob("xpu", 0)
		holderSpec.Name, holderSpec.Project = "holder", rankLow
		backfillSpec.Name, backfillSpec.Project = "backfill", rankLow
		backfillSpec.Advanced = &Advanced{Pin: &Pin{Host: string(cardHost), Reason: "data_residency: the fixture's data is on this host"}}
		f.cardLearn(holderSpec, 4, time.Minute)
		f.cardLearn(backfillSpec, 3, time.Minute)
		holder := f.launchOffer(cardHost, f.rankJob(holderSpec, "holder").ID, f.cards())
		const peer fleetRole = "card-peer"
		f.joinCardsAt(peer, "xpu", 1, cardGB)
		f.advance(time.Second)
		headSpec := cardJob("xpu", 6)
		headSpec.Name, headSpec.Project = "head", rankHigh
		head := f.rankJob(headSpec, "head")
		backfill := f.rankJob(backfillSpec, "backfill")
		f.launchOffer(cardHost, backfill.ID, f.cards(cardUse{holder, 4}))
		f.launchOffer(peer, head.ID, f.cardsAt(peer, cardReport{}))
	})
	t.Run("a higher-ranked job that can start on another card of the host reserves nothing", func(t *testing.T) {
		// One host with a busy XPU card and an idle CUDA card. A weight-4
		// 6 GiB job for any platform takes the CUDA card, and the weight-1
		// 60 s XPU job starts beside the XPU holder in the same check-in.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		m := f.workers[cardHost]
		m.Devices[1].Platform, m.Devices[1].Identity = "cuda", "cuda-card-1"
		m.CapabilityProfile.Accelerators = append(m.CapabilityProfile.Accelerators, AcceleratorProfile{Type: "cuda", MemoryBytes: uint64(cardGB) << 30})
		f.workers[cardHost] = m
		f.cards()
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		holderSpec, backfillSpec := cardJob("xpu", 0), cardJob("xpu", 0)
		holderSpec.Name, holderSpec.Project = "holder", rankLow
		backfillSpec.Name, backfillSpec.Project = "backfill", rankLow
		f.cardLearn(holderSpec, 4, time.Minute)
		f.cardLearn(backfillSpec, 3, time.Minute)
		holder := f.launchOffer(cardHost, f.rankJob(holderSpec, "holder").ID, f.cards())
		// The head learns its 6 GiB peak on the CUDA card while the XPU
		// card is busy.
		headSpec := scenarioAccelerator()
		headSpec.Name, headSpec.Project = "head", rankHigh
		f.cardLearn(headSpec, 6, time.Second, cardUse{holder, 4})
		head := f.rankJob(headSpec, "head")
		backfill := f.rankJob(backfillSpec, "backfill")
		reply := f.cards(cardUse{holder, 4})
		if j := f.launchOffer(cardHost, head.ID, reply); !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("the head started on %v", j.AllocatedDevices)
		}
		if j := f.launchOffer(cardHost, backfill.ID, reply); !slices.Equal(j.AllocatedDevices, []string{"0"}) {
			t.Fatalf("the backfill started on %v", j.AllocatedDevices)
		}
	})
	t.Run("a device-exclusive head reserves its card only from the release it can use", func(t *testing.T) {
		// The card holds measured 4 GiB/30 s and 1 GiB/120 s jobs. A
		// weight-4 6 GiB job that needs the card alone can start only once
		// both release, at 120 s, so a weight-1 60 s job queued at 1 s
		// still fits before it and starts now.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 1)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		measured := func(name, project string) Spec {
			s := cardJob("xpu", 0)
			s.Name, s.Project = name, project
			return s
		}
		firstSpec, secondSpec, headSpec, backfillSpec := measured("first", rankLow), measured("second", rankLow), measured("head", rankHigh), measured("backfill", rankLow)
		headSpec.Advanced = &Advanced{Exclusive: "device"}
		f.cardLearn(firstSpec, 4, 30*time.Second)
		f.cardLearn(secondSpec, 1, 2*time.Minute)
		f.cardLearn(headSpec, 6, time.Minute)
		f.cardLearn(backfillSpec, 3, time.Minute)
		first := f.launchOffer(cardHost, f.rankJob(firstSpec, "first").ID, f.cards())
		second := f.launchOffer(cardHost, f.rankJob(secondSpec, "second").ID, f.cards(cardUse{first, 4}))
		f.advance(time.Second)
		head := f.rankJob(headSpec, "head")
		backfill := f.rankJob(backfillSpec, "backfill")
		started := f.launchOffer(cardHost, backfill.ID, f.cards(cardUse{first, 4}, cardUse{second, 1}))
		f.advance(29 * time.Second)
		f.succeed(first, cardHost)
		f.noOffers(f.cards(cardUse{second, 1}, cardUse{started, 3}), "the exclusive head waits for the 1 GiB holder")
		f.advance(31 * time.Second)
		f.succeed(started, cardHost)
		f.advance(time.Minute)
		f.succeed(second, cardHost)
		f.launchOffer(cardHost, head.ID, f.cards())
	})
	t.Run("an overrun release stops reserving the card", func(t *testing.T) {
		// The card holds a measured 4 GiB job with a 30 s record. A weight-4
		// 6 GiB job waits for it. At 25 s a weight-1 10 s job would outlast
		// that release, so it waits for the head. At 31 s the holder has
		// outrun its record: nothing says when the card frees, and the
		// backfill starts beside it.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 1)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		holderSpec, backfillSpec := cardJob("xpu", 0), cardJob("xpu", 0)
		holderSpec.Name, holderSpec.Project = "holder", rankLow
		backfillSpec.Name, backfillSpec.Project = "backfill", rankLow
		f.cardLearn(holderSpec, 4, 30*time.Second)
		f.cardLearn(backfillSpec, 3, 10*time.Second)
		holder := f.launchOffer(cardHost, f.rankJob(holderSpec, "holder").ID, f.cards())
		f.advance(time.Second)
		headSpec := cardJob("xpu", 6)
		headSpec.Name, headSpec.Project = "head", rankHigh
		head := f.rankJob(headSpec, "head")
		f.advance(24 * time.Second)
		backfill := f.rankJob(backfillSpec, "backfill")
		f.noOffers(f.cards(cardUse{holder, 4}), "a 10 s backfill at 25 s outlasts the 30 s release")
		if j := f.expect(backfill.ID, "queued", ""); j.DiagnosticCode != "backfill_reservation" || !strings.Contains(j.Reason, head.ID) {
			t.Fatalf("the backfill's wait names no reservation for the head: %q %q", j.DiagnosticCode, j.Reason)
		}
		f.advance(6 * time.Second)
		started := f.launchOffer(cardHost, backfill.ID, f.cards(cardUse{holder, 4}))
		f.advance(10 * time.Second)
		f.succeed(started, cardHost)
		f.succeed(holder, cardHost)
		f.launchOffer(cardHost, head.ID, f.cards())
	})
	t.Run("waiting heads take cards in rank order, one card each", func(t *testing.T) {
		// Card 0 holds a measured 4 GiB job for 60 s, card 1 one for 120 s.
		// Weight-4 and weight-3 6 GiB jobs can use either card: weight 4
		// takes card 0 and weight 3 card 1. A weight-1 3 min job pinned to
		// card 1 would delay weight 3, so it waits.
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		const rankMid = "rank-mid"
		f.setWeights(map[string]float64{rankHigh: 4, rankMid: 3, rankLow: 1})
		pinned := func(name, pin string) Spec {
			s := cardJob("xpu", 0)
			s.Name, s.Project = name, rankLow
			s.Advanced = &Advanced{Pin: &Pin{Device: pin, Reason: "data_residency: the fixture's data is on this card"}}
			return s
		}
		short, long, backfillSpec := pinned("short-holder", "0"), pinned("long-holder", "1"), pinned("backfill", "1")
		f.cardLearn(short, 4, time.Minute)
		f.cardLearn(long, 4, 2*time.Minute)
		f.cardLearn(backfillSpec, 3, 3*time.Minute)
		first := f.launchOffer(cardHost, f.rankJob(short, "short-holder").ID, f.cards())
		second := f.launchOffer(cardHost, f.rankJob(long, "long-holder").ID, f.cards(cardUse{first, 4}))
		f.advance(time.Second)
		head := func(name, project string) *Job {
			s := cardJob("xpu", 6)
			s.Name, s.Project = name, project
			return f.rankJob(s, name)
		}
		high, mid := head("high", rankHigh), head("mid", rankMid)
		backfill := f.rankJob(backfillSpec, "backfill")
		f.noOffers(f.cards(cardUse{first, 4}, cardUse{second, 4}), "the weight-1 job would hold card 1 past its release")
		if j := f.expect(backfill.ID, "queued", ""); j.DiagnosticCode != "backfill_reservation" || !strings.Contains(j.Reason, mid.ID) {
			t.Fatalf("the backfill's wait names no reservation for the weight-3 job: %q %q", j.DiagnosticCode, j.Reason)
		}
		f.advance(time.Minute - time.Second)
		f.succeed(first, cardHost)
		top := f.launchOffer(cardHost, high.ID, f.cards(cardUse{second, 4}))
		if !slices.Equal(top.AllocatedDevices, []string{"0"}) {
			t.Fatalf("the weight-4 job started on %v", top.AllocatedDevices)
		}
		f.advance(time.Minute)
		f.succeed(second, cardHost)
		if j := f.launchOffer(cardHost, mid.ID, f.cards(cardUse{top, 6})); !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("the weight-3 job started on %v", j.AllocatedDevices)
		}
	})
}

// cardLearn runs one complete attempt of s on the card host beside any
// running attempts, so later runs size from its card peak and know its
// duration on the card it used.
func (f *scenarioFleet) cardLearn(s Spec, cardPeak float64, took time.Duration, running ...cardUse) {
	f.t.Helper()
	j := f.launchOffer(cardHost, f.submit(s).ID, f.cards(running...))
	f.advance(took)
	done := scenarioResult(j)
	done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
	done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: 1, Complete: true}, Card: LearnedPeak{PeakGB: cardPeak, Complete: true}}}
	f.call("/api/workers/complete", done, nil)
	f.expect(j.ID, "succeeded", cardHost)
	f.advance(time.Second)
}

// rankExtensionFiles is a minimal extension bundle for one platform whose
// card setup is still pending on every worker.
func rankExtensionFiles(platform string) map[string][]byte {
	return map[string][]byte{
		"extension.yaml": []byte(`name: sample
version: '1'
purpose: Test real commands with fake resources.
platforms: [` + platform + `]
kinds: [sample]
memory_gb: 1
host_memory_gb: 0.1
run: [sh, '{extension}/run.sh']
check: [sh, check.sh]
baselines:
  kind:sample:
    input: baseline/input
    output: baseline/output
    measure: exact
    native: fixture output, not hardware qualification
    variation: fixture output is exact
`),
		"check.sh":        []byte("cat \"$MYCE_CHECK_INPUT\" > \"$MYCE_CHECK_OUTPUT\"\n"),
		"run.sh":          []byte("cat input > output\n"),
		"baseline/input":  []byte("[1,2]\n"),
		"baseline/output": []byte("[1,2]\n"),
	}
}

// setProjects replaces the policy's project settings, keeping its tiers.
func (f *scenarioFleet) setProjects(projects map[string]map[string]float64) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
		Policy   struct {
			Version int             `json:"version"`
			Tiers   json.RawMessage `json:"tiers"`
		} `json:"policy"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	body := map[string]any{"expected_revision": current.Revision, "policy": map[string]any{
		"version": current.Policy.Version, "tiers": current.Policy.Tiers, "projects": projects,
	}}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", body, nil); err != nil {
		f.t.Fatal(err)
	}
}
