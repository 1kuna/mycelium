package core

import (
	"database/sql"
	"maps"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A fan-out's common inputs are one row, whatever each piece adds or
// overrides, until the last job naming them expires.
func TestFanOutSharesInputs(t *testing.T) {
	e := newEnv(t)
	for i := range 5 {
		e.blobs.add(ref(i + 1))
	}
	rows := func() (n int) {
		t.Helper()
		db, err := sql.Open("sqlite", "file:"+e.cfg.DB+"?mode=ro")
		must(t, err)
		defer db.Close()
		must(t, db.QueryRow("SELECT count(*) FROM manifests").Scan(&n))
		return n
	}
	s := spec("train")
	s.Files = contract.FileManifest{"data": ref(1), "config": ref(2),
		piecePrefix + "b/config": ref(3), piecePrefix + "b/extra": ref(4)}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	first := e.submit(s)
	other := s
	other.Files = maps.Clone(s.Files)
	other.Files[piecePrefix+"a/extra"] = ref(5)
	second := e.submit(other)
	e.reopen()
	want := []contract.FileManifest{
		{"data": ref(1), "config": ref(2)},
		{"data": ref(1), "config": ref(3), "extra": ref(4)},
	}
	for i, id := range first.FanOut.Children {
		if got := e.stored(id).Spec.Files; !maps.Equal(got, want[i]) {
			t.Fatalf("piece %d inputs after restart: %v, want %v", i, got, want[i])
		}
	}
	_, err := e.q.Cancel(e.ctx, first.FanOut.Children[1])
	must(t, err)
	e.reopen()
	view, err := e.q.View(e.ctx)
	must(t, err)
	for _, j := range append(view.Jobs, e.job(first.FanOut.Children[1])) {
		if j.ID == first.FanOut.Children[1] && !maps.Equal(j.Spec.Files, want[1]) {
			t.Fatalf("a finished piece shows inputs %v, want %v", j.Spec.Files, want[1])
		}
	}
	if got := e.stored(first.ID).Spec.Files; !maps.Equal(got, s.Files) {
		t.Fatalf("parent inputs after restart: %v, want %v", got, s.Files)
	}
	if n := rows(); n != 1 {
		t.Fatalf("%d manifests for two fan-outs with the same common inputs", n)
	}
	for i, id := range []string{first.ID, second.ID} {
		_, err := e.q.Cancel(e.ctx, id)
		must(t, err)
		e.clock.Advance(RecordRetention + time.Hour)
		must(t, e.q.PruneRecords(e.ctx))
		if _, err := e.q.Job(e.ctx, id); code(err) != contract.CodeJobUnknown {
			t.Fatalf("job %d did not expire: %v", i, err)
		}
		if n := rows(); n != 1-i {
			t.Fatalf("%d manifests after %d of 2 fan-outs expired", n, i+1)
		}
	}
}

// A piece's shared inputs outlive it for as long as its fan-out needs them,
// then for the whole retention after the fan-out finishes.
func TestSharedInputsAreHeld(t *testing.T) {
	e := newEnv(t)
	e.cfg.FileRetention = 24 * time.Hour
	e.reopen()
	e.blobs.add(ref(1), ref(2))
	must(t, e.q.FileStored(e.ctx, ref(1)))
	must(t, e.q.FileStored(e.ctx, ref(2)))
	s := spec("train")
	s.Files = contract.FileManifest{"data": ref(1), piecePrefix + "b/data": ref(2)}
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	j := e.submit(s)
	expired := func(wait time.Duration) int {
		t.Helper()
		e.clock.Advance(wait)
		refs, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
		must(t, err)
		return len(refs)
	}
	_, err := e.q.Cancel(e.ctx, j.FanOut.Children[0])
	must(t, err)
	if n := expired(48 * time.Hour); n != 0 {
		t.Fatalf("%d inputs of a live fan-out expired", n)
	}
	_, err = e.q.Cancel(e.ctx, j.ID)
	must(t, err)
	if n := expired(23 * time.Hour); n != 0 {
		t.Fatalf("%d inputs expired before their retention", n)
	}
	if n := expired(2 * time.Hour); n != 2 {
		t.Fatalf("%d inputs expired after their retention, want 2", n)
	}
}

// Demand is a list of every waiting job's inputs, so a worker gets it when
// it changes and not with every check-in (#3266).
func TestDemandIsSentWhenItChanges(t *testing.T) {
	e := newEnv(t)
	e.blobs.add(ref(1), ref(2))
	c := workerRound(0)
	round := func() contract.CheckinReply {
		t.Helper()
		c.Round++
		c.Sample.At = e.clock.Now()
		reply, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		if got := reply.NeededVersion == c.NeededVersion; got != (reply.Needed == nil) {
			t.Fatalf("version %q after %q came with %v", reply.NeededVersion, c.NeededVersion, reply.Needed)
		}
		c.NeededVersion = reply.NeededVersion
		return reply
	}
	// The only machine these jobs may use is off, so they keep waiting.
	e.checkin("elsewhere", "s")
	_, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "elsewhere", Off: true, Reason: "test"})
	must(t, err)
	hold := func(n int) contract.Job {
		s := spec("train")
		s.AllowedMachines = []string{"elsewhere"}
		s.Files = contract.FileManifest{"data": ref(n)}
		return e.submit(s)
	}
	first := hold(1)
	if got := round().Needed; len(got) != 1 {
		t.Fatalf("first check-in named %v", got)
	}
	if got := round().Needed; got != nil {
		t.Fatalf("unchanged demand sent again: %v", got)
	}
	hold(1) // the same key, so nothing to send
	if got := round().Needed; got != nil {
		t.Fatalf("unchanged demand sent again: %v", got)
	}
	hold(2)
	if got := round().Needed; len(got) != 2 {
		t.Fatalf("new demand: %v", got)
	}
	e.reopen()
	if got := round().Needed; len(got) != 2 {
		t.Fatalf("demand after restart: %v", got)
	}
	_, err = e.q.Cancel(e.ctx, first.ID)
	must(t, err)
	if got := round().Needed; got != nil {
		t.Fatalf("another job still needs the cancelled job's input: %v", got)
	}
}

// Pricing a shared list once must give each piece what walking all its
// files would.
func TestSharedInputsPriceTheSame(t *testing.T) {
	t.Parallel()
	list := func(names ...string) contract.FileManifest {
		m := contract.FileManifest{}
		for _, name := range names {
			m[name] = ref(len(name))
		}
		return m
	}
	shared, err := store.ShareInputs(list("a", "bb", "ccc"))
	must(t, err)
	for name, test := range map[string]struct {
		own, upstream contract.FileManifest
		spec          contract.Spec
	}{
		"nothing else":      {},
		"own files":         {own: list("dddd", "x")}, // x has the content of a
		"own file replaces": {own: contract.FileManifest{"a": ref(9)}},
		"upstream files":    {own: list("dddd"), upstream: list("eeeee")},
		"upstream replaces": {upstream: contract.FileManifest{"bb": ref(9)}},
		"declared sizes": {own: list("dddd"), spec: contract.Spec{Disk: &contract.DiskNeeds{InputBytes: 1 << 40},
			SharedInputs: map[string]contract.SharedInput{"s": {SHA256: ref(8).SHA256, SizeBytes: 5}}}},
	} {
		j := &store.Job{Spec: test.spec}
		if test.upstream != nil {
			j.Dependency = &contract.DependencyState{Files: test.upstream}
		}
		j.TakeInputs(shared, test.own)
		walked := *j
		walked.Common = nil
		if got, want := mountedInputs(j), mountedInputs(&walked); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, want %+v", name, got, want)
		}
	}
	if want := list("a", "bb", "ccc"); !maps.Equal(shared.Files.Files, want) || len(shared.Files.Keys()) != 3 {
		t.Fatalf("pricing changed the shared list: %v", shared.Files.Files)
	}
}
