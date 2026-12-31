package planrecord

import (
	"bytes"
	"compress/gzip"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ugorji/go/codec"
	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

// Put a distinct marker in every string and byte field, including map keys.
// Read the encoded payload itself so a field discarded by the reader cannot
// evade this check.
func TestPlanRecordingAllowsOnlyNamedText(t *testing.T) {
	var raw Frame
	markText(reflect.ValueOf(&raw).Elem(), "Frame")
	_, payload := writeAndRead(t, raw)
	marks := regexp.MustCompile(`@@[a-zA-Z0-9.]+@@`).FindAllString(string(payload), -1)
	if len(marks) > 0 {
		t.Fatalf("unapproved text in persisted fields: %v", marks)
	}
}

func markText(v reflect.Value, field string) {
	marker := "@@" + field + "@@"
	switch v.Kind() {
	case reflect.String:
		v.SetString(marker)
	case reflect.Interface:
		if v.Type().NumMethod() == 0 {
			v.Set(reflect.ValueOf(marker))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanSet() {
				markText(f, v.Type().Name()+"."+v.Type().Field(i).Name)
			}
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		markText(v.Elem(), field)
	case reflect.Map:
		key, item := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		markText(key, field+".key")
		markText(item, field+".value")
		v.Set(reflect.MakeMap(v.Type()))
		v.SetMapIndex(key, item)
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice {
			n := 1
			if v.Type().Elem().Kind() == reflect.Uint8 {
				n = len(marker)
			}
			v.Set(reflect.MakeSlice(v.Type(), n, n))
		}
		if v.Type().Elem().Kind() == reflect.Uint8 {
			for i := range min(v.Len(), len(marker)) {
				v.Index(i).SetUint(uint64(marker[i]))
			}
		} else {
			for i := range v.Len() {
				markText(v.Index(i), field)
			}
		}
	}
}

func writeAndRead(t *testing.T, raw Frame) (Frame, []byte) {
	t.Helper()
	dir := privateDir(t)
	root, lock, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	defer lock.Close()
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	if n, err := w.write(time.Now().UTC(), raw); err != nil || n == 0 {
		t.Fatalf("write %d bytes: %v", n, err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}
	encoded, err := os.ReadFile(w.file.Name())
	if err != nil {
		t.Fatal(err)
	}
	decode, stream, err := Read(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var got Frame
	if err := decode.Decode(&got); err != nil {
		t.Fatal(err)
	}
	plain, closer, err := Read(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	payload, err := plain.payload()
	if err != nil {
		t.Fatal(err)
	}
	return got, payload
}

func TestPlanRecordingReplaysPrivateRecipeAndMove(t *testing.T) {
	s := fixture(3)
	first, second := &s.Machines[0], &s.Machines[1]
	first.Off = "private maintenance note"
	job := &s.Jobs[0]
	job.Entry = "private-entry"
	job.Variants[0].Environment = &contract.EnvironmentRecipe{
		Key: "internal-recipe-name", LockFile: "private/pylock.toml", Files: map[string][]byte{"private/pylock.toml": []byte("private lock contents")},
		Build: []string{"private build argument"}, Manifest: "manifest-private",
	}
	job.Variants[0].Tools = []string{"private-tool"}
	job.Variants[0].CompareTools = true
	second.Inventory.Tools = []string{"private-tool"}
	second.Inventory.ToolVersions = map[string]string{"private-tool": "private-tool-path"}
	second.Ready = []string{job.Variants[0].Environment.Key}
	second.Inventory.StorageRole = contract.StorageMachine
	second.Inventory.Fingerprint = "hardware-fingerprint"
	second.Inventory.WheelImages = true
	job.Ephemeral = true
	running := &s.Jobs[2]
	running.State = contract.StateRunning
	running.Running = &contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: running.ID, Attempt: 1}, Machine: first.ID, Cores: 2, Class: running.Class,
		StartedAt: s.Now.Add(-time.Second), Expected: map[string]uint64{"ram": 4 << 30}, Resumable: true,
	}
	first.Running = []contract.RunningAttempt{*running.Running}
	first.Sample.Attempts = []contract.AttemptReading{{Ref: running.Running.Ref, Frozen: true}}
	running.Estimates[contract.RouteKey{Machine: first.ID}] = contract.Estimate{
		Duration: time.Hour, Success: 1, Samples: 20, Cores: 2, PeakHost: 4 << 30,
	}
	running.Estimates[contract.RouteKey{Machine: second.ID}] = contract.Estimate{
		Duration: time.Minute, Success: 1, Samples: 20, Cores: 2, PeakHost: 4 << 30,
	}
	want := pour.New().Plan(s)
	if !slices.ContainsFunc(want.Starts, func(start contract.Start) bool {
		return start.Job == job.ID && start.Machine == second.ID && !start.Prepare
	}) || len(want.Stops) == 0 {
		t.Fatalf("fixture must exercise a warm recipe and a stop (starts %v, stops %v)", want.Starts, want.Stops)
	}
	got, contents := writeAndRead(t, Frame{Input: s, Plan: want})
	for _, secret := range []string{"private", "internal-recipe-name", "pylock.toml"} {
		if bytes.Contains(contents, []byte(secret)) {
			t.Errorf("persisted private data %q", secret)
		}
	}
	recipe := got.Input.Jobs[0].Variants[0].Environment
	if !recipe.LockedWheels() || len(recipe.Build) != 1 || recipe.Build[0] != "" || recipe.Key != got.Input.Machines[1].Ready[0] {
		t.Fatal("replay lost recipe format, build presence or cache equality")
	}
	if job.Variants[0].Environment.LockFile != "private/pylock.toml" || job.Entry != "private-entry" || job.Variants[0].Tools[0] != "private-tool" {
		t.Fatal("recording changed the live snapshot")
	}
	if !SameActions(pour.New().Plan(got.Input), got.Plan) {
		t.Fatal("round trip changed starts or stops")
	}
}

func TestPlanRecordingReaderRejectsRawFormat(t *testing.T) {
	var encoded bytes.Buffer
	stream := gzip.NewWriter(&encoded)
	if err := codec.NewEncoder(stream, handle).Encode(Frame{}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if _, stream, err := Read(&encoded); err == nil {
		stream.Close()
		t.Fatal("reader accepted a raw recording")
	}
}

func TestPlanRecordingTokensJoinCacheAndRefusal(t *testing.T) {
	digest := strings.Repeat("a", 64)
	file, tree, build := "files/"+digest, "trees/"+digest, "env/"+digest
	s := fixture(1)
	j, m := &s.Jobs[0], &s.Machines[0]
	j.Inputs = []string{file, tree}
	j.ModelInputs = []string{tree}
	j.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{file: 10, tree: 20}}
	j.Refusals = contract.Refusals{{Machine: m.ID, Content: file}, {Machine: m.ID, Content: build}}
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: digest}
	j.Estimates[contract.RouteKey{Machine: m.ID}] = contract.Estimate{
		Comparisons: contract.Comparisons{{Trial: "/private/trial"}},
	}
	m.Cached, m.Ready = []string{file, tree}, []string{digest}
	m.RecentInputs = map[string]bool{file: true}
	m.Sample.Disk = []contract.DiskVolume{{Writes: []contract.PendingWrite{{Content: file}, {Content: build}}}}
	m.Sample.InputFetch = &contract.InputFetch{Job: j.ID, Failed: "/private/path", Refused: map[string]string{"/private/path": "free text"}}
	m.Environments = map[string]contract.EnvironmentPreparation{
		digest: {State: contract.EnvironmentBuilding, ReservedRAM: 1 << 30}, strings.Repeat("b", 64): {State: contract.EnvironmentBuilding},
	}

	stops := map[string]map[string]string{m.ID: {digest: j.ID}}
	got, payload := writeAndRead(t, Frame{Input: s, Plan: contract.Plan{BuildStops: stops}})
	if bytes.Contains(payload, []byte(digest)) || bytes.Contains(payload, []byte("/private/")) {
		t.Fatal("capture exposed a digest or unverified job reference")
	}
	replayed, machine := got.Input.Jobs[0], got.Input.Machines[0]
	f, tr := replayed.Inputs[0], replayed.Inputs[1]
	env := replayed.Variants[0].Environment.Key
	if got.Plan.BuildStops[machine.ID][env] != replayed.ID {
		t.Fatal("build release did not retain the machine, recipe and job joins")
	}
	if !strings.HasPrefix(f, "files/") || !strings.HasPrefix(tr, "trees/") || replayed.ModelInputs[0] != tr ||
		replayed.SetupDisk.Cache[f] != 10 || replayed.SetupDisk.Cache[tr] != 20 ||
		!slices.Equal(machine.Cached, replayed.Inputs) || !machine.RecentInputs[f] ||
		machine.Sample.Disk[0].Writes[0].Content != f || replayed.Refusals[0].Content != f || machine.Environments[env].ReservedRAM != 1<<30 {
		t.Fatal("cache and refusal tokens did not join")
	}
	if machine.Ready[0] != env || machine.Sample.Disk[0].Writes[1].Content != "env/"+env || replayed.Refusals[1].Content != "env/"+env {
		t.Fatal("environment tokens did not join")
	}
	active := contract.ActiveBuilds(machine.Environments)
	if len(active) != 2 || contract.ReplaceableBuild(0, nil, active) != env {
		t.Fatal("tokenization changed the equal-tier build selected to yield")
	}
	fetch := machine.Sample.InputFetch
	if fetch.Job != replayed.ID || fetch.Failed == "" || fetch.Refused[fetch.Failed] == "" ||
		replayed.Estimates[contract.RouteKey{Machine: machine.ID}].Comparisons[0].Trial == "" {
		t.Fatal("tokenization lost a fetch or trial reference")
	}
}

func TestPlanRecordingDetectsDifferentBuildToYield(t *testing.T) {
	plan := func(replaces, yields string) contract.Plan {
		return contract.Plan{
			Builds: map[string][]*contract.Build{"worker": {{Replaces: replaces}}},
			Yields: map[string]string{"worker": yields},
		}
	}
	want := plan("first", "second")
	if !SameActions(want, plan("first", "second")) ||
		SameActions(want, plan("second", "second")) ||
		SameActions(want, plan("first", "first")) {
		t.Fatal("replay comparison missed a different build to yield")
	}
}

func TestPlanRecordingReplaysPrewarmWithLendingOff(t *testing.T) {
	s := fixture(1)
	for i := range s.Machines {
		s.Machines[i].Prewarm = true
		s.Machines[i].Inventory.WheelImages = true
	}
	s.Machines[0].Inventory.Chassis, s.Machines[0].Lending = "laptop", false
	s.Machines[0].Environments = map[string]contract.EnvironmentPreparation{
		"recipe": {State: contract.EnvironmentBuilding},
	}
	s.Jobs[0].Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe", LockFile: "pylock.toml"}
	want := pour.New().Plan(s)
	if len(want.Builds[s.Machines[1].ID]) != 1 {
		t.Fatal("fixture did not offer prewarm on the second machine")
	}
	got, _ := writeAndRead(t, Frame{Input: s, Plan: want})
	if !SameActions(pour.New().Plan(got.Input), got.Plan) {
		t.Fatal("round trip changed the prewarm offer")
	}
}

// The committing queue can only produce some move and standby fields after
// a running attempt has saved data. Exercise those references in a synthetic
// frame so the real worker test need not execute and checkpoint a payload.
func TestPlanRecordingMasksMoveAndStandbyReferences(t *testing.T) {
	s := fixture(1)
	const unknown = "host:730166672345"
	job, machine := &s.Jobs[0], s.Machines[0].ID
	job.Copy = &contract.JobCopy{Missing: map[string]int64{machine: 10, unknown: 20}, Standby: machine}
	job.Running = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: job.ID, Attempt: 1}, Machine: machine, StopTo: unknown}
	plan := contract.Plan{
		Stops:   []contract.Stop{{Ref: job.Running.Ref, To: unknown, Cause: contract.StopMove}},
		Standby: map[string]string{job.ID: machine},
	}
	got, payload := writeAndRead(t, Frame{Input: s, Plan: plan})
	if bytes.Contains(payload, []byte("730166672345")) {
		t.Fatal("recording exposed unknown move or standby text")
	}
	j, m := got.Input.Jobs[0], got.Input.Machines[0].ID
	if j.Copy.Standby != m || j.Copy.Missing[m] != 10 || got.Plan.Standby[j.ID] != m ||
		got.Plan.Stops[0].To != j.Running.StopTo || j.Copy.Missing[j.Running.StopTo] != 20 {
		t.Fatal("move and standby references no longer join")
	}
}

func TestPlanRecordingRejectsUnapprovedOutput(t *testing.T) {
	s := fixture(1)
	s.Machines[0].Inventory.Devices = []contract.Device{{ID: "cuda:731947612345", Platform: "cuda"}}
	field := rules[reflect.TypeFor[contract.Device]()]["ID"]
	unsafe := field
	unsafe.value = func(_ projector, s string) string { return s }
	rules[reflect.TypeFor[contract.Device]()]["ID"] = unsafe
	t.Cleanup(func() { rules[reflect.TypeFor[contract.Device]()]["ID"] = field })
	w := &writer{days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	if n, err := w.write(s.Now, Frame{Input: s}); n != 0 || err != nil || w.losses[privacyGuard] != 1 || w.file != nil {
		t.Fatalf("unapproved frame reached disk: bytes=%d err=%v rejected=%d", n, err, w.losses[privacyGuard])
	}
}

func TestPlanRecordingRejectsPoolNameCollisions(t *testing.T) {
	for _, name := range []string{"cpu", "ram", "card"} {
		for _, field := range []string{"Device.ID", "DiskVolume.ID"} {
			t.Run(field+"/"+name, func(t *testing.T) {
				s := fixture(1)
				m := &s.Machines[0]
				if field == "Device.ID" {
					m.Inventory.Devices = []contract.Device{{ID: name, Platform: "cuda"}}
				} else {
					m.Sample.Disk = []contract.DiskVolume{{ID: name}}
				}
				raw := Frame{Input: s}
				if _, got := newProjector().frame(raw); got != field {
					t.Fatalf("rejection field = %q, want %q", got, field)
				}
				w := &writer{days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
				if n, err := w.write(s.Now, raw); n != 0 || err != nil || w.losses[privacyGuard] != 1 || w.file != nil {
					t.Fatalf("collision reached disk: bytes=%d err=%v rejected=%d", n, err, w.losses[privacyGuard])
				}
			})
		}
	}
}

func TestPlanRecordingPreservesDarwinStorageBlockWithoutItsPath(t *testing.T) {
	s := fixture(1)
	s.Machines = s.Machines[:1]
	inv := &s.Machines[0].Inventory
	inv.Kind.OS, inv.Kind.Arch, inv.DarwinJobSlots = "darwin", "arm64", 1
	s.Jobs[0].Variants[0].Target.OS, s.Jobs[0].Variants[0].Target.Arch = inv.Kind.OS, inv.Kind.Arch
	if plan := pour.New().Plan(s); len(plan.Starts) != 1 {
		t.Fatalf("healthy fixture did not start: %+v", plan.Reasons)
	}
	const privatePath = "/private/fixture/worker.log"
	inv.DarwinPlainJobFailure = "restrict access to " + privatePath
	plan := pour.New().Plan(s)
	if len(plan.Starts) != 0 || plan.Reasons[s.Jobs[0].ID].Code != contract.ReasonLaunchFailure {
		t.Fatalf("live planner did not block unsafe storage: %+v", plan)
	}
	frame, payload := writeAndRead(t, Frame{Input: s, Plan: plan})
	if bytes.Contains(payload, []byte(privatePath)) {
		t.Fatal("stored the private worker path")
	}
	if got := pour.New().Plan(frame.Input); len(got.Starts) != 0 || got.Reasons[frame.Input.Jobs[0].ID].Code != contract.ReasonLaunchFailure {
		t.Fatalf("replay lost the unsafe storage block: %+v", got)
	}
}
