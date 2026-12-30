package planrecord

import (
	"bytes"
	"compress/gzip"
	"io"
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
	// This list is independent of the projection rules. These fields carry
	// release metadata, project names, job IDs, and machine IDs.
	public := strings.Fields(`
		Frame.Release
		AttemptRef.Job Build.Jobs Build.Lead CapacityAction.Job CapacityAction.Machine CapacityAction.Project
		Comparison.Trial DeviceFit.Job DeviceFit.Machine DeviceObstacle.Job EnvironmentPreparation.Machine
		ExecutionLane.From ExtensionDeviceHold.Machine FailedTrial.Job Fence.Head Fence.Machine FormBuild.Job
		HostHold.Only IdleSlot.Job IdleSlot.Machine InputFetch.Failed InputFetch.Job InputFetch.Refused.key
		JobCopy.Missing.key JobCopy.Standby
		JobView.Allowed JobView.CarryTo JobView.Closed.key JobView.Excluded JobView.Group JobView.ID
		JobView.PinHost JobView.Project JobView.Upstream JobView.YieldTo
		LostBuilder.Machine MachineView.ID Opening.Machine PlacementTime.Machine
		Plan.Builds.key Plan.ColdJob Plan.DiskNeed.key Plan.Environments.key Plan.Openings.key Plan.Paused.value
		Plan.Prefetch.key Plan.Prefetch.value Plan.PrewarmTargets.key Plan.ProductionNeed.key
		Plan.ProductionReservations.key Plan.ProductionReservations.value Plan.PublicModelsOnly.key Plan.Ranked
		Plan.Reasons.key Plan.Standby.key Plan.Standby.value Plan.VolumeNeed.key Plan.Yields.key
		Policy.Allow.key Policy.Allow.value Policy.ClassAllow.key Policy.ClassAllow.value.key
		Policy.ClassAllow.value.value Policy.MachineClasses.key Policy.QueueNever Policy.StoredOn.key Policy.StoredOn.value
		Reason.Machine Refusal.Machine ReplicaLocation.Machine ReplicaLocation.Parent RouteKey.Machine
		RunningAttempt.LetInBy RunningAttempt.Machine RunningAttempt.StopFor RunningAttempt.StopTo
		Snapshot.AdmitReplicas Snapshot.StoreHost Snapshot.Usage.key
		Start.AfterOpenings Start.Job Start.LetInBy Start.Machine Stop.For Stop.To EnvironmentRecipe.WheelProject
	`)
	for _, mark := range marks {
		name := strings.Trim(mark, "@")
		if !slices.Contains(public, name) {
			t.Errorf("unapproved text in persisted field %s", name)
		}
	}
	if len(marks) < 50 {
		t.Fatalf("populated too few persisted markers: %d", len(marks))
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
	unzip, err := gzip.NewReader(bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	defer unzip.Close()
	payload, err := io.ReadAll(unzip)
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
	if !SameActions(pour.New().Plan(got.Input), got.Plan) || !SameActions(got.Plan, want) {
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
