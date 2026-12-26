package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf16"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/localfs"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
	"mycelium/v7/wsl"
)

type windowsQualificationReport struct {
	Version, Root, Result string
}

// Run against a disposable local queue while lending is Off. The installed
// worker's queue never receives canaries or the qualification report.
func windowsQualification(out io.Writer, retry bool) error {
	lending, err := install.OpenWindowsLending()
	if err != nil {
		return err
	}
	defer lending.Close()
	n := lending.Node
	if err := worker.CheckStorageIdle(n.StateRoot); err != nil {
		return err
	}
	path := filepath.Join(n.StateRoot, "windows-qualification.json")
	var report windowsQualificationReport
	if b, err := os.ReadFile(path); !retry && err == nil && json.Unmarshal(b, &report) == nil &&
		report.Version == version && report.Root == n.StateRoot && report.Result != "" {
		_, err := fmt.Fprintln(out, report.Result)
		return err
	}

	// The trial runs two short jobs on the same CUDA device and a longer
	// native command. Leave enough time for WSL boot and queue check-ins.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	result := "This PC passed its checks. It can run Windows, Linux and GPU jobs."
	if err := qualifyWindows(ctx, n); err != nil {
		result = "Some checks did not pass. " + err.Error()
	}
	report = windowsQualificationReport{Version: version, Root: n.StateRoot, Result: result}
	data, err := json.Marshal(report)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(n.StateRoot, ".qualification-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, result)
	return err
}

func qualifyWindows(ctx context.Context, n contract.NodeConfig) (err error) {
	where, err := wsl.Location(n.WSLDistro)
	if err != nil || !strings.EqualFold(filepath.Clean(where), filepath.Join(filepath.Dir(n.StateRoot), "wsl")) {
		return errors.New("The dedicated WSL2 disk is outside the selected storage folder.")
	}
	vhd, err := os.Stat(filepath.Join(where, "ext4.vhdx"))
	if err != nil || !vhd.Mode().IsRegular() || vhd.Size() == 0 {
		return errors.New("The WSL2 virtual disk is unavailable.")
	}
	disk, err := probe.Volume(n.StateRoot)
	if err != nil || disk.FreeBytes <= localfs.DiskFloor(disk.TotalBytes) {
		return errors.New("The selected drive is unavailable or below Mycelium’s free-space floor.")
	}
	root, err := os.MkdirTemp(n.StateRoot, ".qualification-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err = errors.Join(err, wsl.Terminate(stop, n.WSLDistro))
	}()
	if err := refreshWindowsGuest(ctx, n.WSLDistro); err != nil {
		return err
	}
	guest, err := wsl.Open(ctx, ctx, n.WSLDistro, n.StateRoot)
	if err != nil {
		return fmt.Errorf("Start WSL2: %w", err)
	}
	defer guest.Close()
	g, err := guest.Sample(ctx, true)
	if err != nil || g.Device == nil {
		return errors.New("WSL2 did not report a CUDA device. Check WSL2 and the Windows NVIDIA driver, then retry.")
	}

	// One worker announces both lanes using the same production assembly.
	n = windowsTrialNode(root)
	r := &wsl.Runner{Native: runtime.New(runtime.Config{StateRoot: n.StateRoot}), Guest: guest, Clock: contract.SystemClock{}}
	nativeProbe := probe.Local(n)
	defer nativeProbe.Close()
	p := &wsl.Probe{Prober: nativeProbe, Guest: guest}
	c, cfg, closeTrial, err := windowsTrial(root, n, r, p)
	if err != nil {
		return err
	}
	defer closeTrial()
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- dev.RunWorker(run, cfg) }()
	defer func() {
		cancel()
		<-done
	}()

	native := windowsTrialSpec("native", "windows", "cpu", "powershell.exe", "-NoProfile", "-NonInteractive",
		"-EncodedCommand", windowsScript(nativeTrial))
	native.Outputs = map[string]string{"native.txt": "native.txt"}
	cuda := windowsTrialSpec("wsl-cuda", "linux", "cuda", "/usr/bin/python3", "-I", "-c", cudaTrial)
	cuda.Outputs = map[string]string{"cuda.txt": "cuda.txt"}
	cuda.Needs.MemoryGB = 0.125
	a, err := c.Submit(ctx, native, "")
	if err != nil {
		return err
	}
	b, err := c.Submit(ctx, cuda, "")
	if err != nil {
		return err
	}
	cuda.Name = "wsl-cuda-next"
	d, err := c.Submit(ctx, cuda, "")
	if err != nil {
		return err
	}
	for _, j := range []*contract.Job{&a, &b, &d} {
		*j, err = waitWindowsJob(ctx, c, j.ID, func(g contract.Job) bool { return g.State.Terminal() })
		if err != nil {
			return fmt.Errorf("Wait for %s: %w", j.Spec.Name, err)
		}
		if j.State != contract.StateSucceeded {
			logs, _ := c.Logs(ctx, j.ID, 0)
			if len(logs) > 0 {
				return fmt.Errorf("%s failed: %s", j.Spec.Name, strings.TrimSpace(logs[len(logs)-1].Text))
			}
			return fmt.Errorf("%s failed: %s", j.Spec.Name, j.Reason)
		}
	}
	nativeRun, err := readTrialInterval(ctx, c, root, a, "native.txt")
	if err != nil {
		return err
	}
	firstCUDA, err := readTrialInterval(ctx, c, root, b, "cuda.txt")
	if err != nil {
		return err
	}
	nextCUDA, err := readTrialInterval(ctx, c, root, d, "cuda.txt")
	if err != nil {
		return err
	}
	if a.Machine == "" || a.Machine != b.Machine || a.Machine != d.Machine || !nativeRun.overlaps(firstCUDA) {
		return errors.New("The native and CUDA jobs did not overlap on one worker.")
	}
	if b.DeviceExclusive == nil || !*b.DeviceExclusive || d.DeviceExclusive == nil || !*d.DeviceExclusive ||
		len(b.AllocatedDevices) != 1 || len(d.AllocatedDevices) != 1 || b.AllocatedDevices[0] != d.AllocatedDevices[0] ||
		firstCUDA.overlaps(nextCUDA) {
		return errors.New("The queue did not demonstrate exclusive use of one CUDA device.")
	}
	return nil
}

type trialInterval struct{ start, end int64 }

func (a trialInterval) overlaps(b trialInterval) bool {
	return a.start < b.end && b.start < a.end
}

func readTrialInterval(ctx context.Context, c *client.Client, root string, job contract.Job, name string) (trialInterval, error) {
	var interval trialInterval
	ref, ok := job.OutputRefs[name]
	if !ok {
		return interval, fmt.Errorf("The %s output did not return from the selected storage drive.", job.Spec.Name)
	}
	path := filepath.Join(root, job.ID+"-"+name)
	if err := c.Get(ctx, ref, path); err != nil {
		return interval, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return interval, err
	}
	if _, err := fmt.Sscan(string(data), &interval.start, &interval.end); err != nil || interval.start >= interval.end {
		return interval, fmt.Errorf("The %s job did not record a usable runtime interval.", job.Spec.Name)
	}
	return interval, nil
}

func windowsScript(script string) string {
	var bytes []byte
	for _, code := range utf16.Encode([]rune(script)) {
		bytes = binary.LittleEndian.AppendUint16(bytes, code)
	}
	return base64.StdEncoding.EncodeToString(bytes)
}

const nativeTrial = `
$ErrorActionPreference = 'Stop'
$start = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
Start-Sleep -Seconds 24
$end = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
[IO.File]::WriteAllText('native.txt', "$start $end")
`

const cudaTrial = `
import ctypes as c
import time

cuda = c.CDLL("libcuda.so.1")

def check(name, *args):
    status = getattr(cuda, name)(*args)
    if status:
        raise RuntimeError(f"{name} returned CUDA error {status}")

device = c.c_int()
context = c.c_void_p()
memory = c.c_uint64()
check("cuInit", 0)
check("cuDeviceGet", c.byref(device), 0)
check("cuDevicePrimaryCtxRetain", c.byref(context), device)
check("cuCtxSetCurrent", context)
started = time.time_ns() // 10**6
check("cuMemAlloc_v2", c.byref(memory), c.c_size_t(4096))
check("cuMemsetD8_v2", memory, c.c_ubyte(42), c.c_size_t(4096))
data = c.create_string_buffer(4096)
check("cuMemcpyDtoH_v2", data, memory, c.c_size_t(4096))
if data.raw != bytes([42]) * 4096:
    raise RuntimeError("CUDA memory round-trip returned incorrect bytes")
# Keep the device leased across queue check-ins to observe exclusion.
time.sleep(6)
check("cuMemFree_v2", memory)
ended = time.time_ns() // 10**6
with open("cuda.txt", "w") as out:
    out.write(f"{started} {ended}\n")
`

func windowsTrialNode(root string) contract.NodeConfig {
	state := filepath.Join(root, "worker")
	return contract.NodeConfig{Host: "windows-qualification", Roles: []string{"worker"}, Role: "node",
		StateRoot: state, CacheRoot: filepath.Join(state, "cache")}
}

func windowsTrial(root string, n contract.NodeConfig, r contract.Runner, p contract.Prober) (*client.Client, dev.WorkerConfig, func(), error) {
	if err := localfs.ProtectWindowsData(root); err != nil {
		return nil, dev.WorkerConfig{}, nil, err
	}
	token := rand.Text()
	clock := contract.SystemClock{}
	q, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(root, "queue", "queue.db"), Clock: clock,
		API: api.Options{Token: token, Release: version}})
	if err != nil {
		return nil, dev.WorkerConfig{}, nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		q.Close()
		return nil, dev.WorkerConfig{}, nil, err
	}
	n.Queue = "http://" + ln.Addr().String()
	c, err := client.New(client.Config{Queue: n.Queue, Token: token})
	if err != nil {
		ln.Close()
		q.Close()
		return nil, dev.WorkerConfig{}, nil, err
	}
	srv := &http.Server{Handler: q.Handler}
	go srv.Serve(ln)
	run, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(run) }()
	closeTrial := func() {
		cancel()
		<-done
		srv.Close()
		q.Close()
	}
	cfg := dev.WorkerConfig{Node: n, API: c, Transfer: files.NewTransfer(n.Queue, token, nil),
		Prober: p, Runner: r, Clock: clock, Version: version}
	return c, cfg, closeTrial, nil
}

func windowsTrialSpec(name, os, platform string, cmd ...string) contract.Spec {
	return contract.Spec{Name: name, Project: "qualification", Run: contract.RunSpec{Command: cmd},
		Targets: []contract.ExecutionTarget{{OS: os, Arch: "amd64", Platform: platform}},
		Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{platform}}, CPUCores: 1, HostMemoryGB: 0.5}}
}

func waitWindowsJob(ctx context.Context, c *client.Client, id string, until func(contract.Job) bool) (contract.Job, error) {
	for {
		j, err := c.Job(ctx, id, "")
		if err != nil || until(j) {
			return j, err
		}
		_, err = c.Wait(ctx, contract.WaitRequest{IDs: []string{id}, After: map[string]uint64{id: j.Revision}, Seconds: 10})
		if err != nil {
			return j, err
		}
	}
}
