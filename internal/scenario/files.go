package scenario

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func (suite suite) files(t *testing.T) {
	t.Run("upload resumes at durable offset after queue restart", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		data := []byte("resumable input")
		ref := fileRef(data)
		response, err := f.client.request(f.ctx, http.MethodPost, uploadPath, nil, map[string]string{
			"Tus-Resumable":   "1.0.0",
			"Upload-Length":   strconv.Itoa(len(data)),
			"Upload-Metadata": "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256)),
		})
		if err != nil {
			t.Fatal(err)
		}
		location, err := url.Parse(response.Header.Get("Location"))
		response.Body.Close()
		if response.StatusCode != http.StatusCreated || err != nil || location.Path == "" {
			t.Fatalf("create upload: HTTP %d, location %v (%v)", response.StatusCode, location, err)
		}
		const split = 5
		patch := func(offset int, chunk []byte) {
			t.Helper()
			response, err := f.client.request(f.ctx, http.MethodPatch, location.RequestURI(), bytes.NewReader(chunk), map[string]string{
				"Tus-Resumable": "1.0.0", "Upload-Offset": strconv.Itoa(offset), "Content-Type": "application/offset+octet-stream",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusNoContent || response.Header.Get("Upload-Offset") != strconv.Itoa(offset+len(chunk)) {
				t.Fatalf("write at %d: HTTP %d, offset %q", offset, response.StatusCode, response.Header.Get("Upload-Offset"))
			}
		}
		patch(0, data[:split])
		f.restart()
		response, err = f.client.request(f.ctx, http.MethodHead, location.RequestURI(), nil, map[string]string{"Tus-Resumable": "1.0.0"})
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK || response.Header.Get("Upload-Offset") != strconv.Itoa(split) {
			t.Fatalf("resume upload: HTTP %d, offset %q", response.StatusCode, response.Header.Get("Upload-Offset"))
		}
		patch(split, data[split:])
		if err := f.client.DownloadFile(f.ctx, ref, filepath.Join(t.TempDir(), "input")); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("verified results deliver to a NAS destination", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		spec := scenarioJob()
		spec.Advanced = &Advanced{OutputDelivery: "async_nas"}
		spec.Disk = &DiskNeeds{OutputBytes: 1024}
		spec.Outputs = map[string]string{"result.txt": "results"}
		j := f.start(cpuNode, f.submit(spec).ID)
		const content = "verified output"
		result := scenarioResult(j)
		result.Success, result.OutputRefs = true, FileManifest{"result.txt": f.upload(content)}
		f.call("/api/files/result", result, nil)
		f.call("/api/workers/complete", result, nil)
		f.expectResult(j.ID, "succeeded", cpuNode, map[string]string{"result.txt": content})
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			f.advance(0)
			if status := f.expect(j.ID, "succeeded", cpuNode); status.Delivery != nil && status.Delivery.State == "verified" {
				break
			}
			select {
			case <-f.ctx.Done():
				t.Fatal("verified output did not reach its delivery path")
			case <-tick.C:
			}
		}
		path := filepath.Join(f.root, "delivery", "results", j.ID, strconv.Itoa(j.Attempt), "result.txt")
		if data, err := os.ReadFile(path); err != nil || string(data) != content {
			t.Fatalf("delivered output = %q (%v)", data, err)
		}
	})

	t.Run("finished files stay available for three days", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		files := map[string]string{"result.txt": "retained result"}
		f.finish(j, files)
		f.advance(72*time.Hour - time.Second)
		f.expectResult(j.ID, "succeeded", cpuNode, files)
		if f.expect(j.ID, "succeeded", cpuNode).FilesExpired {
			t.Fatal("finished files expired before three days")
		}
		f.advance(time.Second)
		if !f.expect(j.ID, "succeeded", cpuNode).FilesExpired {
			t.Fatal("finished files did not expire at three days")
		}
		f.restart()
		if !f.expect(j.ID, "succeeded", cpuNode).FilesExpired {
			t.Fatal("restart lost the expiry decision")
		}
	})

	t.Run("restart preserves the latest immutable generation and fences the former worker", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		s := scenarioAccelerator()
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
		a := f.start(smallGPU, f.submit(s).ID)
		const data = "accepted progress"
		f.checkpoint(a, 1, "previous progress")
		ref := f.checkpoint(a, 2, data)
		conflict, _ := f.checkpointPublication(a, 2, "different bytes")
		f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/files/checkpoint", conflict, nil), http.StatusBadRequest)
		older, _ := f.checkpointPublication(a, 1, "previous progress")
		f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/files/checkpoint", older, nil), http.StatusConflict)
		f.join(peerGPU)
		f.leave(smallGPU, true)
		f.stop(a, smallGPU)
		f.call("/api/workers/complete", scenarioResult(a), nil)
		f.restart()
		b := f.resume(peerGPU, a.ID, 2, ref, data)
		stale, _ := f.checkpointPublication(a, 3, "late save")
		f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/files/checkpoint", stale, nil), http.StatusConflict)
		f.expectRefusal(f.client.downloadCheckpoint(f.ctx, a, ref, filepath.Join(t.TempDir(), "stale")), http.StatusConflict)
		f.succeed(b, peerGPU)
	})

	for _, policy := range []string{"", "local_first"} {
		name := policy
		if name == "" {
			name = "implicit"
		}
		t.Run("running "+name+" writer keeps its attempt after queue replacement", func(t *testing.T) {
			f := suite.newScenarioFleet(t, smallGPU)
			worker := f.workers[smallGPU]
			worker.Capabilities = append(worker.Capabilities, "checkpoint-local-first-v1")
			f.workers[smallGPU] = worker
			spec := scenarioAccelerator()
			spec.Advanced = &Advanced{Resumable: true, CheckpointPolicy: policy}
			job := f.start(smallGPU, f.submit(spec).ID)
			publish := func(generation int64, step int) {
				t.Helper()
				payload := fmt.Sprintf(`{"myce_checkpoint":{"generation":%d},"value":%d}`, generation, step)
				name := "checkpoint.json"
				if policy == "local_first" {
					name = fmt.Sprintf("generation-%d.json", generation)
				}
				save := FileCheckpoint{Generation: generation, Files: FileManifest{name: f.upload(payload)}}
				if policy == "local_first" {
					marker, err := json.Marshal(struct {
						Protocol   string         `json:"protocol"`
						Checkpoint FileCheckpoint `json:"myce_checkpoint"`
					}{"checkpoint-local-first-v1", save})
					if err != nil {
						t.Fatal(err)
					}
					save.Files[generationMarker] = f.upload(string(marker))
				}
				f.call("/api/files/checkpoint", checkpointPublication{Result: scenarioResult(job), Checkpoint: save}, nil)
			}
			publish(1, 7)
			f.restart()
			for _, directive := range f.noOffer(smallGPU, job).Attempts {
				if directive.ID == job.ID && (directive.Stop || directive.Kill || directive.SaveAndExit) {
					t.Fatal("queue replacement stopped a valid legacy writer")
				}
			}
			if current := f.expect(job.ID, "running", smallGPU); current.Attempt != job.Attempt || current.Session != job.Session {
				t.Fatal("queue replacement changed the running attempt's authority")
			}
			publish(2, 8)
			f.succeed(job, smallGPU)
		})
	}
}
