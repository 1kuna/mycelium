package scenario

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// blobStatus reads a blob's metadata without refreshing its age.
func (f *scenarioFleet) blobStatus(ref FileRef) int {
	f.t.Helper()
	response, err := f.client.request(f.ctx, http.MethodGet, "/api/files/blobs/"+ref.SHA256+"/metadata", nil, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	response.Body.Close()
	return response.StatusCode
}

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

	// Property: a worker copies each input from verified store bytes (MY-36).
	t.Run("a worker receives each input as the exact uploaded bytes", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		const data = "input bytes the job reads"
		s := scenarioJob()
		s.Files = FileManifest{"data/input.txt": f.put(data, "job-input")}
		j := f.offer(cpuNode, f.submit(s).ID)
		ref, ok := j.Spec.Files["data/input.txt"]
		if !ok {
			t.Fatal("the offered attempt did not list its input")
		}
		path := filepath.Join(t.TempDir(), "input.txt")
		if err := f.client.DownloadFile(f.ctx, ref, path); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != data {
			t.Fatalf("input = %q (%v), want %q", got, err, data)
		}
		f.succeed(f.launch(cpuNode, j), cpuNode)
	})

	// Property: the store holds only bytes that match their digest.
	t.Run("an upload whose bytes don't match its digest never becomes a file", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		claimed, sent := []byte("the declared bytes"), []byte("different payload!")
		ref := fileRef(claimed)
		response, err := f.client.request(f.ctx, http.MethodPost, uploadPath, nil, map[string]string{
			"Tus-Resumable": "1.0.0", "Upload-Length": strconv.Itoa(len(claimed)),
			"Upload-Metadata": "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256)),
		})
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		location, err := url.Parse(response.Header.Get("Location"))
		if response.StatusCode != http.StatusCreated || err != nil {
			t.Fatalf("create upload: HTTP %d (%v)", response.StatusCode, err)
		}
		response, err = f.client.request(f.ctx, http.MethodPatch, location.RequestURI(), bytes.NewReader(sent), map[string]string{
			"Tus-Resumable": "1.0.0", "Upload-Offset": "0", "Content-Type": "application/offset+octet-stream",
		})
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode < 400 {
			t.Fatalf("mismatched bytes were accepted: HTTP %d", response.StatusCode)
		}
		if f.blobStatus(ref) != http.StatusNotFound {
			t.Fatal("mismatched bytes became a stored file")
		}
	})

	// Property: a transfer that stopped part way resumes from the bytes the
	// reader already holds, and the server proves they are the same file.
	t.Run("an interrupted download resumes from the bytes already held", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		data := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
		ref := f.upload(string(data))
		const held = 10
		response, err := f.client.request(f.ctx, http.MethodGet, "/api/files/blobs/"+ref.SHA256, nil, map[string]string{
			"Range": "bytes=" + strconv.Itoa(held) + "-", "If-Range": `"` + ref.SHA256 + `"`,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		tail, err := io.ReadAll(response.Body)
		want := fmt.Sprintf("bytes %d-%d/%d", held, len(data)-1, len(data))
		if err != nil || response.StatusCode != http.StatusPartialContent || response.Header.Get("Content-Range") != want ||
			response.Header.Get("ETag") != `"`+ref.SHA256+`"` || !bytes.Equal(tail, data[held:]) {
			t.Fatalf("resume = HTTP %d %q %q (%v)", response.StatusCode, response.Header.Get("Content-Range"), tail, err)
		}
	})

	// Property: retention owns store space (MY-47): bytes nothing references
	// are reclaimed once the retention window has passed since their upload.
	t.Run("an upload nothing references is reclaimed after the retention window", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		ref := f.put("abandoned input", "job-input")
		f.advance(72*time.Hour - time.Minute)
		if f.blobStatus(ref) != http.StatusOK {
			t.Fatal("an unreferenced upload went before its retention window ended")
		}
		f.advance(2 * time.Minute)
		if status := f.blobStatus(ref); status != http.StatusNotFound && status != http.StatusGone {
			t.Fatalf("an unreferenced upload outlived its retention window: HTTP %d", status)
		}
	})

	// Property: a live job keeps its inputs, however long it waits.
	t.Run("a waiting job keeps its inputs past the retention window", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		const data = "input of a long wait"
		s := scenarioJob()
		s.Files = FileManifest{"input.txt": f.put(data, "job-input")}
		id := f.submit(s).ID
		f.advance(96 * time.Hour)
		f.join(cpuNode)
		j := f.offer(cpuNode, id)
		path := filepath.Join(t.TempDir(), "input.txt")
		if err := f.client.DownloadFile(f.ctx, j.Spec.Files["input.txt"], path); err != nil {
			t.Fatal("a waiting job lost its input:", err)
		}
		f.succeed(f.launch(cpuNode, j), cpuNode)
	})

	t.Run("removed NAS output delivery is refused by name", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		spec := scenarioJob()
		spec.Advanced = &Advanced{OutputDelivery: "async_nas"}
		spec.Outputs = map[string]string{"result.txt": "results"}
		_, err := f.requestSubmit(spec)
		f.expectRefusal(err, http.StatusBadRequest)
		var refusal *HTTPError
		if !errors.As(err, &refusal) || refusal.Code != "output_delivery_removed" {
			t.Fatalf("refusal = %v, want output_delivery_removed", err)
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
		// Property: a consumer is told the result expired, not that it never was.
		err := f.client.DownloadResult(f.ctx, j.ID, "result.txt", filepath.Join(t.TempDir(), "expired"))
		var expired *HTTPError
		if !errors.As(err, &expired) || expired.Status != http.StatusGone || expired.Code != "result_expired" {
			t.Fatalf("download after expiry = %v, want HTTP 410 result_expired", err)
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
