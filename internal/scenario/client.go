package scenario

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

const Token = "scenario"
const uploadPath = "/api/files/uploads/"

// checkinPeriod is the cadence every fixture worker advertises.
const checkinPeriod = time.Second

type Client struct {
	URL   string
	Token string
	HTTP  *http.Client
}

type HTTPError struct {
	Status  int
	Code    string `json:"code"`
	Message string `json:"error"`
}

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d %s: %s", e.Status, e.Code, e.Message) }

func (c Client) request(ctx context.Context, method, path string, body io.Reader, headers map[string]string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.URL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	return client.Do(req)
}

func responseError(resp *http.Response) error {
	e := &HTTPError{Status: resp.StatusCode}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(e)
	return e
}

func (c Client) Call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	headers := map[string]string{"Content-Type": "application/json", "X-Myce-Start-Gate": "host-launch-v3"}
	if path == "/api/workers/checkin" {
		headers["X-Myce-Checkin-Period"] = checkinPeriod.String()
		// A memory sample is current unless the fixture ages it.
		age := "0s"
		if c, ok := in.(Checkin); ok && c.Machine.MemoryShadow != nil {
			age = c.Machine.MemoryShadow.Age.String()
		}
		headers["X-Myce-Memory-Stop"], headers["X-Myce-Memory-Stop-Sample-Age"] = "memory-stop-v1", age
	}
	resp, err := c.request(ctx, method, path, body, headers)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return responseError(resp)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func (c Client) Submit(ctx context.Context, spec Spec) (*Job, error) {
	var job Job
	err := c.Call(ctx, http.MethodPost, "/api/jobs", spec, &job)
	return &job, err
}

func (c Client) GetJobForStatus(ctx context.Context, id string) (*Job, error) {
	var job Job
	err := c.Call(ctx, http.MethodGet, "/api/jobs/"+id+"?view=status", nil, &job)
	return &job, err
}

func (c Client) WaitBatch(ctx context.Context, ids []string, after map[string]uint64, seconds int) (WaitReply, error) {
	var reply WaitReply
	err := c.Call(ctx, http.MethodPost, "/api/wait", WaitRequest{IDs: ids, After: after, Seconds: seconds}, &reply)
	return reply, err
}

func fileRef(data []byte) FileRef {
	digest := sha256.Sum256(data)
	return FileRef{SHA256: hex.EncodeToString(digest[:]), SizeBytes: int64(len(data))}
}

func (c Client) PutInput(ctx context.Context, data []byte) (FileRef, error) {
	return c.upload(ctx, data, "job-input")
}

func (c Client) upload(ctx context.Context, data []byte, purpose string) (FileRef, error) {
	ref := fileRef(data)
	existing, err := c.request(ctx, http.MethodHead, "/api/files/blobs/"+ref.SHA256, nil, nil)
	if err != nil {
		return ref, err
	}
	existing.Body.Close()
	if existing.StatusCode == http.StatusOK {
		return ref, nil
	}
	if existing.StatusCode != http.StatusNotFound && existing.StatusCode != http.StatusGone {
		return ref, fmt.Errorf("blob HEAD returned HTTP %d", existing.StatusCode)
	}

	metadata := "sha256 " + base64.StdEncoding.EncodeToString([]byte(ref.SHA256))
	if purpose != "" {
		metadata += ",purpose " + base64.StdEncoding.EncodeToString([]byte(purpose))
	}
	created, err := c.request(ctx, http.MethodPost, uploadPath, nil, map[string]string{
		"Tus-Resumable": "1.0.0", "Upload-Length": strconv.FormatInt(ref.SizeBytes, 10), "Upload-Metadata": metadata,
	})
	if err != nil {
		return ref, err
	}
	defer created.Body.Close()
	if created.StatusCode != http.StatusCreated {
		return ref, responseError(created)
	}
	if ref.SizeBytes == 0 {
		return ref, nil
	}
	location, err := url.Parse(created.Header.Get("Location"))
	if err != nil || location.Path == "" {
		return ref, errors.New("upload creation returned no location")
	}
	res, err := c.request(ctx, http.MethodPatch, location.RequestURI(), bytes.NewReader(data), map[string]string{
		"Tus-Resumable": "1.0.0", "Upload-Offset": "0", "Content-Type": "application/offset+octet-stream",
	})
	if err != nil {
		return ref, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return ref, responseError(res)
	}
	return ref, nil
}

func (c Client) DownloadFile(ctx context.Context, ref FileRef, dest string) error {
	return c.downloadFile(ctx, "/api/files/blobs/"+ref.SHA256, ref, dest, nil)
}

func (c Client) downloadCheckpoint(ctx context.Context, j *Job, ref FileRef, dest string) error {
	owner, err := json.Marshal(fileAttempt{Execution{ID: j.ID, Attempt: j.Attempt}, j.Machine, j.Session})
	if err != nil {
		return err
	}
	return c.downloadFile(ctx, "/api/files/checkpoint/resume/"+ref.SHA256, ref, dest, map[string]string{
		"X-Myce-File-Attempt": string(owner),
	})
}

type fileAttempt struct {
	Execution
	Machine string `json:"machine"`
	Session string `json:"session"`
}

func (c Client) downloadFile(ctx context.Context, path string, ref FileRef, dest string, headers map[string]string) error {
	resp, err := c.request(ctx, http.MethodGet, path, nil, headers)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return responseError(resp)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, ref.SizeBytes+1))
	if err != nil {
		return err
	}
	if fileRef(data) != ref {
		return errors.New("download does not match its published digest and length")
	}
	return os.WriteFile(dest, data, 0600)
}

func (c Client) DownloadResult(ctx context.Context, id, name, dest string) error {
	job, err := c.GetJobForStatus(ctx, id)
	if err != nil {
		return err
	}
	ref, ok := job.OutputRefs[name]
	if job.State != "succeeded" || !ok {
		return errors.New("no accepted artifact")
	}
	return c.DownloadFile(ctx, ref, dest)
}
