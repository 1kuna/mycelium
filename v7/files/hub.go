package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

type publicModelsKey struct{}

// PublicModelsOnly restricts a speculative transfer to revisions the hub
// explicitly offers to everyone, even when the worker has a hub token.
func PublicModelsOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, publicModelsKey{}, true)
}

const defaultHub = "https://huggingface.co"

// hub is the model hub this worker fetches snapshots from.
type hub struct {
	idle      time.Duration
	endpoint  string
	tokenFile string
	hc        *http.Client
	moved     *meter
}

type hubBody struct {
	io.ReadCloser
	ctx        context.Context
	tick, done func()
	progress   int
}

// Renew only after 60 KiB per minute (1 KiB/s). A burst buys at most
// one more window, and even a short final block must finish within it.
func (b *hubBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	if err != nil && context.Cause(b.ctx) == errStalled {
		err = errStalled
	}
	b.progress += n
	const quantum = 60 << 10
	if b.progress >= quantum {
		b.progress %= quantum
		b.tick()
	}
	return n, err
}

func (b *hubBody) Close() error {
	defer b.done()
	return b.ReadCloser.Close()
}

// model stages one exact model snapshot revision as a cached tree. The tree
// is keyed by repository, revision and file selection, so a cached snapshot
// needs no hub at all.
func (s *Stager) model(ctx context.Context, m contract.ModelSnapshot, dir string, guest bool) (string, uint64, error) {
	if err := validateModel(m); err != nil {
		return "", 0, err
	}
	key := contract.ModelKey(m)
	if s.public != nil {
		// A model the hub gives anyone is not this attempt's data. One
		// already in the machine's cache adds nothing to it either.
		_, err := os.Stat(filepath.Join(s.public.root, key))
		public := err == nil
		if !public {
			if public, err = s.hub.public(ctx, m); err != nil {
				return "", 0, err
			}
		}
		if public {
			return s.public.model(ctx, m, dir, guest)
		}
	}
	return s.tree(ctx, key, dir, 0, func(ctx context.Context, tmp string, reserve func(uint64) error) (uint64, error) {
		partial := ""
		if !s.private {
			partial = filepath.Join(s.root, "tmp", "partial", filepath.Base(key))
		}
		var share *modelSharing
		if t, ok := s.t.(*transfer); ok && !s.private {
			receipt := modelReceipt(s.root, filepath.Base(key))
			if err := removeModelPart(receipt); err != nil {
				return 0, err
			}
			share = &modelSharing{transfer: t, receipt: receipt, id: filepath.Base(key)}
		}
		return s.hub.snapshot(ctx, m, tmp, partial, share, func(files []sibling) error {
			return s.apart(guest, tmp, func(a *apart) error {
				for _, f := range files {
					if err := a.add(f.Name); err != nil {
						return err
					}
				}
				return nil
			})
		}, reserve)
	})
}

func validateModel(m contract.ModelSnapshot) error {
	var problems []string
	if !validRepo(m.Repo) || len(m.Revision) != 40 || strings.Trim(m.Revision, "0123456789abcdef") != "" {
		problems = append(problems, "name a repository and a full commit")
	}
	for _, file := range m.Files {
		if !cleanName(file) {
			problems = append(problems, fmt.Sprintf("requested file %q must be a clean relative path", file))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return nameInput(strings.Join(problems, ". "), fail("input_staging", "invalid", "model_snapshot_revision", nil))
}

func validRepo(repo string) bool {
	return cleanName(repo) && strings.Count(repo, "/") <= 1 && !strings.ContainsAny(repo, " ?#%")
}

// public reports whether the hub says anyone can read the model. A hub that
// doesn't say keeps the model in the attempt.
func (h hub) public(ctx context.Context, m contract.ModelSnapshot) (bool, error) {
	res, err := h.get(ctx, h.url("api", "models", m.Repo, "revision", m.Revision))
	if err != nil {
		return false, err
	}
	defer res.Body.Close()
	var info struct {
		SHA     string `json:"sha"`
		Private *bool  `json:"private"`
		Gated   any    `json:"gated"` // false, or how access is granted
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 64*mib)).Decode(&info); err != nil {
		return false, fail("input_staging", "invalid_response", "", err)
	}
	return info.SHA == m.Revision && info.Private != nil && !*info.Private && info.Gated == false, nil
}

// sibling is one file of a hub revision listing.
type sibling struct {
	part   string
	offset int64
	Name   string `json:"rfilename"`
	Size   int64  `json:"size"`
	BlobID string `json:"blobId"`
	LFS    *struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	} `json:"lfs"`
}

// snapshot fetches the revision's selected files into dest. Large (LFS)
// files are verified by the SHA-256 the hub lists; small files by their Git
// blob SHA-1. keeps says whether the disk tells their names apart, and need
// asks the sweep for the snapshot's room once its size is known.
func (h hub) snapshot(ctx context.Context, m contract.ModelSnapshot, dest, partial string, share *modelSharing, keeps func([]sibling) error, need func(uint64) error) (uint64, error) {
	anonymous := h
	anonymous.tokenFile = ""
	list := h
	if share != nil {
		list = anonymous
	}
	info, err := list.list(ctx, m)
	public := err == nil && info.public()
	if share != nil && !public && h.tokenFile != "" {
		info, err = h.list(ctx, m)
	}
	if err != nil {
		return 0, err
	}
	if ctx.Value(publicModelsKey{}) != nil && !info.public() {
		return 0, fail("input_staging", "permission_denied", "model_requires_launch", nil)
	}
	want := map[string]bool{}
	for _, f := range m.Files {
		want[f] = true
	}
	var picked []sibling
	budget, err := localfs.NewWriteBudget(dest)
	if err != nil {
		return 0, err
	}
	var total, saved uint64
	if partial != "" {
		if err := budget.Add("partial/data", 0); err != nil {
			return 0, err
		}
	}
	for _, f := range info.Siblings {
		if len(m.Files) > 0 && !want[f.Name] {
			continue
		}
		if !cleanName(f.Name) {
			return 0, mismatch(errors.New("a hub file name leaves the snapshot"))
		}
		want[f.Name] = false
		size, digest := f.identity()
		if size < 0 || f.LFS != nil && !validSHA(digest) || f.LFS == nil && (len(digest) != 40 || strings.Trim(digest, "0123456789abcdef") != "") {
			return 0, mismatch(errors.New("the hub lists an invalid file"))
		}
		if partial != "" {
			f.part = filepath.Join(partial, sha256Hex([]byte(f.Name+"\x00"+digest)))
			if st, err := os.Lstat(f.part); err == nil {
				if !st.Mode().IsRegular() || st.Size() > size {
					return 0, mismatch(ErrIntegrity)
				}
				f.offset = st.Size()
				saved += uint64(f.offset)
			} else if !os.IsNotExist(err) {
				return 0, err
			}
		}
		picked = append(picked, f)
		if err := budget.Add(f.Name, uint64(size-f.offset)); err != nil {
			return 0, err
		}
		total += uint64(size)
	}
	var missing []string
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if want[name] {
			missing = append(missing, fmt.Sprintf("%q", name))
		}
	}
	if len(missing) > 0 {
		return 0, nameInput("revision lacks requested files "+strings.Join(missing, ", "), fail("input_staging", "not_found", "", nil))
	}
	if len(picked) == 0 {
		return 0, nameInput("revision contains no files", mismatch(nil))
	}
	if err := keeps(picked); err != nil {
		return 0, err
	}
	if err := need(budget.Bytes); err != nil {
		return 0, err
	}
	if p, _ := ctx.Value(progressKey{}).(*ModelProgress); p != nil {
		p.current.Store(&download{start: time.Now(), saved: saved, total: total})
		defer p.current.Store(nil)
	}
	var peer source
	var refs map[string]contract.FileRef
	if public && share != nil {
		peer = share.find(ctx)
		refs = make(map[string]contract.FileRef, len(picked))
	}
	for _, f := range picked {
		ref, err := h.fetch(ctx, m, f, filepath.Join(dest, filepath.FromSlash(f.Name)), share, &peer)
		if err != nil {
			return 0, err
		}
		if refs != nil {
			refs[f.Name] = ref
		}
	}
	if refs != nil {
		share.publish(m, refs)
	}
	return total, nil
}

type modelListing struct {
	Private  *bool     `json:"private"`
	Gated    any       `json:"gated"`
	SHA      string    `json:"sha"`
	Siblings []sibling `json:"siblings"`
}

func (info modelListing) public() bool {
	return info.Private != nil && !*info.Private && info.Gated == false
}

func (h hub) list(ctx context.Context, m contract.ModelSnapshot) (modelListing, error) {
	var retry pace
	for tries := 0; ; tries++ {
		info, err := h.listOnce(ctx, m)
		if err == nil || tries == 2 || !modelRetryable(err) || ctx.Err() != nil {
			return info, err
		}
		if err := retry.wait(ctx, err); err != nil {
			return modelListing{}, err
		}
	}
}

func (h hub) listOnce(ctx context.Context, m contract.ModelSnapshot) (modelListing, error) {
	var info modelListing
	res, err := h.get(ctx, h.url("api", "models", m.Repo, "revision", m.Revision)+"?blobs=true")
	if err != nil {
		return info, err
	}
	defer res.Body.Close()
	if err := json.NewDecoder(io.LimitReader(res.Body, 64*mib)).Decode(&info); err != nil {
		return info, fail("input_staging", "invalid_response", "", err)
	}
	if info.SHA != m.Revision {
		return info, fail("input_staging", "not_found", "model_snapshot_revision", errors.New("the hub has no such revision"))
	}
	return info, nil
}

func mismatch(err error) error {
	return fail("input_staging", "integrity", "model_snapshot_mismatch", err)
}

// url escapes each path segment once.
func (h hub) url(parts ...string) string {
	var segs []string
	for _, p := range parts {
		for _, seg := range strings.Split(p, "/") {
			segs = append(segs, url.PathEscape(seg))
		}
	}
	return h.endpoint + "/" + strings.Join(segs, "/")
}

// get sends the worker-local token only to the configured endpoint; Go's
// client drops Authorization on a redirect to another host (the hub's signed
// download URLs). A refusal no other machine can repair is the job's; network
// and server faults are this machine's.
func (h hub) get(ctx context.Context, raw string) (*http.Response, error) {
	return h.getRange(ctx, raw, 0, 0)
}

func (h hub) getRange(ctx context.Context, raw string, offset, size int64) (*http.Response, error) {
	return h.getSpan(ctx, raw, offset, size, size, offset > 0)
}

// getSpan asks the hub for [start, end) when ranged is set. A comparison
// uses a bounded range, while a download asks for the whole suffix.
func (h hub) getSpan(ctx context.Context, raw string, start, end, size int64, ranged bool) (*http.Response, error) {
	u, err := url.Parse(h.endpoint)
	if err != nil || u.User != nil || !(u.Scheme == "https" || u.Scheme == "http" && loopback(u.Hostname())) {
		return nil, fail("input_staging", "storage_unavailable", "", errors.New("the model hub endpoint is HTTPS"))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	if ranged {
		req.Header.Set("Accept-Encoding", "identity")
		if end == size {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end-1))
		}
	}
	if h.tokenFile != "" {
		if token, err := os.ReadFile(h.tokenFile); err == nil && len(strings.TrimSpace(string(token))) > 0 {
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		}
	}
	ctx, tick, done := watchProgress(ctx, h.idle)
	res, err := h.hc.Do(req.WithContext(ctx))
	if err != nil {
		if context.Cause(ctx) == errStalled {
			err = errStalled
		}
		done()
		return nil, fail("input_staging", "connection_refused", "", err)
	}
	if res.StatusCode == http.StatusOK || ranged && res.StatusCode == http.StatusPartialContent && res.Header.Get("Content-Range") == fmt.Sprintf("bytes %d-%d/%d", start, end-1, size) {
		tick()
		res.Body = &hubBody{ReadCloser: res.Body, ctx: ctx, tick: tick, done: done}
		return res, nil
	}
	done()
	res.Body.Close()
	file := strings.Contains(raw, "/resolve/")
	switch {
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		return nil, fail("input_staging", "permission_denied", "model_snapshot_access", nil)
	case res.StatusCode == http.StatusNotFound && file:
		return nil, mismatch(errors.New("the hub has no such file"))
	case res.StatusCode == http.StatusNotFound:
		return nil, fail("input_staging", "not_found", "model_snapshot_revision", nil)
	}
	return nil, fail("input_staging", "io_error", "", &contract.APIError{Status: res.StatusCode, Message: fmt.Sprintf("model hub HTTP %d", res.StatusCode)})
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}
