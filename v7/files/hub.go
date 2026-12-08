package files

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"mycelium/v7/contract"
)

const defaultHub = "https://huggingface.co"

// hub is the model hub this worker fetches snapshots from.
type hub struct {
	endpoint  string
	tokenFile string
	hc        *http.Client
}

// model stages one exact model snapshot revision as a cached tree. The tree
// is keyed by repository, revision and file selection, so a cached snapshot
// needs no hub at all.
func (s *Stager) model(ctx context.Context, m contract.ModelSnapshot, dir string) (string, uint64, error) {
	if !validRepo(m.Repo) || len(m.Revision) != 40 || strings.Trim(m.Revision, "0123456789abcdef") != "" {
		return "", 0, fail("input_staging", "not_found", "model_snapshot_revision", errors.New("a snapshot names a repository and a full commit"))
	}
	selected := append([]string(nil), m.Files...)
	sort.Strings(selected)
	key := "trees/" + identity(append([]string{"model", m.Repo, m.Revision}, selected...)...)
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	return s.tree(ctx, key, 0, func(tmp string) (uint64, error) {
		return s.hub.snapshot(ctx, m, tmp, func(n uint64) error { return s.need(ctx, s.root, n) })
	})
}

func validRepo(repo string) bool {
	return cleanName(repo) && strings.Count(repo, "/") <= 1 && !strings.ContainsAny(repo, " ?#%")
}

// sibling is one file of a hub revision listing.
type sibling struct {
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
// blob SHA-1. need asks the sweep for the snapshot's room once its size is
// known.
func (h hub) snapshot(ctx context.Context, m contract.ModelSnapshot, dest string, need func(uint64) error) (uint64, error) {
	res, err := h.get(ctx, h.url("api", "models", m.Repo, "revision", m.Revision)+"?blobs=true")
	if err != nil {
		return 0, err
	}
	var info struct {
		SHA      string    `json:"sha"`
		Siblings []sibling `json:"siblings"`
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 64*mib)).Decode(&info)
	res.Body.Close()
	if err != nil {
		return 0, fail("input_staging", "invalid_response", "", err)
	}
	if info.SHA != m.Revision {
		return 0, fail("input_staging", "not_found", "model_snapshot_revision", errors.New("the hub has no such revision"))
	}
	want := map[string]bool{}
	for _, f := range m.Files {
		want[f] = true
	}
	var picked []sibling
	var total uint64
	for _, f := range info.Siblings {
		if len(m.Files) > 0 && !want[f.Name] {
			continue
		}
		if !cleanName(f.Name) {
			return 0, mismatch(errors.New("a hub file name leaves the snapshot"))
		}
		want[f.Name] = false
		picked = append(picked, f)
		if f.LFS != nil {
			total += uint64(max(f.LFS.Size, 0))
		} else {
			total += uint64(max(f.Size, 0))
		}
	}
	missing := false
	for _, w := range want {
		missing = missing || w
	}
	if missing || len(picked) == 0 {
		return 0, mismatch(errors.New("the revision lacks a requested file"))
	}
	if err := need(total); err != nil {
		return 0, err
	}
	for _, f := range picked {
		if err := h.fetch(ctx, m, f, filepath.Join(dest, filepath.FromSlash(f.Name))); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func (h hub) fetch(ctx context.Context, m contract.ModelSnapshot, f sibling, dest string) error {
	res, err := h.get(ctx, h.url(m.Repo, "resolve", m.Revision, f.Name))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if f.LFS != nil {
		ref := contract.FileRef{SHA256: f.LFS.SHA256, SizeBytes: f.LFS.Size}
		if !validRef(ref) {
			return mismatch(errors.New("the hub lists an invalid digest"))
		}
		if err := copyVerified(res.Body, dest, ref); errors.Is(err, ErrIntegrity) {
			return mismatch(err)
		} else if err != nil {
			return fail("input_staging", "io_error", "", err)
		}
		return nil
	}
	if len(f.BlobID) != 40 {
		return mismatch(errors.New("the hub lists an invalid blob id"))
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, f.Size+1))
	if err != nil {
		return fail("input_staging", "connection_refused", "", err)
	}
	blob := sha1.New()
	fmt.Fprintf(blob, "blob %d\x00", len(data))
	blob.Write(data)
	if int64(len(data)) != f.Size || hex.EncodeToString(blob.Sum(nil)) != f.BlobID {
		return mismatch(ErrIntegrity)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dest, data, 0o644)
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
	u, err := url.Parse(h.endpoint)
	if err != nil || u.User != nil || !(u.Scheme == "https" || u.Scheme == "http" && loopback(u.Hostname())) {
		return nil, fail("input_staging", "invalid", "", errors.New("the model hub endpoint is HTTPS"))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, err
	}
	if h.tokenFile != "" {
		if token, err := os.ReadFile(h.tokenFile); err == nil && len(strings.TrimSpace(string(token))) > 0 {
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		}
	}
	res, err := h.hc.Do(req)
	if err != nil {
		return nil, fail("input_staging", "connection_refused", "", err)
	}
	if res.StatusCode == http.StatusOK {
		return res, nil
	}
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
	return nil, fail("input_staging", "io_error", "", fmt.Errorf("model hub HTTP %d", res.StatusCode))
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}
