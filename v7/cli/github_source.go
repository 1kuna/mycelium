package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"mycelium/v7/author"
	"mycelium/v7/contract"
)

// Check the tar that will actually be uploaded. Compare blob IDs using
// Git's object format, without reading Git blobs or invoking any filters.
func (g *githubReport) matchesSnapshot(ctx context.Context, sub contract.Submission, recipe string) bool {
	sent, s := author.ReceiptSource(sub.Receipt), sub.Spec
	if sent == nil || sent.Base != g.commit || sent.Uncommitted() ||
		len(s.SharedInputs) != 0 || s.Extension != "" || s.After != nil {
		return false
	}
	list, err := statusGit(ctx, "ls-tree", "-rz", "--full-tree", g.commit).Output()
	if err != nil {
		return false
	}
	type blob struct{ mode, id string }
	tree := map[string]blob{}
	for row := range strings.SplitSeq(string(list), "\x00") {
		if row == "" {
			continue
		}
		fields, name, ok := strings.Cut(row, "\t")
		f := strings.Fields(fields)
		if !ok || len(f) != 3 || f[1] != "blob" {
			return false
		}
		tree[name] = blob{f[0], f[2]}
	}
	h := sha1.New()
	if len(g.commit) == sha256.Size*2 {
		h = sha256.New()
	}
	buf := make([]byte, 64<<10)
	match := func(name, mode string, size int64, r io.Reader) bool {
		b, ok := tree[name]
		if !ok || mode == "" && !strings.HasPrefix(b.mode, "100") || mode != "" && b.mode != mode {
			return false
		}
		h.Reset()
		fmt.Fprintf(h, "blob %d\x00", size)
		for left := size; left > 0; {
			chunk := buf[:min(left, int64(len(buf)))]
			if ctx.Err() != nil {
				return false
			}
			if _, err := io.ReadFull(r, chunk); err != nil {
				return false
			}
			h.Write(chunk)
			left -= int64(len(chunk))
		}
		return hex.EncodeToString(h.Sum(nil)) == b.id
	}
	seen := map[string]bool{}
	// The adapter is authoring metadata and may be absent from the tar.
	// prepare already compared the parsed bytes with the committed file.
	if recipe != "" {
		seen[recipe] = true
	}
	for name, ref := range s.Files {
		if contract.SourcePart(name) {
			continue
		}
		f, err := os.Open(sub.LocalInputs[name])
		if err != nil {
			return false
		}
		ok := match(name, gitFileMode(ref.Executable), ref.SizeBytes, f)
		f.Close()
		if !ok {
			return false
		}
		seen[name] = true
	}
	for name, data := range s.Environment.Files {
		if !match(path.Join(path.Dir(s.Environment.LockFile), name), "", int64(len(data)), bytes.NewReader(data)) {
			return false
		}
	}
	source, closeSource, err := author.FrozenSource(sub)
	if err != nil {
		return false
	}
	defer closeSource()
	tarReader := tar.NewReader(source)
	for ctx.Err() == nil {
		file, err := tarReader.Next()
		if err == io.EOF {
			return len(seen) == len(tree)
		}
		if err != nil {
			return false
		}
		switch file.Typeflag {
		case tar.TypeXGlobalHeader:
			continue // source part manifest
		case tar.TypeReg:
			if file.Mode&0600 != 0600 || !match(file.Name, gitFileMode(file.Mode&0100 != 0), file.Size, tarReader) {
				return false
			}
		case tar.TypeSymlink:
			if !match(file.Name, "120000", int64(len(file.Linkname)), strings.NewReader(file.Linkname)) {
				return false
			}
		default:
			return false
		}
		seen[file.Name] = true
	}
	return false
}

func gitFileMode(executable bool) string {
	if executable {
		return "100755"
	}
	return "100644"
}
