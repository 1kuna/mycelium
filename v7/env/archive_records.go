package env

import (
	"archive/zip"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Compare installed hashes to the RECORD in each verified wheel. This
// catches payload and metadata corruption even if a damaged installer
// cache supplied both the installed file and its installed RECORD.
func checkArchiveRecords(ctx context.Context, prefix string, wheels map[string]*servedWheel) error {
	sites, err := filepath.Glob(filepath.Join(prefix, "lib", "python*", "site-packages"))
	if err != nil || len(sites) != 1 {
		return errors.New("public install has no single Python site-packages directory")
	}
	seen := make(map[string]bool)
	for _, wheel := range wheels {
		if wheel.file == nil || seen[wheel.wheel.digest] {
			continue
		}
		seen[wheel.wheel.digest] = true
		if err := compareArchiveRecord(ctx, sites[0], wheel.file); err != nil {
			return fmt.Errorf("%s: %w", wheel.wheel.filename, err)
		}
	}
	return nil
}

func compareArchiveRecord(ctx context.Context, site string, wheel *os.File) error {
	info, err := wheel.Stat()
	if err != nil {
		return err
	}
	files, err := zip.NewReader(wheel, info.Size())
	if err != nil {
		return err
	}
	var original *zip.File
	for _, file := range files.File {
		dist, ok := strings.CutSuffix(file.Name, "/RECORD")
		if ok && strings.HasSuffix(dist, ".dist-info") && !strings.Contains(dist, "/") {
			if original != nil {
				return errors.New("wheel archive has multiple RECORD files")
			}
			original = file
		}
	}
	if original == nil {
		return errors.New("wheel archive has no RECORD")
	}
	installed, err := os.Open(filepath.Join(site, filepath.FromSlash(original.Name)))
	if err != nil {
		return err
	}
	defer installed.Close()
	rows := csv.NewReader(installed)
	rows.FieldsPerRecord = 3
	hashes := make(map[string]string)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := rows.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		hashes[row[0]] = row[1]
	}
	f, err := original.Open()
	if err != nil {
		return err
	}
	defer f.Close()
	rows = csv.NewReader(f)
	rows.FieldsPerRecord = 3
	dataDir := strings.TrimSuffix(original.Name, ".dist-info/RECORD") + ".data/"
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := rows.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := row[0]
		if name == original.Name {
			continue
		}
		if data, ok := strings.CutPrefix(name, dataDir); ok {
			scheme, path, _ := strings.Cut(data, "/")
			switch scheme {
			case "purelib", "platlib":
				name = path
			case "data":
				name = "../../../" + path
			case "scripts":
				// uv may substitute the interpreter shebang. Check the
				// installed transform using its installed RECORD hash.
				if hashes["../../../bin/"+path] == "" {
					return fmt.Errorf("installed script missing from RECORD: %q", name)
				}
				continue
			default:
				return fmt.Errorf("unsupported wheel data location %q", scheme)
			}
		}
		if row[1] == "" || hashes[name] != row[1] {
			return fmt.Errorf("installed RECORD differs from verified wheel at %q", name)
		}
	}
}
