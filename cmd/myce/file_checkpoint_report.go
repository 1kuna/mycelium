package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"mycelium/internal/myce"
)

const checkpointAreasDirectory = "projects"

var checkpointAreaName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

type checkpointArea struct {
	Project    string  `json:"project"`
	Retention  string  `json:"retention"`
	StorageUID *uint32 `json:"storage_uid,omitempty"`
}

type checkpointAreaUsage struct {
	checkpointArea
	Path               string `json:"path"`
	Bytes              uint64 `json:"bytes"`
	PastRetentionBytes uint64 `json:"past_retention_bytes"`
	retention          time.Duration
}

type checkpointJobUsage struct {
	myce.CheckpointOwner
	Bytes uint64 `json:"bytes"`
}

type checkpointStray struct {
	Path       string `json:"path"`
	PathBytes  []byte `json:"path_bytes_base64,omitempty"`
	Bytes      uint64 `json:"bytes"`
	StorageUID uint32 `json:"storage_uid"`
	UIDProject string `json:"storage_uid_project,omitempty"`
}

type checkpointReport struct {
	QueueAsOf    time.Time                       `json:"queue_as_of"`
	ReportedAt   time.Time                       `json:"reported_at"`
	GraceSeconds float64                         `json:"job_grace_seconds"`
	TotalBytes   uint64                          `json:"total_bytes"`
	JobBytes     uint64                          `json:"job_bytes"`
	ProjectBytes uint64                          `json:"project_bytes"`
	ControlBytes uint64                          `json:"control_bytes"`
	UnownedBytes uint64                          `json:"unowned_bytes"`
	Jobs         map[string]checkpointJobUsage   `json:"jobs"`
	Areas        map[string]*checkpointAreaUsage `json:"areas"`
	Unowned      []checkpointStray               `json:"unowned"`
}

func checkpointOwnersCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("file checkpoint-owners", flag.ContinueOnError)
	authority := installedClientFlags(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("checkpoint-owners takes no positional arguments")
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}
	var owners myce.CheckpointOwners
	if err := client.Call(ctx, "GET", "/api/files/checkpoint-owners", nil, &owners); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(owners)
}

func checkpointReportCommand(args []string, out io.Writer) error {
	f := flag.NewFlagSet("file checkpoint-report", flag.ContinueOnError)
	ownersFile := f.String("owners", "", "queue ownership JSON from myce file checkpoint-owners")
	areasFile := f.String("areas", "", "storage operator's JSON array of declared project areas")
	inventoryFile := f.String("inventory", "", "local file containing the NAS-local inventory")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *ownersFile == "" || *areasFile == "" || *inventoryFile == "" {
		return errors.New("usage: myce file checkpoint-report --owners OWNERS.json --areas AREAS.json --inventory INVENTORY")
	}
	var owners myce.CheckpointOwners
	if err := readCheckpointReportJSON(*ownersFile, &owners); err != nil {
		return fmt.Errorf("read queue owners: %w", err)
	}
	var areas []checkpointArea
	if err := readCheckpointReportJSON(*areasFile, &areas); err != nil {
		return fmt.Errorf("read project areas: %w", err)
	}
	inventory, err := os.Open(*inventoryFile)
	if err != nil {
		return err
	}
	defer inventory.Close()
	if info, err := inventory.Stat(); err != nil {
		return err
	} else if !info.Mode().IsRegular() {
		return errors.New("checkpoint inventory must be a regular file")
	}
	report, err := buildCheckpointReport(inventory, owners, areas, time.Now().UTC())
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

func readCheckpointReportJSON(name string, value any) error {
	file, err := os.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(value); err != nil {
		return err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}

func buildCheckpointReport(inventory io.Reader, owners myce.CheckpointOwners, areas []checkpointArea, now time.Time) (checkpointReport, error) {
	if owners.AsOf.IsZero() || owners.GraceSeconds <= 0 || owners.Jobs == nil || areas == nil {
		return checkpointReport{}, errors.New("expected a queue ownership snapshot and an array of declared areas")
	}
	report := checkpointReport{
		QueueAsOf: owners.AsOf, ReportedAt: now, GraceSeconds: owners.GraceSeconds,
		Jobs: map[string]checkpointJobUsage{}, Areas: map[string]*checkpointAreaUsage{},
		Unowned: []checkpointStray{},
	}
	areaNames := map[string]bool{}
	uids := map[uint32]string{}
	for _, area := range areas {
		retention, err := time.ParseDuration(area.Retention)
		if !checkpointAreaName.MatchString(area.Project) || err != nil || retention <= 0 {
			return checkpointReport{}, fmt.Errorf("invalid project area or retention for %q", area.Project)
		}
		folder := path.Join(checkpointAreasDirectory, area.Project)
		key := strings.ToLower(folder)
		if areaNames[key] {
			return checkpointReport{}, fmt.Errorf("duplicate project area %q", area.Project)
		}
		areaNames[key] = true
		if area.StorageUID != nil {
			if *area.StorageUID == 0 || uids[*area.StorageUID] != "" {
				return checkpointReport{}, fmt.Errorf("storage_uid for %q must identify one dedicated project principal", area.Project)
			}
			uids[*area.StorageUID] = area.Project
		}
		report.Areas[folder] = &checkpointAreaUsage{checkpointArea: area, Path: folder, retention: retention}
	}

	r := bufio.NewReader(inventory)
	for row := 1; ; row++ {
		// GNU find emits type, root-relative path, apparent bytes, mtime, UID.
		var values [5]string
		for i := range values {
			field, err := r.ReadString(0)
			if err != nil {
				return checkpointReport{}, fmt.Errorf("read checkpoint inventory row %d: %w", row, err)
			}
			values[i] = field[:len(field)-1]
			if i == 0 && values[i] == "end" {
				if _, err := r.ReadByte(); err != io.EOF {
					return checkpointReport{}, errors.New("expected end of file after checkpoint inventory footer")
				}
				return report, nil
			}
		}
		kind, name := values[0], values[1]
		size, sizeErr := strconv.ParseUint(values[2], 10, 64)
		mtime, timeErr := strconv.ParseFloat(values[3], 64)
		uid, uidErr := strconv.ParseUint(values[4], 10, 32)
		if len(kind) != 1 || !strings.Contains("flbcpsD", kind) ||
			name == "." || name == ".." || strings.HasPrefix(name, "../") || path.IsAbs(name) || path.Clean(name) != name ||
			sizeErr != nil || timeErr != nil || math.IsNaN(mtime) || math.Abs(mtime) >= math.MaxInt64 || uidErr != nil {
			return checkpointReport{}, fmt.Errorf("invalid checkpoint inventory row %d", row)
		}
		if size > math.MaxUint64-report.TotalBytes {
			return checkpointReport{}, errors.New("checkpoint inventory byte count overflow")
		}
		report.TotalBytes += size
		report.addEntry(owners.Jobs, uids, kind, name, size, mtime, uint32(uid))
	}
}

func (r *checkpointReport) addEntry(jobs map[string]myce.CheckpointOwner, uids map[uint32]string, kind, name string, size uint64, mtime float64, uid uint32) {
	start := path.Dir(name)
	for folder := start; folder != "."; folder = path.Dir(folder) {
		if owner, ok := jobs[folder]; ok {
			usage := r.Jobs[folder]
			usage.CheckpointOwner = owner
			usage.Bytes += size
			r.Jobs[folder] = usage
			r.JobBytes += size
			return
		}
		if area := r.Areas[folder]; area != nil {
			area.Bytes += size
			r.ProjectBytes += size
			seconds, fraction := math.Modf(mtime)
			modified := time.Unix(int64(seconds), int64(fraction*1e9))
			if !modified.Add(area.retention).After(r.ReportedAt) {
				area.PastRetentionBytes += size
			}
			return
		}
	}
	if kind == "f" && myce.CheckpointControlFile(name, size) {
		r.ControlBytes += size
		return
	}
	r.UnownedBytes += size
	stray := checkpointStray{Path: name, Bytes: size, StorageUID: uid, UIDProject: uids[uid]}
	if !utf8.ValidString(name) {
		stray.PathBytes = []byte(name)
	}
	r.Unowned = append(r.Unowned, stray)
}
