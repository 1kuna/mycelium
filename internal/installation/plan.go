// Package installation plans and applies local Mycelium service changes.
// Queue custody and hardware discovery enter through explicit interfaces.
package installation

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
)

type Service struct {
	OS, Role, Binary, Config, Unit  string
	Args                            []string
	EnvironmentFile, GPUFile        string
	Slice                           string
	MemoryCeilings                  bool
	OutputDeliveryRoot              string
	OutputDeliveryPreviouslySaved   bool
	IOWeight, Nice                  int
	PrivateDevices, NoNewPrivileges bool
	CPUQuota, MemoryMax, TasksMax   string
}

type InstallRequest struct {
	Service Service
	// Binary and Config are the already verified executable and saved settings.
	Binary, Config []byte
	// Private contains optional joining authority and generated environment files.
	Private      map[string][]byte
	SettingsOnly bool
}

type Artifact struct {
	Path string
	Data []byte
	Mode fs.FileMode
}

type Plan struct {
	Service               Service
	Artifacts             []Artifact
	Retired               []string
	RetireAfterActivation bool
	SettingsOnly          bool
}

// PlanInstall is read-only. Detection and authority selection must finish before
// planning, so preview and apply can produce the same bytes.
func PlanInstall(request InstallRequest) (Plan, error) {
	s := request.Service
	if s.Role != "worker" && s.Role != "queue" {
		return Plan{}, errors.New("install requires worker or queue")
	}
	if s.OS != "linux" && s.OS != "darwin" {
		return Plan{}, errors.New("install requires a systemd user service or launchd agent")
	}
	if request.SettingsOnly && (s.OS != "linux" || s.Role != "queue" || len(request.Private) != 0) {
		return Plan{}, errors.New("settings-only requires an existing Linux queue")
	}
	if !request.SettingsOnly && len(request.Binary) == 0 || len(request.Config) == 0 {
		return Plan{}, errors.New("install requires executable and configuration bytes")
	}
	plan := Plan{Service: s, SettingsOnly: request.SettingsOnly, Artifacts: []Artifact{
		{Path: s.Config, Data: request.Config, Mode: 0600},
		{Path: s.Unit, Data: []byte(s.Definition()), Mode: 0600},
	}}
	if !request.SettingsOnly {
		plan.Artifacts = append([]Artifact{{Path: s.Binary, Data: request.Binary, Mode: 0700}}, plan.Artifacts...)
	}
	if s.Role == "queue" && (s.OutputDeliveryRoot != "" || s.OutputDeliveryPreviouslySaved) {
		data, err := json.Marshal(s.OutputDeliveryRoot)
		if err != nil {
			return Plan{}, err
		}
		unit := len(plan.Artifacts) - 1
		plan.Artifacts = slices.Insert(plan.Artifacts, unit, Artifact{s.Config + ".output-delivery-root", data, 0600})
	}
	for _, path := range slices.Sorted(maps.Keys(request.Private)) {
		plan.Artifacts = append(plan.Artifacts, Artifact{path, request.Private[path], 0600})
	}
	return plan, validatePlan(plan)
}

func validatePlan(plan Plan) error {
	seen := map[string]bool{}
	for _, file := range plan.Artifacts {
		if !validArtifactPath(file.Path) || file.Mode != 0600 && file.Mode != 0700 {
			return errors.New("install artifact needs a clean absolute path and a private mode")
		}
		if seen[file.Path] {
			return fmt.Errorf("duplicate installation artifact %q", filepath.Base(file.Path))
		}
		seen[file.Path] = true
	}
	for _, path := range plan.Retired {
		if !validArtifactPath(path) || seen[path] {
			return errors.New("retired artifact must have a distinct clean absolute path")
		}
		seen[path] = true
	}
	required := []string{plan.Service.Config, plan.Service.Unit}
	if !plan.SettingsOnly {
		required = append(required, plan.Service.Binary)
	}
	for _, path := range required {
		if !seen[path] || slices.Contains(plan.Retired, path) {
			return errors.New("installation requires binary, config and service artifacts")
		}
	}
	return nil
}

func validArtifactPath(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path &&
		!strings.ContainsAny(path, "\x00\n\r") && path != "/usr/local/libexec/myce" &&
		!strings.HasPrefix(path, "/usr/local/libexec/myce/")
}
