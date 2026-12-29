package env

import "mycelium/v7/contract"

// Registered bundles predate the adapter's needs shorthands. Decode the
// bundle's object fields with KnownFields through the entire document.
type extensionYAML struct {
	Name               string
	Version            string
	Purpose            string
	Platforms          []string
	MemoryGB           float64 `yaml:"memory_gb"`
	HostMemoryGB       float64 `yaml:"host_memory_gb"`
	Resumable          bool
	Setup              []string
	Run                []string
	Check              []string
	Outputs            []string
	Assets             contract.FileManifest
	DefaultClass       string `yaml:"default_class"`
	Variants           []variantYAML
	Baselines          map[string]contract.ExtensionBaseline
	PlatformBaselines  map[string]map[string]contract.ExtensionBaseline `yaml:"platform_baselines"`
	Notes              string
	RequirementReasons map[string]string `yaml:"requirement_reasons"`
	Isolation          string
	Reason             string
}

type variantYAML struct {
	Target       contract.ExecutionTarget
	Environments map[string]contract.EnvironmentRecipe
	Needs        needsYAML
	Execution    contract.ExecutionSpec
	Setup        []string
	Check        []string
	Baselines    map[string]contract.ExtensionBaseline
	Quality      map[string]map[string]contract.QualityMeasurement
	References   map[string]contract.WorkReference
}

type platformYAML contract.Platform
type gpuYAML contract.GPUSelection

type needsYAML struct {
	Platform          platformYAML
	CPUCores          int     `yaml:"cpu_cores"`
	MinCPUCores       int     `yaml:"min_cpu_cores"`
	MemoryGB          float64 `yaml:"memory_gb"`
	HostMemoryGB      float64 `yaml:"host_memory_gb"`
	MinHostMemoryGB   float64 `yaml:"min_host_memory_gb"`
	MinDeviceMemoryGB float64 `yaml:"min_device_memory_gb"`
	Memory            string
	GPU               *gpuYAML
	Tools             []string
	Network           bool
}

func (y extensionYAML) extension() contract.Extension {
	x := contract.Extension{
		Name: y.Name, Version: y.Version, Purpose: y.Purpose, Platforms: y.Platforms, MemoryGB: y.MemoryGB,
		HostMemoryGB: y.HostMemoryGB, Resumable: y.Resumable, Setup: y.Setup, Run: y.Run, Check: y.Check,
		Outputs: y.Outputs, Assets: y.Assets, DefaultClass: y.DefaultClass, Baselines: y.Baselines,
		PlatformBaselines: y.PlatformBaselines, Notes: y.Notes, RequirementReasons: y.RequirementReasons,
		Isolation: y.Isolation, Reason: y.Reason,
	}
	if y.Variants != nil {
		x.Variants = make([]contract.ExtensionVariant, len(y.Variants))
	}
	for i, v := range y.Variants {
		n := v.Needs
		x.Variants[i] = contract.ExtensionVariant{
			Target: v.Target, Environments: v.Environments, Execution: v.Execution, Setup: v.Setup, Check: v.Check,
			Baselines: v.Baselines, Quality: v.Quality, References: v.References,
			Needs: contract.ResourceNeeds{
				Platform: contract.Platform(n.Platform), CPUCores: n.CPUCores, MinCPUCores: n.MinCPUCores,
				MemoryGB: n.MemoryGB, HostMemoryGB: n.HostMemoryGB, MinHostMemoryGB: n.MinHostMemoryGB,
				MinDeviceMemoryGB: n.MinDeviceMemoryGB, Memory: n.Memory, GPU: (*contract.GPUSelection)(n.GPU),
				Tools: n.Tools, Network: n.Network,
			},
		}
	}
	return x
}
