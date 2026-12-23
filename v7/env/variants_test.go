package env

import (
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPublicPythonRecipes(t *testing.T) {
	for _, tt := range []struct {
		name, requirements string
		public             bool
	}{
		{"public indexes and hashes", "--extra-index-url https://download.pytorch.org/whl/xpu\nTorch==2.15.0+xpu ; sys_platform == 'linux' \\\n  --hash=sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef\n", true},
		{"local path", "package @ file:///inputs/package.whl", false},
		{"include", "-r staged.txt", false},
		{"private index", "--extra-index-url https://registry.invalid/index\npackage==1.0", false},
		{"package range", "package>=1.0", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recipe := contract.EnvironmentRecipe{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
				Files: map[string][]byte{"requirements.txt": []byte(tt.requirements)}}
			if got := publicPythonRecipe(recipe); got != tt.public {
				t.Fatalf("public = %v, want %v", got, tt.public)
			}
		})
	}
	manifest, err := os.ReadFile("../author/testdata/golden/projects/run-anywhere/pyproject.toml")
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.ReadFile("../author/testdata/golden/projects/run-anywhere/uv.lock")
	if err != nil {
		t.Fatal(err)
	}
	if publicUVLock(lock, manifest) {
		t.Fatal("a lock that can build from source must stay in its project")
	}
	if wheels := regexp.MustCompile(`(?m)^sdist = .*\n`).ReplaceAll(lock, nil); !publicUVLock(wheels, manifest) {
		t.Fatal("the cross-platform PyPI and PyTorch wheels should be shared")
	}
	local := []byte("version = 1\n[[package]]\nname = 'payload'\nsource = {directory = 'input'}\n")
	if publicUVLock(local, manifest) {
		t.Fatal("a lock with a staged directory must stay private")
	}
}

func TestVariants(t *testing.T) {
	one, two := 1, 2
	lock := contract.Environment{LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{"uv.lock": []byte("x"), "pyproject.toml": []byte("y")}}
	key := func(vs []contract.Variant) []string {
		var out []string
		for _, v := range vs {
			out = append(out, contract.VariantKey(v))
		}
		return out
	}
	for _, c := range []struct {
		name string
		spec contract.Spec
		want []string
		code string
	}{
		{"no platform is cpu", contract.Spec{}, []string{"//cpu/0"}, ""},
		{"cores mean cpu", contract.Spec{Needs: contract.ResourceNeeds{CPUCores: 4}}, []string{"//cpu/0"}, ""},
		{"any is every accelerator", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}}}, []string{"//cuda/1", "//xpu/1", "//metal/1", "//fake/1"}, ""},
		{"preferred first", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Preferred: []string{"metal"}}}}, []string{"//metal/1", "//cuda/1", "//xpu/1", "//fake/1"}, ""},
		{"required in order", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu", "cuda"}}}}, []string{"//xpu/1", "//cuda/1"}, ""},
		{"cpu fallback is opt-in", contract.Spec{AllowCPUFallback: true, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}}}, []string{"//cuda/1", "//cpu/0"}, ""},
		{"no fallback without opt-in", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}}}, []string{"//cuda/1"}, ""},
		{"fallback refuses a device minimum", contract.Spec{AllowCPUFallback: true, Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}, MinDeviceMemoryGB: 8}}, nil, "job_placement_invalid"},
		{"pin target", contract.Spec{Targets: []contract.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cuda"}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}}}, []string{"linux/amd64/cuda/1"}, ""},
		{"target without platform takes each", contract.Spec{Targets: []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64"}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"metal", "cpu"}}}}, []string{"darwin/arm64/metal/1", "darwin/arm64/cpu/0"}, ""},
		{"environment platforms narrow", contract.Spec{Environment: contract.Environment{LockFile: lock.LockFile, Python: "3.12", Files: lock.Files, Platforms: []string{"cuda"}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}}}, []string{"//cuda/1"}, ""},
		{"targets and platform disagree", contract.Spec{Targets: []contract.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}}}, nil, "job_platform_invalid"},
		{"one card", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, GPU: &contract.GPUSelection{Count: &one}}}, []string{"//cuda/1"}, ""},
		{"legacy count does not pick width", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, GPU: &contract.GPUSelection{Count: &two}}}, []string{"//cuda/1"}, ""},
		{"cpu cannot select a gpu", contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, GPU: &contract.GPUSelection{Count: &one}}}, nil, "job_platform_invalid"},
		{"named environments are retired", contract.Spec{Environment: contract.Environment{Name: "catalog"}}, nil, "job_environment_invalid"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := Variants(c.spec, nil)
			var api *contract.APIError
			if c.code != "" {
				if !errors.As(err, &api) || api.Code != c.code {
					t.Fatalf("got %v, want %s", err, c.code)
				}
				return
			}
			if err != nil || !slices.Equal(key(got), c.want) {
				t.Fatalf("got %v %v, want %v", key(got), err, c.want)
			}
		})
	}
}

func TestVariantDetails(t *testing.T) {
	lock := map[string][]byte{"uv.lock": []byte("x"), "pyproject.toml": []byte("y")}
	s := contract.Spec{ExclusiveDevice: true, AllowCPUFallback: true, Environment: contract.Environment{LockFile: "uv.lock", Python: "3.12", Files: lock},
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, MemoryGB: 10, HostMemoryGB: 2, MinHostMemoryGB: 1, Tools: []string{"git"}}}
	vs, err := Variants(s, nil)
	if err != nil || len(vs) != 2 {
		t.Fatal(vs, err)
	}
	gpu, cpu := vs[0], vs[1]
	if !gpu.Exclusive || gpu.FirstRunDevice != 10<<30 || gpu.FirstRunHost != 2<<30 || gpu.MinHostBytes != 1<<30 || gpu.CPUFallback || !slices.Equal(gpu.Tools, []string{"git"}) {
		t.Fatalf("gpu variant %+v", gpu)
	}
	if !cpu.CPUFallback || cpu.Cards != 0 || cpu.FirstRunHost != 10<<30 {
		t.Fatalf("fallback variant %+v", cpu)
	}
	if gpu.Environment == nil || gpu.Environment.Key == "" || gpu.Environment.Key != cpu.Environment.Key || gpu.Environment.Platform != "cuda" {
		t.Fatalf("environments %+v %+v", gpu.Environment, cpu.Environment)
	}
}

func TestExtensionVariants(t *testing.T) {
	x := fixtureExtension(t, "true")
	other := x.Variants[0]
	other.Target.Platform = "cpu"
	x.Variants = append(x.Variants, other)
	vs, err := Variants(contract.Spec{Extension: "fixture@1"}, x)
	if err != nil || len(vs) != 2 || vs[0].Extension != x.Digest || vs[0].Isolation != "sandboxed" || vs[0].Environment == nil || vs[0].Environment.Key == "" {
		t.Fatalf("%+v %v", vs, err)
	}
	vs, err = Variants(contract.Spec{Extension: "fixture@1", Targets: []contract.ExecutionTarget{{Platform: "cpu"}}}, x)
	if err != nil || len(vs) != 1 || vs[0].Target.Platform != "cpu" || vs[0].Cards != 0 {
		t.Fatalf("narrowed %+v %v", vs, err)
	}
	if _, err = Variants(contract.Spec{Extension: "fixture@1", AllowCPUFallback: true}, x); err == nil {
		t.Fatal("extension took a CPU fallback")
	}
	if _, err = Variants(contract.Spec{Extension: "missing@1"}, nil); err == nil {
		t.Fatal("unregistered extension compiled")
	}
	x.Variants = x.Variants[:1]
	x.Variants[0].Target.OS = "darwin"
	x.Variants[0].Environments["tools"] = contract.EnvironmentRecipe{Backend: "npm", LockFile: "package-lock.json", Files: map[string][]byte{
		"package.json":      []byte(`{"bad":}`),
		"package-lock.json": []byte(`{"lockfileVersion":0}`),
		"pixi.toml":         []byte("[workspace]"),
		"pixi.lock":         []byte("version: 6\nenvironments:\n  default:\n    packages: {linux-64: []}\npackages: []"),
	}}
	_, err = Variants(contract.Spec{Extension: "fixture@1"}, x)
	if err == nil || !strings.Contains(err.Error(), "package.json") || !strings.Contains(err.Error(), "lockfileVersion") ||
		!strings.Contains(err.Error(), "matches the job's targets and the locked environment") {
		t.Fatalf("extension compilation did not report all recipe findings: %v", err)
	}
}

// An extension's private packages build once: production reuses the image
// its qualification built. A project's own private lock stays with it.
func TestExtensionImagesDoNotDependOnTheSubmittingProject(t *testing.T) {
	const lock = "example @ git+https://example.invalid/repository@0123456789abcdef0123456789abcdef01234567\n"
	x := fixtureExtension(t, "true")
	for name, r := range x.Variants[0].Environments {
		r.Backend, r.LockFile, r.Python = "uv", "requirements.txt", "3.12"
		r.Build, r.Files = nil, map[string][]byte{"requirements.txt": []byte(lock)}
		x.Variants[0].Environments[name] = r
	}
	key := func(s contract.Spec, x *contract.Extension) string {
		t.Helper()
		vs, err := Variants(s, x)
		if err != nil || len(vs) == 0 || vs[0].Environment.ImageKey == "" {
			t.Fatalf("%+v, %v", vs, err)
		}
		return vs[0].Environment.ImageKey
	}
	check := key(contract.Spec{Project: contract.ExtensionCheckProject, Extension: "fixture@1"}, x)
	if production := key(contract.Spec{Project: "a", Extension: "fixture@1"}, x); production != check {
		t.Fatalf("production needs image %s; its check built %s", production, check)
	}
	own := contract.Environment{LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{"requirements.txt": []byte(lock)}}
	a, b := key(contract.Spec{Project: "a", Environment: own}, nil), key(contract.Spec{Project: "b", Environment: own}, nil)
	if a == b || a == check {
		t.Fatal("a project's private packages reached another project")
	}
}

func TestSourceDistributionImageBelongsToItsProject(t *testing.T) {
	s := contract.Spec{Project: "project-a", Environment: contract.Environment{
		Backend: "uv", Python: "3.12", LockFile: "uv.lock", Files: map[string][]byte{
			"pyproject.toml": []byte("[project]\nname = 'job'\n"),
			"uv.lock": []byte(`version = 1
[[package]]
name = "fixture"
version = "1.0"
source = {registry = "https://pypi.org/simple"}
sdist = {url = "https://files.pythonhosted.org/fixture-1.0.tar.gz", hash = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
`),
		},
	}}
	keys := make(map[string]bool)
	for _, project := range []string{"project-a", "project-b"} {
		s.Project = project
		vs, err := Variants(s, nil)
		if err != nil {
			t.Fatal(err)
		}
		keys[vs[0].Environment.ImageKey] = true
	}
	if len(keys) != 2 || keys[""] {
		t.Fatalf("a package built from source was shared between projects: %v", keys)
	}
}
