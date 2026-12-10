package env

import (
	"errors"
	"os"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestEphemeralPublicPackageRecipes(t *testing.T) {
	const wheel = "/package-1.0-py3-none-any.whl"
	const pin = "#sha256=1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
	for _, tt := range []struct {
		name, requirements string
		registry, direct   bool
	}{
		{"public indexes and hashes", "--extra-index-url https://download.pytorch.org/whl/xpu\nTorch==2.15.0+xpu ; sys_platform == 'linux' \\\n  --hash=sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef\n", true, false},
		{"local path", "package @ file:///inputs/package.whl", false, false},
		{"public PyPI wheel", "package @ https://files.pythonhosted.org" + wheel + pin, false, true},
		{"uv export hash flag", "package @ https://files.pythonhosted.org" + wheel + " ; sys_platform == 'linux' \\\n    --hash=sha256:" + pin[len("#sha256="):], false, true},
		{"conflicting direct wheel hashes", "package @ https://files.pythonhosted.org" + wheel + pin + " --hash=sha256:" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false, false},
		{"public PyTorch wheel with marker and comment", "package[xpu] @ https://download.pytorch.org" + wheel + pin + " ; sys_platform == 'linux' # wheel", false, true},
		{"unhashed index entry alongside a direct wheel", "other==1.0\npackage @ https://download-r2.pytorch.org" + wheel + pin, false, false},
		{"hashed index entry alongside a direct wheel", "other==1.0 --hash=sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef\npackage @ https://download-r2.pytorch.org" + wheel + pin, false, true},
		{"public wheel alongside private dependency", "package @ https://files.pythonhosted.org" + wheel + pin + "\nother @ file:///inputs/other.whl", false, false},
		{"private wheel host", "package @ https://registry.invalid" + wheel + pin, false, false},
		{"HTTP wheel", "package @ http://files.pythonhosted.org" + wheel + pin, false, false},
		{"VCS", "package @ git+https://pypi.org/package@main" + pin, false, false},
		{"local wheel", "package @ ./package.whl" + pin, false, false},
		{"missing SHA-256", "package @ https://files.pythonhosted.org" + wheel, false, false},
		{"malformed SHA-256", "package @ https://files.pythonhosted.org" + wheel + "#sha256=12", false, false},
		{"source archive", "package @ https://files.pythonhosted.org/package-1.0.tar.gz" + pin, false, false},
		{"signed URL", "package @ https://files.pythonhosted.org" + wheel + "?token=example" + pin, false, false},
		{"credentials", "package @ https://name@example.invalid@files.pythonhosted.org" + wheel + pin, false, false},
		{"include", "-r staged.txt", false, false},
		{"private index", "--extra-index-url https://registry.invalid/index\npackage==1.0", false, false},
		{"package range", "package>=1.0", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recipe := contract.EnvironmentRecipe{Backend: "uv", Python: "3.12", LockFile: "requirements.txt",
				Files: map[string][]byte{"requirements.txt": []byte(tt.requirements)}}
			registry, direct := publicPythonRecipe(recipe)
			if registry != tt.registry || direct != tt.direct {
				t.Fatalf("registry = %v, direct = %v, want %v and %v", registry, direct, tt.registry, tt.direct)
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
	if _, ok := publicUVLock(lock, manifest); !ok {
		t.Fatal("the cross-platform PyPI and PyTorch lock should be eligible")
	}
	local := []byte("version = 1\n[[package]]\nname = 'payload'\nsource = {directory = 'input'}\n")
	if _, ok := publicUVLock(local, manifest); ok {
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
}
