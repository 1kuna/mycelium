package author

import (
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestInferGPUFromSetup(t *testing.T) {
	for _, tc := range []struct {
		name, file, data string
		declared         []string
		want             []string
		refusal          string
	}{
		{name: "CUDA lock", file: "uv.lock", data: "[[package]]\nname = 'torch'\nversion = '2.8.0+cu128'\n", want: []string{"cuda"}},
		{name: "XPU requirements", file: "requirements.txt", data: "torch==2.8.0+xpu\n", want: []string{"xpu"}},
		{name: "Metal lock", file: "pylock.toml", data: "[[packages]]\nname = 'mlx-metal'\nversion = '0.1'\n", want: []string{"metal"}},
		{name: "declared alternatives", declared: []string{"cpu", "xpu", "cuda"}, want: []string{"cuda", "xpu"}},
		{name: "generic torch", file: "requirements.txt", data: "torch==2.8.0\n# torch==2.8.0+cu128\n", refusal: "no backend"},
		{name: "ambiguous lock", file: "requirements.txt", data: "torch==2.8.0+xpu\nmlx-metal==0.1\n", refusal: "lock packages [metal xpu]"},
		{name: "conflicting setup", file: "requirements-dev.txt", data: "torch==2.8.0+xpu\n", declared: []string{"cuda"}, refusal: "lock packages [xpu]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := contract.Spec{Environment: contract.Environment{Files: map[string][]byte{tc.file: []byte(tc.data)}}}
			s.Needs.Platform.Required = tc.declared
			err := inferGPU(&s, "job", nil, false)
			if tc.refusal != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refusal) || !strings.Contains(err.Error(), "Use --gpu cuda") {
					t.Fatalf("expected GPU refusal mentioning %q, got %v", tc.refusal, err)
				}
			} else if err != nil || !slices.Equal(s.Needs.Platform.Required, tc.want) {
				t.Fatalf("platforms = %v, error = %v, want %v", s.Needs.Platform.Required, err, tc.want)
			}
		})
	}
}

func TestInferGPURespectsUVPackageTarget(t *testing.T) {
	lock := []byte(`[[package]]
name = "torch"
version = "2.8.0"
resolution-markers = ["platform_machine == 'x86_64' and sys_platform == 'linux'"]
[[package]]
name = "torch"
version = "2.8.0+cu128"
resolution-markers = ["platform_machine == 'aarch64' and sys_platform == 'linux'"]
`)
	spec := contract.Spec{Environment: contract.Environment{Files: map[string][]byte{"uv.lock": lock}}}
	if err := inferGPU(&spec, "", nil, false); err != nil {
		t.Fatal(err)
	}
	want := []contract.ExecutionTarget{{OS: "linux", Arch: "arm64", Platform: "cuda"}}
	if !slices.Equal(spec.Targets, want) {
		t.Fatalf("targets = %v, want %v", spec.Targets, want)
	}
	spec.Targets = []contract.ExecutionTarget{{OS: "linux", Arch: "amd64"}}
	if err := inferGPU(&spec, "", nil, false); err == nil {
		t.Fatal("inferred CUDA on a target with a different Torch build")
	}
}
