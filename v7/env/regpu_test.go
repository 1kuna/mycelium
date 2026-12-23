package env

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestTranslatedPins(t *testing.T) {
	got, err := translatedPins(`--extra-index-url https://download.pytorch.org/whl/xpu
torch==2.11.0+xpu ; sys_platform == 'linux' \
  --hash=sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef
torch==2.10.0 ; sys_platform == 'darwin'
torchaudio @ https://download-r2.pytorch.org/whl/cu130/torchaudio-2.11.0%2Bcu130-cp312-cp312-manylinux_2_28_x86_64.whl
triton-xpu==3.7.0
nvidia-cublas==13.1.0
nvidia-ml-py==13.0.0
nemo-toolkit[asr]==3.0.0
uvloop==0.21.0 ; sys_platform != 'win32'
mine==1.0+local
`)
	want := "mine==1.0+local\nnemo-toolkit[asr]==3.0.0\nnvidia-ml-py==13.0.0\ntorch==2.11.0\ntorchaudio==2.11.0\nuvloop==0.21.0 ; sys_platform != 'win32'\n"
	if err != nil || got != want {
		t.Errorf("pins = %q, %v; want %q", got, err, want)
	}
	for lock, why := range map[string]string{
		"torch==2.11.0\nmamba-ssm==2.2.0\n": "compiled NVIDIA kernels",
		"numpy==2.0.0\n":                    "does not pin PyTorch",
	} {
		if _, err := translatedPins(lock); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("translatedPins(%q) = %v; want %q", lock, err, why)
		}
	}
}

// A lock nothing can satisfy is a fact about the program. An index that
// can't be reached is not.
func TestRetarget(t *testing.T) {
	recipe := func() contract.EnvironmentRecipe {
		return contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12", Platform: "cuda", Retarget: true,
			Files: map[string][]byte{"requirements.txt": []byte("torch==2.8.0+xpu\n")}}
	}
	outage := errors.New("index unavailable")
	for name, tc := range map[string]struct {
		answer func(index string) (string, error)
		code   string
		err    error
		lock   string
	}{
		"skips a build without the GPU": {func(index string) (string, error) {
			switch {
			case index == "":
				return "torch==2.8.0\n", nil
			case strings.HasSuffix(index, "cu129"):
				return "nvidia-cublas==1\ntorch==2.8.0+cu129\n", nil
			}
			return "", errNoResolution
		}, "", nil, "--extra-index-url https://download.pytorch.org/whl/cu129\nnvidia-cublas==1\ntorch==2.8.0+cu129\n"},
		"no build anywhere": {func(string) (string, error) { return "", errNoResolution }, contract.CauseFormRefused, nil, ""},
		"outage":            {func(string) (string, error) { return "", outage }, "", outage, ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir, r := t.TempDir(), recipe()
			err := retarget(context.Background(), &r, dir, io.Discard, func(args ...string) error {
				index := ""
				if i := slices.Index(args, "--extra-index-url"); i >= 0 {
					index = args[i+1]
				}
				lock, err := tc.answer(index)
				if err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(dir, regpuLock), []byte(lock), 0o600)
			})
			var cause *contract.CauseError
			switch {
			case tc.code != "":
				if !errors.As(err, &cause) || cause.Cause.Code != tc.code || !strings.Contains(cause.Cause.Reason, "no build for NVIDIA") {
					t.Errorf("err = %v", err)
				}
			case !errors.Is(err, tc.err):
				t.Errorf("err = %v, want %v", err, tc.err)
			case tc.err == nil && string(r.Files["requirements.txt"]) != tc.lock:
				t.Errorf("lock = %q, want %q", r.Files["requirements.txt"], tc.lock)
			}
		})
	}
}

func TestGPUForms(t *testing.T) {
	env := func(lock string) contract.Environment {
		return contract.Environment{LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{"requirements.txt": []byte(lock)}}
	}
	on := func(p ...string) contract.ResourceNeeds {
		return contract.ResourceNeeds{Platform: contract.Platform{Required: p}, MemoryGB: 12}
	}
	pinned := on("xpu")
	pinned.GPU = &contract.GPUSelection{Devices: []string{"card-1"}}
	const torch = "torch==2.11.0+xpu\n"
	for name, tc := range map[string]struct {
		spec contract.Spec
		want []string
	}{
		"Intel":                {contract.Spec{Needs: on("xpu"), Environment: env(torch)}, []string{"linux//cuda/1/gpu-from-xpu", "darwin/arm64/metal/1/gpu-from-xpu"}},
		"NVIDIA":               {contract.Spec{Needs: on("cuda"), Environment: env("torch==2.11.0\n")}, []string{"linux/amd64/xpu/1/gpu-from-cuda", "darwin/arm64/metal/1/gpu-from-cuda"}},
		"already covered":      {contract.Spec{Needs: on("xpu", "cuda"), Environment: env(torch)}, []string{"darwin/arm64/metal/1/gpu-from-xpu"}},
		"written for Apple":    {contract.Spec{Needs: on("metal"), Environment: env("torch==2.11.0\n")}, nil},
		"no PyTorch":           {contract.Spec{Needs: on("xpu"), Environment: env("numpy==2.0.0\n")}, nil},
		"one exact card":       {contract.Spec{Needs: pinned, Environment: env(torch)}, nil},
		"no locked packages":   {contract.Spec{Needs: on("cuda")}, nil},
		"an exact comparison":  {contract.Spec{Needs: on("xpu"), Environment: env(torch), VerifiedOnly: true}, nil},
		"processor work alone": {contract.Spec{Environment: env(torch)}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			vs, err := Variants(tc.spec, nil)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for i, v := range vs {
				if v.Form == nil {
					if got != nil {
						t.Error("an authored variant follows a derived one: saved indexes would move")
					}
					continue
				}
				got = append(got, contract.VariantKey(v))
				if v.FirstRunDevice == 0 || !v.Form.Check || !v.Environment.Retarget || v.Environment.Key == vs[0].Environment.Key ||
					slices.ContainsFunc(vs[:i], func(o contract.Variant) bool { return o.Environment.Key == v.Environment.Key }) {
					t.Errorf("derived variant = %+v", v)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("forms = %q, want %q", got, tc.want)
			}
		})
	}
}
