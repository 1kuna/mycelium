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

	"mycelium/v7/anygpu"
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
		"torch==2.11.0\nmlx==0.30.0\n":      "Apple's own",
		"numpy==2.0.0\n":                    "does not pin PyTorch",
	} {
		if _, err := translatedPins(lock); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("translatedPins(%q) = %v; want %q", lock, err, why)
		}
	}
}

func TestTranslatedPinsAcceptUVHashOptionSpacing(t *testing.T) {
	digest := strings.Repeat("a", 64)
	for _, option := range []string{"\t--hash=sha256:", " --hash sha256:"} {
		t.Run(option, func(t *testing.T) {
			lock := "torch==2.11.0+xpu" + option + digest + "\n"
			recipe := &contract.EnvironmentRecipe{Files: map[string][]byte{"requirements.txt": []byte(lock)}}
			if !usesTorch(recipe) {
				t.Error("the recipe's exact PyTorch pin was not found")
			}
			if got, err := translatedPins(lock); err != nil || got != "torch==2.11.0\n" {
				t.Errorf("translated pins = %q, %v", got, err)
			}
		})
	}
}

// A lock made for some systems limits every package to them. Another system
// needs those packages too, but not the ones its program wants only elsewhere.
func TestLimitedLockKeepsItsPackages(t *testing.T) {
	one := "sys_platform == 'linux'"
	arm, intel := "platform_machine == 'aarch64' and "+one, "platform_machine == 'x86_64' and "+one
	for name, tc := range map[string]struct {
		supported []string
		all       string
	}{
		"one system":  {[]string{one}, one},
		"two systems": {[]string{intel, arm}, "(" + arm + ") or (" + intel + ")"},
	} {
		lock := "version = 1\nsupported-markers = [\n    \"" + strings.Join(tc.supported, "\",\n    \"") + "\",\n]\n"
		raw := "numpy==2.3.4 ; " + tc.all + "\ntorch==2.11.0+cu130 ; " + tc.all + "\ntriton==3.6.0 ; " + tc.all + "\nuvloop==0.21.0 ; " + intel + " and extra == 'fast'\n"
		got, err := translatedPins(everySystem(raw, []byte(lock)))
		if want := "numpy==2.3.4\ntorch==2.11.0\nuvloop==0.21.0 ; " + intel + " and extra == 'fast'\n"; err != nil || got != want {
			t.Errorf("%s: pins = %q, %v; want %q", name, got, err, want)
		}
	}
	if raw := "numpy==2.3.4 ; " + one + "\n"; everySystem(raw, []byte("version = 1\n")) != raw {
		t.Error("a lock for every system lost a condition of the program's own")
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

// A form of an extension is its one authored variant for a GPU, with every
// environment rebuilt. The extension's own check decides whether it may run.
func TestExtensionForms(t *testing.T) {
	recipe := func(lock string) contract.EnvironmentRecipe {
		return contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{"requirements.txt": []byte(lock)}}
	}
	make := func(change func(*contract.Extension)) *contract.Extension {
		x := &contract.Extension{Name: "speech", Version: "1", Digest: "d1", Variants: []contract.ExtensionVariant{{
			Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "xpu"},
			Environments: map[string]contract.EnvironmentRecipe{
				"app": recipe("torch==2.10.0+xpu\n"), "nemo": recipe("torch==2.10.0+xpu\nnumpy==2.0.2\n")},
			Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Environment: "app", Command: []string{"{env.app.python}", "run.py"}},
				Sidecars: []contract.Sidecar{{Name: "diar", Environment: "nemo", Command: []string{"{env.nemo.python}"}}}},
			Check: []string{"check"},
		}}}
		if change != nil {
			change(x)
		}
		return x
	}
	variant := func(f func(*contract.ExtensionVariant)) func(*contract.Extension) {
		return func(x *contract.Extension) { f(&x.Variants[0]) }
	}
	both := []string{"linux//cuda/1/gpu-from-xpu", "darwin/arm64/metal/1/gpu-from-xpu"}
	for name, tc := range map[string]struct {
		change func(*contract.Extension)
		spec   contract.Spec
		want   []string
	}{
		"ordinary work":              {nil, contract.Spec{}, both},
		"production":                 {nil, contract.Spec{Class: "production"}, nil},
		"a chosen platform":          {nil, contract.Spec{OnlyPlatform: true}, nil},
		"its own check":              {nil, contract.Spec{ExtensionCheck: []byte(`{}`)}, nil},
		"no check to pass":           {variant(func(v *contract.ExtensionVariant) { v.Check = nil }), contract.Spec{}, nil},
		"setup nobody can translate": {variant(func(v *contract.ExtensionVariant) { v.Setup = []string{"make"} }), contract.Spec{}, nil},
		"a sidecar without PyTorch":  {variant(func(v *contract.ExtensionVariant) { v.Environments["nemo"] = recipe("numpy==2.0.2\n") }), contract.Spec{}, nil},
		"already written for NVIDIA": {func(x *contract.Extension) {
			v := x.Variants[0]
			v.Target = contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cuda"}
			x.Variants = append(x.Variants, v)
		}, contract.Spec{Targets: []contract.ExecutionTarget{{Platform: "xpu"}}}, both[1:]},
	} {
		t.Run(name, func(t *testing.T) {
			x := make(tc.change)
			tc.spec.Extension = x.Name
			vs, err := Variants(tc.spec, x)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, v := range vs {
				if v.Form == nil {
					continue
				}
				got = append(got, contract.VariantKey(v))
				if !v.Environment.Retarget || len(v.SidecarEnvironments) != 1 || !v.SidecarEnvironments[0].Retarget ||
					v.SidecarEnvironments[0].Key == vs[0].SidecarEnvironments[0].Key || v.Extension != x.Digest {
					t.Errorf("form = %+v", v)
				}
				from, ok := requestVariant(contract.EnvRequest{Extension: x, Target: v.Target, Form: v.Form})
				if !ok || from.Target.Platform != "xpu" {
					t.Errorf("a worker would run %+v, %v", from, ok)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("forms = %q, want %q", got, tc.want)
			}
		})
	}
}

// An extension's own check is what proves a rebuilt form of it, so it runs
// again under another translation, whichever way the last one's went.
func TestEachTranslationIsCheckedItself(t *testing.T) {
	version := anygpu.Version
	t.Cleanup(func() { anygpu.Version = version })
	for name, works := range map[string]string{"the first passes, the next is broken": "one", "the first is broken, the next passes": "two"} {
		t.Run(name, func(t *testing.T) {
			x := fixtureExtension(t, `if [ "$TRANSLATION" = `+works+` ]; then cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"; else echo wrong > "$MYCE_CHECK_OUTPUT"; fi`)
			cache, r, _ := newCache(t)
			base := attemptEnv(t, x)
			target := x.Variants[0].Target
			target.Platform = "metal"
			req := contract.EnvRequest{Recipe: x.Variants[0].Environments["tools"], Target: target, Form: &contract.Form{Kind: contract.FormGPU, From: "fake", Check: true}, Extension: x, Check: true,
				JobEnv: func(a contract.Activation) map[string]string { // the layer a worker installs is its own
					out := base(a)
					out["TRANSLATION"] = anygpu.Version()
					return out
				}}
			reported := func() bool {
				return slices.ContainsFunc(cache.Ready(contract.Inventory{}), func(key string) bool {
					return strings.HasPrefix(key, "qualified:") || strings.HasPrefix(key, "check_failed:")
				})
			}
			for i, v := range []string{"one", "two", "two"} {
				anygpu.Version = func() string { return v }
				if got, want := reported(), i == 2; got != want {
					t.Errorf("run %d: a check under %s reported: %t, want %t", i, v, got, want)
				}
				if _, err := cache.Prepare(t.Context(), req); (err == nil) != (v == works) {
					t.Errorf("under %s: %v", v, err)
				}
				checks := 0
				for _, s := range r.started() {
					if strings.HasSuffix(s.Command[len(s.Command)-1], "check.sh") {
						checks++
					}
				}
				if want := []int{1, 2, 2}[i]; checks != want {
					t.Errorf("run %d, under %s: %d checks, want %d", i, v, checks, want)
				}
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
		"written for Apple":    {contract.Spec{Needs: on("metal"), Environment: env("torch==2.11.0\n")}, []string{"linux//cuda/1/gpu-from-metal", "linux/amd64/xpu/1/gpu-from-metal"}},
		"Apple and Intel":      {contract.Spec{Needs: on("metal", "xpu"), Environment: env(torch)}, []string{"linux//cuda/1/gpu-from-xpu"}},
		"no PyTorch":           {contract.Spec{Needs: on("xpu"), Environment: env("numpy==2.0.0\n")}, nil},
		"one exact card":       {contract.Spec{Needs: pinned, Environment: env(torch)}, nil},
		"no locked packages":   {contract.Spec{Needs: on("cuda")}, nil},
		"an exact comparison":  {contract.Spec{Needs: on("xpu"), Environment: env(torch), VerifiedOnly: true}, nil},
		"compared with files":  {contract.Spec{Needs: on("xpu"), Environment: env(torch), Reference: contract.FileManifest{"r.json": {}}}, nil},
		"a chosen platform":    {contract.Spec{Needs: on("xpu"), Environment: env(torch), OnlyPlatform: true}, nil},
		"production":           {contract.Spec{Needs: on("xpu"), Environment: env(torch), Class: "production"}, nil},
		"a pipeline's stage":   {contract.Spec{Needs: on("xpu"), Environment: env(torch), AuthoringOrigin: "pipeline_replica"}, nil},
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
