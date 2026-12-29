package anygpu

import (
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

func TestLayerReachesChildren(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	env, err := Install(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	child := `import os, sys; print("sitecustomize" in sys.modules and hasattr(sys.modules["sitecustomize"], "_Hook"), os.environ.get("ANYGPU_FROM"), os.environ["PYTHONPATH"].endswith("/own"))`
	c := exec.Command(python, "-c", `import os, subprocess, sys
os.environ["PYTHONPATH"] = "/own"
for env in (None, {"PYTHONPATH": "/own"}, dict(os.environ)):
    subprocess.run([sys.executable, "-c", sys.argv[1]], env=env, check=True)`, child)
	c.Env = os.Environ()
	for k, v := range env {
		c.Env = append(c.Env, k+"="+v)
	}
	out, err := c.CombinedOutput()
	want := "False cuda True\nFalse None True\nFalse cuda True\n"
	if runtime.GOOS == "darwin" {
		want = strings.Repeat("True cuda True\n", 3)
	}
	if err != nil || string(out) != want {
		t.Errorf("children = %q, %v; want %q", out, err, want)
	}
}
