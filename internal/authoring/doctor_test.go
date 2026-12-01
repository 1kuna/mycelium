package authoring

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func doctorCPUProject(t *testing.T) {
	t.Helper()
	root := t.TempDir()
	t.Chdir(root)
	if err := os.MkdirAll("source", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("source/run.sh", []byte("echo ok > result\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(".mycelium", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(".mycelium/adapter.yaml", []byte(`project: adapter-fixture
entries:
  work:
    source: {directory: "source"}
    run: {command: [sh, run.sh]}
    needs: {cpu_cores: 1, memory_gb: 0.25, platform: cpu}
    outputs: {result: results}
`), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestProjectDoctorHolds(t *testing.T) {
	for _, scenario := range []string{"missing authority", "queue lock", "old server", "missing input", "dirty source", "failed preparation", "resource pressure", "cold environment", "unknown observation", "NAS unverified", "target constraint"} {
		t.Run(scenario, func(t *testing.T) {
			doctorCPUProject(t)
			body, _ := os.ReadFile(".mycelium/adapter.yaml")
			want := "queue owner"
			if scenario == "NAS unverified" {
				body = []byte(strings.Replace(string(body), "    run:", "    shared_inputs: {data: {nas: data.bin, sha256: '"+strings.Repeat("a", 64)+"', size_bytes: 3}}\n    run:", 1))
				want = "storage owner"
			}
			if scenario == "failed preparation" {
				want = "consumer"
			}
			if scenario == "missing input" {
				body = []byte(strings.Replace(string(body), "    run:", "    inputs: {data: absent.txt}\n    run:", 1))
				want = "consumer"
			}
			if scenario == "dirty source" {
				body = []byte(strings.Replace(string(body), `source: {directory: "source"}`, `source: {git: HEAD, paths: [source]}`, 1))
				for _, argv := range [][]string{{"init", "--quiet"}, {"add", "source"}, {"-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--quiet", "-m", "fixture"}} {
					cmd := exec.Command("git", argv...)
					if data, err := cmd.CombinedOutput(); err != nil {
						t.Fatal(err, string(data))
					}
				}
				os.WriteFile("source/run.sh", []byte("dirty\n"), 0600)
				want = "consumer"
			}
			if err := os.WriteFile(".mycelium/adapter.yaml", body, 0600); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" && r.URL.Path == "/api/ping" {
					io.WriteString(w, `{"version":1}`)
					return
				}
				if r.Method != "POST" || r.URL.Path != "/api/resolve" {
					t.Errorf("unexpected write %s %s", r.Method, r.URL.Path)
					http.Error(w, "bad", 500)
					return
				}
				if scenario == "old server" {
					http.Error(w, "fixture-secret private authority", 404)
					return
				}
				report := myce.ResolveReport{Targets: []myce.ResolveTarget{{Eligible: true}}}
				if scenario == "queue lock" {
					report.Findings = []myce.ResolveFinding{{Field: "environment.lock_file", Side: "queue", Problem: "queue cannot read lock", Fix: "ask the queue owner to make the lock readable, or use a library recipe", PathDiagnostic: &myce.PathDiagnostic{Side: "queue"}}}
				}
				switch scenario {
				case "failed preparation":
					report.Hold = &myce.Hold{Kind: "deterministically_failed", Reason: "environment", Owner: "consumer", Next: "fix immutable recipe", Detail: "package version is unavailable"}
				case "resource pressure":
					report.Hold = &myce.Hold{Kind: "resource_pressure", Reason: "host memory", Owner: "queue owner", Next: "wait for memory", Detail: "requires 4 GiB; available 0.5 GiB"}
				case "cold environment":
					report.Hold = &myce.Hold{Kind: "unprepared", Reason: "environment", Owner: "queue", Next: "submit normally"}
				case "unknown observation":
					report.Hold = &myce.Hold{Kind: "unknown_observation", Reason: "inventory", Owner: "queue owner", Next: "restore observations"}
				case "target constraint":
					report.Targets = []myce.ResolveTarget{{Reason: "requires linux/arm64; no matching target"}}
				}
				json.NewEncoder(w).Encode(report)
			}))
			defer server.Close()
			report := DiagnoseProject(t.Context(), ".mycelium/adapter.yaml", "", func() (myce.Client, error) {
				if scenario == "missing authority" {
					want = "installation owner"
					return myce.Client{}, errors.New("fixture-secret /private/config")
				}
				return myce.Client{URL: server.URL, Token: "fixture-secret"}, nil
			})
			out, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "cold environment" {
				if report.State != "ready" {
					t.Fatalf("%v %s", err, out)
				}
				return
			}
			if scenario == "failed preparation" && !strings.Contains(string(out), "package version is unavailable") {
				t.Fatal(string(out))
			}
			if scenario == "target constraint" && !strings.Contains(string(out), "requires linux/arm64") {
				t.Fatal(string(out))
			}
			if report.State != "blocked" || report.Owner != want {
				t.Fatalf("%v want=%s output=%s", err, want, &out)
			}
			for _, secret := range []string{"fixture-secret", server.URL, "/private/config"} {
				if strings.Contains(string(out), secret) {
					t.Fatal(string(out))
				}
			}
		})
	}
}

func doctorReviewFixture(t *testing.T, resolve func(http.ResponseWriter, *http.Request)) (ProjectDiagnosis, string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/api/ping" {
			io.WriteString(w, `{"version":1}`)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/api/resolve" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.Error(w, "bad", 500)
			return
		}
		resolve(w, r)
	}))
	defer server.Close()
	report := DiagnoseProject(t.Context(), ".mycelium/adapter.yaml", "", func() (myce.Client, error) {
		return myce.Client{URL: server.URL, Token: "CANARY"}, nil
	})
	out, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	return report, string(out)
}

func doctorReadyReport(w http.ResponseWriter, r *http.Request) {
	json.NewEncoder(w).Encode(myce.ResolveReport{Targets: []myce.ResolveTarget{{Eligible: true}}})
}
func TestProjectDoctorReviewCapacityRemedy(t *testing.T) {
	doctorCPUProject(t)
	report, out := doctorReviewFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(409)
		io.WriteString(w, `{"code":"shared_input_cache_capacity","error":"shared inputs require 200 bytes; largest enabled matching worker cache capacity=100 bytes"}`)
	})
	if report.State != "blocked" {
		t.Fatal(out)
	}
	if strings.Contains(out, "restore queue resolve service") || !strings.Contains(out, "200") {
		t.Fatalf("healthy queue capacity rejection lost its cause and remedy:\n%s", out)
	}
}
func TestProjectDoctorReviewDiagnosticSecret(t *testing.T) {
	doctorCPUProject(t)
	_, out := doctorReviewFixture(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(myce.ResolveReport{Targets: []myce.ResolveTarget{{Eligible: true}}, Findings: []myce.ResolveFinding{{Field: "environment", Side: "queue", Problem: "environment build failed: Authorization: Bearer CANARY", Fix: "correct immutable inputs"}}})
	})
	if strings.Contains(out, "CANARY") || !strings.Contains(out, "[redacted]") {
		t.Fatal("authority was not safely redacted")
	}
}

func TestProjectDoctorReviewInvalidAdapterSecret(t *testing.T) {
	doctorCPUProject(t)
	b, err := os.ReadFile(".mycelium/adapter.yaml")
	if err != nil {
		t.Fatal(err)
	}
	b = []byte(strings.Replace(string(b), "command: [sh, run.sh]", "command: CANARY", 1))
	if err = os.WriteFile(".mycelium/adapter.yaml", b, 0600); err != nil {
		t.Fatal(err)
	}
	report, out := doctorReviewFixture(t, doctorReadyReport)
	if strings.Contains(out, "CANARY") || report.State != "blocked" {
		t.Fatal("malformed adapter disclosed its scalar or did not block")
	}
}
func TestProjectDoctorReviewBadRequestIsConsumerFix(t *testing.T) {
	doctorCPUProject(t)
	report, out := doctorReviewFixture(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unrecognized synthetic private error", 400)
	})
	if report.State != "blocked" || strings.Contains(out, "upgrade the queue") || strings.Contains(out, "synthetic private error") || !strings.Contains(out, "correct the adapter") {
		t.Fatal(out)
	}
}
