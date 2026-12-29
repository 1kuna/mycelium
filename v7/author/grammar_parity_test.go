package author

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Each case pins acceptance, the derived key, and the SHA-256 of the submitted
// spec and extension JSON from main at 03aad2a0eb. The hashes keep the wire
// fixture small and also cover embedded source and extension bytes.
func TestAuthorGrammarMatchesMain(t *testing.T) {
	const baseline = "testdata/author-baseline.json"
	type record struct {
		Key   string `json:"key,omitempty"`
		Wire  string `json:"wire,omitempty"`
		Check string `json:"check,omitempty"`
	}
	cases := map[string]string{
		"default":                 "",
		"identity":                "name: labeled\npriority: experiment\nclass: experiment\njob_priority: urgent\nsupersedes: earlier",
		"persisted_identity":      "project: other\nsubmission_key: saved",
		"production":              "priority: production\nclass: experiment",
		"schedule":                "deadline: 2030-01-02T03:04:05Z\nstart_by: 2030-01-01T03:04:05Z\ngive_up_at: 2030-01-01T03:05:05Z\nstart_window: 2h\nexpected_minutes: 2.5",
		"lifetime":                "wall_time: 2h\ncheckpoint_grace: 20s\nresumable: true\npreemptible: true\nlogs: none\nresume_compatibility: {checkpoint_format: v1, result_contract: v2, targets: [{target: {os: linux, arch: amd64, platform: cpu}, environment: env, result_check: check}]}",
		"placement":               "targets: [{os: linux, arch: amd64, platform: cpu}]\nrequire_target: true\nallowed_machines: [lab]\nexcluded_machines: [away]\nrequirement_reasons: {host: synthetic}\nisolation: ci\nreason: synthetic",
		"estimates":               "workload: {input_shape: synthetic, units: 1.5}\nsize_hint: {memory_gb: 2, host_memory_gb: 3}\nmemory_limit_gb: 6\ndisk: {input_bytes: 1, output_bytes: 2, checkpoint_bytes: 3, scratch_bytes: 4, min_scratch_bytes: 5}",
		"io":                      "inputs: {config: payload/tool.txt}\noutputs: {result.txt: results}\nargs: [one, two]",
		"file_ref":                "files: {tool: {sha256: eee, size_bytes: 1}}",
		"shared":                  "shared_inputs: {data: {nas: fixture, sha256: eee, size_bytes: 1, archive: tar, unpacked_bytes: 2, manifest_file: files.json, manifest: {part: {sha256: fff, size_bytes: 1}}}, local: {local: payload/tool.txt}}\nmodel_snapshots: {model: {repo: example/model, revision: rev, files: [a, b]}}",
		"extension":               "extension: synthetic@v1\nextension_digest: abc",
		"environment":             "environment: {backend: system, name: catalog, python: '3.12', platforms: [cpu]}",
		"environment_scalar":      "environment: catalog",
		"environment_numeric":     "environment: 123",
		"environment_unknown":     "environment: {files: {a: b}}",
		"environment_lock":        "environment: {backend: uv, lock_file: requirements.txt}",
		"needs":                   "needs: {platform: cuda, cpu_cores: 2, memory_gb: 4, host_memory_gb: 5, min_host_memory_gb: 3, min_device_memory_gb: 2, min_cpu_cores: 1, memory: auto, gpu: {count: 1, devices: [lab], shardable: true}, tools: [echo], network: true}",
		"platform_any":            "needs: {platform: any}",
		"platform_list":           "needs: {platform: [cuda, xpu]}",
		"platform_required":       "needs: {platform: {required: [cpu]}}",
		"platform_preferred":      "needs: {platform: {preferred: [xpu]}}",
		"platform_refused":        "needs: {platform: {required: [true]}}",
		"gpu_refused":             "needs: {gpu: {count: '1'}}",
		"run":                     "run: {command: [echo, ok], workdir: work, env: {MODE: test}, memory_gb: 4, sidecars: [{name: side, command: [echo], environment: helper, env: {MODE: test}, memory_gb: 2, port: 4000, readiness: {path: /ready, timeout: 1s}}]}",
		"execution":               "execution: {main: {command: [echo, ok], environment: main, workdir: work, env: {MODE: test}, memory_gb: 2}, sidecars: [{name: side, command: [echo]}]}",
		"report":                  "diagnostics: {reports: [{path: result.txt}]}",
		"reports":                 "diagnostics: {reports: [null, {path: result.txt, format: junit}, {format: ''}, {}]}\nkeep_on_failure: [err.txt, {path: out.txt, format: text}]",
		"report_scalar":           "diagnostics: {reports: [result.txt]}",
		"report_unknown":          "diagnostics: {reports: [{path: result.txt, extra: null}]}",
		"diagnostics_unknown":     "diagnostics: {report: []}",
		"fanout":                  "fan_out: {pieces: [{key: one, args: [x]}], max_concurrency: 2, share_xpu: true}\nafter: {job: other, piece: one, outputs: {here: there}}",
		"fanout_empty":            "fan_out: {pieces: []}\nresume_compatibility: {targets: []}",
		"advanced":                "advanced: {checkpoint: local_files, worker_data: ephemeral, allow_cpu_fallback: true, exclusive: device, exclusive_device: true, resumable: true, resume_compatibility: {}, preemptible: true, isolation: ci, reason: synthetic, wall_time: 1h, checkpoint_grace: 15s, give_up_at: 2030-01-01T03:05:05Z, expected_minutes: 2, start_by: 2030-01-01T03:04:05Z, start_window: 10m, disk: {}, size_hint: {memory_gb: 2}, memory_limit_gb: 3, allowed_machines: [lab], excluded_machines: [away], requirement_reasons: {host: synthetic}, require_target: true, logs: none, keep_on_failure: [err.txt]}",
		"pin_host":                "advanced: {pin: {host: lab, reason: fixture}}",
		"pin_device":              "advanced: {pin: {device: fixture, reason: fixture}}",
		"pin_target":              "advanced: {pin: {target: linux/amd64/cpu, reason: fixture}}",
		"pin_conflict":            "requirement_reasons: {host: ''}\nadvanced: {pin: {host: lab, reason: fixture}}",
		"advanced_conflict":       "logs: live\nadvanced: {logs: none}",
		"pipeline_empty":          "pipeline: {}",
		"pipeline":                "pipeline: {stages: [{name: one, queue_limit: 1, batch: {protocol: 1, max_items: 2, max_units: 3}, from: {in: other/out}, idle_timeout: 1s, job: {run: {command: [echo], memory_gb: 2}, diagnostics: {reports: [{path: log}]}, advanced: {checkpoint: local_files, worker_data: ephemeral, resumable: true, preemptible: true}}}], tasks: [{key: task, units: {one: 1}, deadline: 2030-01-01T03:04:05Z, inputs: [{stage: one, name: in, file: {sha256: fff, size_bytes: 1, executable: true}}]}]}",
		"pipeline_nested":         "pipeline: {stages: [{name: one, job: {pipeline: {stages: [{name: two, queue_limit: 1, job: {diagnostics: {reports: [{}]}}}]}}}]}",
		"pipeline_stage_mode":     "pipeline: {stages: [{name: one, job: {files: {tool: {executable: true}}}}]}",
		"pipeline_stage_inputs":   "pipeline: {stages: [{name: one, job: {inputs: {x: y}}}]}",
		"pipeline_stage_priority": "pipeline: {stages: [{name: one, job: {job_priority: urgent}}]}",
		"file_mode":               "files: {tool: {sha256: fff, size_bytes: 1, executable: true}}",
		"file_mode_false":         "files: {tool: {executable: false}}",
		"file_mode_null":          "files: {tool: {executable: null}}",
		"file_mode_merge":         "files: {tool: {<<: {executable: false}}}",
		"shared_file_mode":        "shared_inputs: {data: {manifest: {tool: {executable: true}}}}",
		"unknown":                 "unknown_option: true",
		"wire_only":               "prepare_source: true",
		"wire_run_only":           "run: {command: [echo], platform_tools: {cpu: [echo]}}",
		"null":                    "needs: null\nenvironment: null\nadvanced: null\ndiagnostics: null\nfiles: null\nrun: null\ninputs: null\noutputs: null\nresume_compatibility: null\npipeline: null",
		"empty":                   "needs: {}\nenvironment: {}\nadvanced: {}\ndiagnostics: {reports: []}\nkeep_on_failure: []\nfiles: {}\ninputs: {}\noutputs: {}\ntargets: []\nshared_inputs: {}\nmodel_snapshots: {}\nallowed_machines: []\nexcluded_machines: []\nargs: []",
		"adapter_fields":          "source: {directory: payload}\nchecks: {result: [echo, checked]}\nmemory_class: per_item\nversion: v1\npurpose: fixture\nnotes: fixture\npieces: [{key: one, args: [x], inputs: {data: payload/tool.txt}}]",
		"adapter_asset_mode":      "assets: {tool: {executable: true}}",
		"variant":                 "source: {directory: payload}\npurpose: fixture\noutputs: {result: results}\nassets: {tool: {sha256: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', size_bytes: 1}}\nvariants: [{target: {os: linux, arch: amd64, platform: cpu}, environments: {main: {manifest: system, backend: system, environment: tool, python: '3.12', lock_file: requirements.txt, binary: echo, build: [echo]}}, needs: {platform: cpu, tools: [echo]}, execution: {main: {command: [echo], environment: main}}, setup: [echo], checks: {result: [echo], qualification: [echo]}, baselines: {'extension:check': {input: sample, output: result, measure: exact, absolute: 1, relative: 0.5, native: tool, variation: test}}, quality: {result: {linux: {reference: sample, value: 1, reference_value: 2, margin_of_error: 0.01}}, optional: null}, references: {sample: {input_shape: shape, unit: rows, units: 1}}}]",
		"variant_wire_only":       "variants: [{environments: {main: {platform: cpu}}}]",
	}
	got := map[string]record{}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			// Each case freezes into an independent receipt directory.
			root := t.TempDir()
			t.Chdir(root)
			if err := os.Mkdir("payload", 0755); err != nil {
				t.Fatal(err)
			}
			write := func(name, content string) string {
				t.Helper()
				path := filepath.Join(root, name)
				if err := os.WriteFile(path, []byte(content), 0644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0644); err != nil {
					t.Fatal(err)
				}
				return path
			}
			write("payload/tool.txt", "synthetic fixture\n")
			write("requirements.txt", "example==1")
			if !strings.HasPrefix(body, "run:") && !strings.Contains(body, "\nrun:") && !strings.Contains(body, "variants:") && !strings.HasPrefix(body, "execution:") {
				body += "\nrun: {command: [echo, ok]}"
			}
			batch, err := Batch(write("batch.yml", body))
			if err == nil {
				wire, err := json.Marshal(batch.Spec)
				if err != nil {
					t.Fatal(err)
				}
				got["batch/"+name] = record{Key: batch.Spec.SubmissionKey, Wire: fmt.Sprintf("%x", sha256.Sum256(wire))}
			} else {
				got["batch/"+name] = record{}
			}
			if !strings.Contains(body, "source:") {
				body += "\nsource: {directory: payload}"
			}
			data := "project: fixture\nentries:\n  check:\n    " + strings.ReplaceAll(strings.TrimSpace(body), "\n", "\n    ")
			path := write("adapter.yml", data)
			check := "accepted"
			if err := Check(path, "check"); err != nil {
				check = "refused"
			}
			sub, release, err := LockEntry(t.Context(), path, "check", contract.Overrides{})
			if err != nil {
				got["adapter/"+name] = record{Check: check}
				t.Logf("entry refused: %v", err)
				return
			}
			defer release()
			wire, err := json.Marshal([]any{sub.Spec, sub.Extension})
			if err != nil {
				t.Fatal(err)
			}
			got["adapter/"+name] = record{Key: sub.Spec.SubmissionKey, Wire: fmt.Sprintf("%x", sha256.Sum256(wire)), Check: check}
		})
	}
	// Registration of a bundled extension has its own needs and file grammar.
	for name, fields := range map[string]string{
		"normal":             "needs: {cpu_cores: 2, memory_gb: 4, platform: {}}",
		"empty_platform":     "needs: {platform: {required: [], any: false}}",
		"shorthand_platform": "needs: {platform: cpu}",
		"gpu_coercion":       "needs: {gpu: {count: 0x1, devices: [123], shardable: 'yes'}}",
		"unknown_nested":     "needs: {gpu: {extra: true}}",
	} {
		// A mode is valid on a registered extension asset, even though an
		// adapter cannot request it in an authored asset reference.
		header := "name: fixture\nversion: v1\npurpose: fixture\nassets: {tool: {executable: true, size_bytes: 1, sha256: '" + strings.Repeat("a", 64) + "'}}"
		body := "\nvariants:\n  - target: {os: linux, arch: amd64, platform: cpu}\n    execution: {main: {command: [echo]}}\n    " + fields
		x, err := env.Register(contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(header + body)}})
		r := record{}
		if err == nil {
			wire, err := json.Marshal(x)
			if err != nil {
				t.Fatal(err)
			}
			r.Wire = fmt.Sprintf("%x", sha256.Sum256(wire))
		}
		got["bundle/"+name] = r
	}
	// Keep the most important comparison cases live even when recording.
	for _, name := range []string{"adapter/default", "adapter/report", "adapter/pipeline_empty",
		"adapter/pipeline", "adapter/variant", "adapter/execution", "adapter/io", "batch/pipeline", "bundle/normal"} {
		if got[name].Wire == "" {
			t.Errorf("%s must reach the submission boundary", name)
		}
	}
	data, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]record
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Errorf("got %d records, baseline has %d", len(got), len(want))
	}
	for name, actual := range got {
		if expected, exists := want[name]; !exists || actual != expected {
			t.Errorf("%s got %+v, main had %+v", name, actual, expected)
		}
	}
}
