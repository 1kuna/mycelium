package author

import (
	"os"
	"strings"
	"testing"
)

func TestPipelineExampleLowersForSubmit(t *testing.T) {
	const path = "../../docs/v7/pipelines.md"
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, tail, found := strings.Cut(string(body), "```yaml\n")
	example, _, closed := strings.Cut(tail, "\n```")
	if !found || !closed {
		t.Fatal("pipeline submission example is missing")
	}
	sub, err := decodeBatch([]byte(example), path)
	if err != nil {
		t.Fatal(err)
	}
	p := sub.Spec.Pipeline
	if sub.Spec.JobPriority != "low" || p == nil || len(p.Stages) != 2 || len(p.Tasks) != 1 || sub.Spec.SubmissionKey == "" {
		t.Fatalf("incorrect pipeline envelope: %+v", p)
	}
	decode, format := p.Stages[0], p.Stages[1]
	if decode.Job.Needs.Platform.Required[0] != "cuda" || decode.Job.Files["weights.bin"].SHA256 == "" ||
		decode.Batch.MaxItems != 4 || format.From["upstream.json"] != "decoded.json" ||
		p.Tasks[0].Inputs[0].File.SHA256 == "" {
		t.Fatalf("pipeline stage or item bindings did not lower: %+v", p)
	}
	stagePriority := strings.Replace(example, "job:\n", "job:\n        job_priority: urgent\n", 1)
	if _, err := decodeBatch([]byte(stagePriority), path); err == nil || !strings.Contains(err.Error(), "set job_priority on the pipeline") {
		t.Fatalf("ignored stage priority: %v", err)
	}
}
