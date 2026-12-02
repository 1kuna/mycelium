package authoring

import "testing"

// An adapter still carrying the retired native-registration fields keeps
// lowering for one release; its variant reference carries over (MY-69).
func TestAdapterRetiredNativeFieldsStillLower(t *testing.T) {
	a, err := DecodeAdapter([]byte(`schema: 1
project: fixture
default: work
entries:
  work:
    version: '1'
    purpose: retired field
    variants:
      - target: {os: linux, arch: amd64, platform: cpu}
        needs: {cpu_cores: 1, memory_gb: 1}
        execution: {main: {command: ['{extension}/run.sh']}}
        checks: {qualification: [echo, check], result: [true]}
        baselines:
          extension:work: {input: input, output: reference, measure: exact, native: fixture, variation: exact}
        quality:
          extension:work:
            score: {reference: corpus-v1-reference-v2, value: 10.125, reference_value: 10, margin_of_error: 0.125}
        references:
          extension:work: {input_shape: page, unit: pages, units: 1}
`))
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := SelectEntry(a, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Variants) != 1 || p.Work != "work" {
		t.Fatal("variant lost", p.Variants)
	}
	v := p.Variants[0]
	if v.Reference == nil || v.Reference.InputShape != "page" {
		t.Fatal("reference lost", v.Reference)
	}
	if got := v.Execution.Main.Command; len(got) < 1 || got[len(got)-1] != "{source}/run.sh" {
		t.Fatal("{extension} not rewritten to {source}", got)
	}
}
