package files

import (
	"os"
	"reflect"
	"testing"

	"mycelium/v7/contract"
)

func TestCollectOutputContract(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(dir string)
		outputs map[string]string
		want    []string
		class   string
	}{
		{"file", func(d string) { writeFile(t, d+"/score.json", []byte("1")) }, map[string]string{"score.json": "results"}, []string{"score.json"}, ""},
		{"folder", func(d string) {
			writeFile(t, d+"/plots/a.png", []byte("a"))
			writeFile(t, d+"/plots/deep/b.png", []byte("b"))
		}, map[string]string{"plots/": ""}, []string{"plots/a.png", "plots/deep/b.png"}, ""},
		{"glob with folder match", func(d string) {
			writeFile(t, d+"/logs/run.txt", []byte("r"))
			writeFile(t, d+"/logs/other.csv", []byte("o"))
			writeFile(t, d+"/logs/txt.d/x.txt", []byte("x"))
		}, map[string]string{"logs/*.txt": "", "logs/*.d": ""}, []string{"logs/run.txt", "logs/txt.d/x.txt"}, ""},
		{"inputs and worker files are not outputs", func(d string) {
			writeFile(t, d+"/data.csv", []byte("input"))
			writeFile(t, d+"/made.csv", []byte("output"))
			writeFile(t, d+"/.myce-inputs.json", []byte(`["made.csv"]`))
		}, map[string]string{"*": ""}, []string{"made.csv"}, ""},
		{"missing file", func(string) {}, map[string]string{"absent.json": ""}, nil, "missing"},
		{"symlink file", func(d string) {
			writeFile(t, d+"/real", []byte("r"))
			os.Symlink("real", d+"/link")
		}, map[string]string{"link": ""}, nil, "symlink"},
		{"symlink in folder", func(d string) {
			writeFile(t, d+"/out/real", []byte("r"))
			os.Symlink("real", d+"/out/link")
		}, map[string]string{"out/": ""}, nil, "symlink"},
		{"empty folder", func(d string) { os.MkdirAll(d+"/out/sub", 0o755) }, map[string]string{"out/": ""}, nil, "empty_folder"},
		{"unmatched glob", func(d string) { writeFile(t, d+"/a.txt", []byte("a")) }, map[string]string{"*.json": ""}, nil, "unmatched_glob"},
		{"escaping name", func(string) {}, map[string]string{"../x": ""}, nil, "invalid_name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			c.setup(dir)
			l := contract.Launch{Outputs: c.outputs}
			if c.name == "inputs and worker files are not outputs" {
				l.Inputs = contract.FileManifest{"data.csv": {}}
			}
			got, err := Collect(dir, l)
			if c.class != "" {
				if cause := causeCode(t, err); cause.Class != c.class || cause.Operation != "output_contract" {
					t.Fatalf("cause %+v, want %s", cause, c.class)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
		})
	}
}
