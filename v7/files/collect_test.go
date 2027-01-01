package files

import (
	"maps"
	"net"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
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
		{"bare folder", func(d string) {
			writeFile(t, d+"/out/data.txt", []byte("input"))
			writeFile(t, d+"/out/nested/summary.txt", []byte("output"))
		}, map[string]string{"out": "results"}, []string{"out/nested/summary.txt"}, ""},
		{"bare empty after filtering inputs", func(d string) {
			writeFile(t, d+"/out/data.txt", []byte("input"))
		}, map[string]string{"out": "results"}, nil, "empty_folder"},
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
			if strings.HasPrefix(c.name, "bare ") {
				l.Inputs = contract.FileManifest{"out/data.txt": {}}
			}
			got, err := Collect(dir, l)
			if c.class != "" {
				if cause := causeCode(t, err); cause.Class != c.class || cause.Operation != "output_contract" || !strings.Contains(cause.Reason, strconv.Quote(slices.Collect(maps.Keys(c.outputs))[0])) {
					t.Fatalf("cause %+v, want %s naming the output", cause, c.class)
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

func TestCollectRequiresSlashForResidentTaskDirectory(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir+"/reports/summary.txt", []byte("summary"))
	_, err := Collect(dir, contract.Launch{Outputs: map[string]string{"reports": ""}, Pipeline: &contract.PipelineLaunch{}})
	cause := causeCode(t, err)
	if cause.Class != "not_regular" || !strings.Contains(cause.Reason, `"reports/"`) {
		t.Fatalf("directory output error should name the declaration to use: %+v", cause)
	}
}

// Ordinary jobs, on every machine: a glob passes over what is not a folder it
// can look into. None of these is a fault of the machine.
func TestAGlobPassesOverWhatIsNoFolder(t *testing.T) {
	outside := t.TempDir()
	for name, make := range map[string]func(w string) error{
		"a link that leads out": func(w string) error { return os.Symlink(outside, w+"/data") },
		"a link to itself":      func(w string) error { return os.Symlink("loop", w+"/loop") },
		"a socket": func(w string) error {
			wd, _ := os.Getwd()
			defer os.Chdir(wd)
			if err := os.Chdir(w); err != nil {
				return err
			}
			l, err := net.Listen("unix", "s")
			if err == nil {
				l.(*net.UnixListener).SetUnlinkOnClose(false)
				l.Close()
			}
			return err
		},
		"a closed folder": func(w string) error { return os.Mkdir(w+"/pgdata", 0) },
	} {
		t.Run(name, func(t *testing.T) {
			if name == "a closed folder" && os.Getuid() == 0 {
				t.Skip("root")
			}
			work := t.TempDir()
			writeFile(t, work+"/run1/metrics.json", []byte("{}"))
			if err := make(work); err != nil {
				t.Fatal(err)
			}
			got, err := Collect(work, contract.Launch{Outputs: map[string]string{"*/metrics.json": ""}})
			c, _ := CauseOf(err)
			if err != nil || !slices.Equal(got, []string{"run1/metrics.json"}) {
				t.Errorf("%v, %v; class %q code %q", got, err, c.Class, c.Code)
			}
		})
	}
}
