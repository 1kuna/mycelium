package env

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestMetalToolchainTracksSharedMount(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	developer := filepath.Join(root, "Xcode.app/Contents/Developer")
	mounts := filepath.Join(root, "mnt")
	write := func(path, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0755); err != nil {
			t.Fatal(err)
		}
	}
	plist := func(key, value string) string {
		return "<plist version=\"1.0\"><dict><key>" + key + "</key><string>" + value + "</string></dict></plist>"
	}
	const id = "com.apple.dt.toolchain.Metal.32000.1"
	mount := func(version string) string {
		bundle := filepath.Join(mounts, "com.apple.MobileAsset.MetalToolchain-v"+version, "Metal.xctoolchain")
		write(filepath.Join(bundle, "ToolchainInfo.plist"), plist("Identifier", id))
		path := filepath.Join(bundle, "usr/bin/metal")
		write(path, "compiler")
		return path
	}
	write(filepath.Join(developer, "usr/bin/xcodebuild"), "tool")
	version := filepath.Join(developer, "../version.plist")
	write(version, plist("ProductBuildVersion", "27C48a"))
	mount("27.2.47.0.other")
	lookups := 0
	probe := ToolProbe{
		developer: func() string { return developer },
		metal: func(dir string) metalToolchain {
			lookups++
			return findMetalToolchain(dir, mounts)
		},
	}
	tools := ToolCheck{Names: []string{"metal"}}
	if got := probe.Versions(t.Context(), tools); len(got) != 0 {
		t.Fatalf("advertised Metal for a different Xcode train: %v", got)
	}
	path := mount("27.3.47.0.before")
	first := probe.Versions(t.Context(), tools)["metal"]
	job := map[string]string{"PATH": "/usr/bin", "EXTERNAL_TOOLCHAINS_DIR": "/other"}
	activation := probe.Activate(job, tools.Names)
	mountDir := filepath.Join(mounts, "com.apple.MobileAsset.MetalToolchain-v27.3.47.0.before")
	want := map[string]string{
		"PATH":                    "/usr/bin:" + filepath.Dir(path),
		"DEVELOPER_DIR":           developer,
		"EXTERNAL_TOOLCHAINS_DIR": "/other:" + mountDir,
		"TOOLCHAINS":              id,
		"MYCE_METAL_COMPILER":     path,
		"MYCE_METAL_TOOLCHAIN":    id,
	}
	if first == "" || !reflect.DeepEqual(job, want) {
		t.Fatalf("advertised revision %q, activated %v, want %v", first, job, want)
	}
	if activation.MetalUnavailable() {
		t.Fatalf("did not select the available default Metal compiler: %+v", activation)
	}
	for _, choice := range []string{id, "XcodeDefault"} {
		explicit := map[string]string{"DEVELOPER_DIR": filepath.Join(developer, "../.."), "TOOLCHAINS": choice}
		if active := probe.Activate(explicit, tools.Names); active.MetalUnavailable() ||
			explicit["TOOLCHAINS"] != choice || explicit["MYCE_METAL_COMPILER"] != path ||
			explicit["MYCE_METAL_TOOLCHAIN"] != id || explicit["EXTERNAL_TOOLCHAINS_DIR"] != mountDir {
			t.Fatalf("explicit TOOLCHAINS=%q: %v, %+v", choice, explicit, active)
		}
	}
	alternate := filepath.Join(root, "Alternate.app/Contents/Developer")
	write(filepath.Join(alternate, "usr/bin/xcodebuild"), "tool")
	explicit := map[string]string{"DEVELOPER_DIR": alternate, "TOOLCHAINS": id, "PATH": "/usr/bin"}
	beforeAlternate := lookups
	if active := probe.Activate(explicit, tools.Names); active.MetalUnavailable() ||
		lookups != beforeAlternate || !reflect.DeepEqual(explicit, map[string]string{
		"DEVELOPER_DIR": alternate, "TOOLCHAINS": id, "PATH": "/usr/bin",
	}) {
		t.Fatalf("alternate Xcode activation changed the job: %v, %+v", explicit, active)
	}
	before := lookups
	verify := ToolCheck{Names: tools.Names, Verify: true}
	if got := probe.Versions(t.Context(), verify.WithActivation(&activation))["metal"]; got != first {
		t.Fatalf("verified activation revision %q, want %q", got, first)
	}
	if conflict := probe.PathConflict(job["PATH"], tools.Names, &activation); conflict != "" {
		t.Fatalf("verified path conflict: %s", conflict)
	}
	if lookups != before {
		t.Fatalf("verified activation looked up Metal again: %d -> %d", before, lookups)
	}
	if err := os.Rename(mountDir, filepath.Join(mounts, "com.apple.MobileAsset.MetalToolchain-v27.3.47.0.after")); err != nil {
		t.Fatal(err)
	}
	if !activation.MetalUnavailable() {
		t.Fatal("still allowed to start with the unmounted compiler")
	}
	if second := probe.Versions(t.Context(), tools)["metal"]; second == "" || second == first {
		t.Fatalf("remount revision: %q -> %q", first, second)
	}
	updated := mount("27.3.48.1.updated")
	mount("27.3.49.0.other")
	if got := probe.metal(developer).compiler; got != updated {
		t.Fatalf("updated compiler: %s, want %s", got, updated)
	}
	write(version, plist("ProductBuildVersion", "16F6"))
	bundled := filepath.Join(developer, "Toolchains/XcodeDefault.xctoolchain/usr/bin/metal")
	write(bundled, "bundled compiler")
	if got := probe.metal(developer); got != (metalToolchain{compiler: bundled}) {
		t.Fatalf("older Xcode compiler: %v", got)
	}
}

// Every Mac has /usr/bin/xcodebuild. Only one with a full Xcode can run it,
// also while the Command Line Tools stay the machine's choice.
func TestXcodeLauncherNeedsXcode(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	commandLine, xcode := filepath.Join(root, "CommandLineTools"), filepath.Join(root, "Xcode.app/Contents/Developer")
	probe := ToolProbe{developer: func() string { return xcodeDeveloper(commandLine, xcode) }}
	tools := ToolCheck{Names: []string{"xcodebuild", "xcrun"}}
	job := map[string]string{}
	probe.Activate(job, tools.Names)
	found := probe.Versions(t.Context(), tools)
	if _, ok := found["xcodebuild"]; ok || found["xcrun"] == "" || len(job) != 0 {
		t.Fatalf("without Xcode: found %v, job %v", found, job)
	}
	for _, dir := range []string{commandLine, filepath.Join(xcode, "usr/bin")} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	version := func(number string) string {
		t.Helper()
		for file, data := range map[string]string{"usr/bin/xcodebuild": "tool", "../version.plist": number} {
			if err := os.WriteFile(filepath.Join(xcode, file), []byte(data), 0755); err != nil {
				t.Fatal(err)
			}
		}
		return probe.Versions(t.Context(), tools)["xcodebuild"]
	}
	first, second := version("27.3"), version("27.10")
	if first == "" || second == "" || first == second {
		t.Fatalf("Xcode update: %q -> %q", first, second)
	}
	probe.Activate(job, tools.Names)
	if job["DEVELOPER_DIR"] != xcode || probe.PathConflict("/usr/bin", tools.Names, nil) != "" {
		t.Fatalf("job doesn't use the Xcode found: %v", job)
	}
	job["DEVELOPER_DIR"] = "/chosen"
	if probe.Activate(job, tools.Names); job["DEVELOPER_DIR"] != "/chosen" {
		t.Fatal("replaced the job's own choice")
	}
}
