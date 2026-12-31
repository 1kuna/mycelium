package env

import (
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const metalMounts = "/private/var/run/com.apple.security.cryptexd/mnt"

var xcodeBuildTrain = regexp.MustCompile(`^([0-9]+)([A-Z])([0-9]+)[a-z]*$`)

type metalToolchain struct {
	compiler string
	id       string // empty for the compiler bundled with older Xcodes
	search   string
}

// Apple encodes the Xcode build train (e.g. 17E) in the Metal cryptex version
// (e.g. v17.5). Build numbers can differ within that train. Rediscover the
// mount each time, because cryptexd changes its suffix when mounting it.
func findMetalToolchain(developer, mounts string) metalToolchain {
	if !filepath.IsAbs(developer) {
		return metalToolchain{}
	}
	if filepath.Ext(developer) == ".app" {
		developer = filepath.Join(developer, "Contents/Developer")
	}
	developer, err := filepath.EvalSymlinks(developer)
	if err != nil {
		return metalToolchain{}
	}
	train := xcodeBuildTrain.FindStringSubmatch(plistValue(filepath.Join(developer, "../version.plist"), "ProductBuildVersion"))
	if train == nil {
		return metalToolchain{}
	}
	major, err := strconv.Atoi(train[1])
	if err != nil {
		return metalToolchain{}
	}
	if major < 17 {
		path, _ := exec.LookPath(filepath.Join(developer, "Toolchains/XcodeDefault.xctoolchain/usr/bin/metal"))
		return metalToolchain{compiler: path}
	}
	minor := int(train[2][0]-'A') + 1
	prefix := "com.apple.MobileAsset.MetalToolchain-v" + strconv.Itoa(major) + "." + strconv.Itoa(minor) + "."
	bundles, _ := filepath.Glob(filepath.Join(mounts, prefix+"*/Metal.xctoolchain"))
	var found metalToolchain
	var best [3]int
	for _, bundle := range bundles {
		dir := filepath.Dir(bundle)
		version := strings.SplitN(strings.TrimPrefix(filepath.Base(dir), prefix), ".", 3)
		if len(version) != 3 {
			continue
		}
		build, buildErr := strconv.Atoi(version[0])
		revision, revisionErr := strconv.Atoi(version[1])
		if buildErr != nil || revisionErr != nil {
			continue
		}
		// Prefer the matching build number, then the newest mounted asset
		// in the train. macOS can keep earlier assets mounted after an update.
		rank := [3]int{0, build, revision}
		if version[0] == train[3] {
			rank[0] = 1
		}
		if found.compiler != "" && slices.Compare(rank[:], best[:]) <= 0 {
			continue
		}
		path, err := exec.LookPath(filepath.Join(bundle, "usr/bin/metal"))
		if err != nil {
			continue
		}
		id := plistValue(filepath.Join(bundle, "ToolchainInfo.plist"), "Identifier")
		if !strings.HasPrefix(id, "com.apple.dt.toolchain.Metal.") {
			continue
		}
		found = metalToolchain{compiler: path, id: id, search: dir}
		best = rank
	}
	return found
}

func plistValue(file, key string) string {
	out, err := exec.Command("/usr/bin/plutil", "-extract", key, "raw", "-o", "-", file).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}
