package myce

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var localNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func localName(name string) bool { return localNamePattern.MatchString(name) && name != "MYCE_TOKEN" }

// Secrets are read only at launch, never attached to a job or a worker record.
// Errors deliberately omit filesystem errors, which can contain private paths.
func readLocalSecrets(root string, refs map[string]string, fleetToken string) (map[string]string, error) {
	out := map[string]string{}
	if len(refs) == 0 {
		return out, nil
	}
	unavailable := errors.New("local secret unavailable; check provisioning and mode 0600")
	if !privateLocalDirectory(root) {
		return nil, unavailable
	}
	for key, name := range refs {
		if !localName(name) {
			return nil, unavailable
		}
		path := filepath.Join(root, name)
		st, err := os.Lstat(path)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0600 {
			return nil, unavailable
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, unavailable
		}
		actual, err := f.Stat()
		if err != nil || (!os.SameFile(st, actual) || actual.Mode().Perm() != 0600) {
			f.Close()
			return nil, unavailable
		}
		data, err := io.ReadAll(io.LimitReader(f, (64<<10)+1))
		closeErr := f.Close()
		if err != nil || closeErr != nil || len(data) == 0 || len(data) > 64<<10 || strings.ContainsRune(string(data), 0) {
			return nil, unavailable
		}
		value := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
		token := os.Getenv("MYCE_TOKEN")
		if value == "" || (token != "" && strings.Contains(value, token) || fleetToken != "" && strings.Contains(value, fleetToken)) {
			return nil, unavailable
		}
		out[key] = value
	}
	return out, nil
}

func privateLocalDirectory(root string) bool {
	info, err := os.Lstat(root)
	return err == nil && info.IsDir() && info.Mode().Perm() == 0700
}
