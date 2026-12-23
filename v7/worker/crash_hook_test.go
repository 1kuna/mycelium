package worker

import (
	"os"
	"path/filepath"
	"strings"
)

// OnRecordWrite calls before once a custody record's bytes are synced but not
// yet in place, for the crash test's worker process.
func OnRecordWrite(before func(path string)) {
	syncJournal = func(f *os.File) error {
		if err := f.Sync(); err != nil {
			return err
		}
		path := strings.TrimSuffix(f.Name(), ".tmp")
		if filepath.Base(filepath.Dir(path)) == "custody" && filepath.Ext(path) == ".json" {
			before(path)
		}
		return nil
	}
}
