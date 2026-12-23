package files

import "os"

// OpenMountedRoot pins an existing directory on a configured mount and
// returns the check to repeat before publishing there.
func OpenMountedRoot(path, mount string) (*os.Root, func() error, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, nil, err
	}
	check := func() error { return checkVolume(root, path, mount) }
	if err := check(); err != nil {
		root.Close()
		return nil, nil, err
	}
	return root, check, nil
}
