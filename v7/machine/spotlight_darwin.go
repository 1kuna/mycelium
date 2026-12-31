package machine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const spotlightUndoPrefix = "Spotlight on "

type spotlightDisk struct {
	VolumeUUID string
	MountPoint string
}

func findSpotlightDisk(ctx context.Context, id string) (spotlightDisk, error) {
	var disk spotlightDisk
	plist, err := run(ctx, "/usr/sbin/diskutil", "info", "-plist", id)
	if err != nil {
		return disk, err
	}
	cmd := command(ctx, "/usr/bin/plutil", "-convert", "json", "-o", "-", "-")
	cmd.Stdin = strings.NewReader(plist)
	data, err := cmd.Output()
	if err != nil {
		return disk, err
	}
	if err := json.Unmarshal(data, &disk); err != nil {
		return disk, err
	}
	if disk.VolumeUUID == "" || disk.MountPoint == "" {
		return disk, errors.New("the worker's build volume has no mounted disk identity")
	}
	return disk, nil
}

func (m *mac) spotlightDisk(ctx context.Context) (spotlightDisk, error) {
	// The managed worker's state and environment cache use the same install
	// directory as its binary. Only change the volume that holds this data.
	var fs unix.Statfs_t
	if err := unix.Statfs(filepath.Dir(m.Binary), &fs); err != nil {
		return spotlightDisk{}, err
	}
	return findSpotlightDisk(ctx, unix.ByteSliceToString(fs.Mntonname[:]))
}

func spotlightSetting(ctx context.Context, mount string) (string, error) {
	out, err := run(ctx, "/usr/bin/mdutil", "-s", mount)
	if err != nil {
		return "", err
	}
	switch {
	case strings.Contains(out, "Indexing enabled."):
		return "on", nil
	case strings.Contains(out, "Indexing disabled."), strings.Contains(out, "Indexing and searching disabled."):
		return "off", nil
	default:
		return "", fmt.Errorf("could not determine Spotlight indexing for %q", mount)
	}
}

func (m *mac) checkSpotlight(ctx context.Context) error {
	disk, err := m.spotlightDisk(ctx)
	if err != nil {
		return err
	}
	setting, err := spotlightSetting(ctx, disk.MountPoint)
	if err == nil && setting == "on" {
		return errors.New("Spotlight indexes the worker's build volume")
	}
	return err
}

func (m *mac) repairSpotlight(ctx context.Context) error {
	disk, err := m.spotlightDisk(ctx)
	if err != nil {
		return err
	}
	before, err := spotlightSetting(ctx, disk.MountPoint)
	if err != nil || before == "off" {
		return err
	}
	return m.changeSetting(spotlightUndoPrefix+disk.VolumeUUID, before, func() error {
		return setSpotlight(ctx, disk.VolumeUUID, "off")
	})
}

func setSpotlight(ctx context.Context, uuid, want string) error {
	disk, err := findSpotlightDisk(ctx, uuid)
	if err != nil {
		return err
	}
	if disk.VolumeUUID != uuid {
		return errors.New("Spotlight volume identity changed")
	}
	current, err := spotlightSetting(ctx, disk.MountPoint)
	if err != nil || current == want {
		return err
	}
	if _, err := run(ctx, "/usr/bin/mdutil", "-i", want, disk.MountPoint); err != nil {
		return err
	}
	current, err = spotlightSetting(ctx, disk.MountPoint)
	if err == nil && current != want {
		return fmt.Errorf("macOS did not restore Spotlight indexing to %s", want)
	}
	return err
}
