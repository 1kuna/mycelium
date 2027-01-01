package machine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const spotlightUndoPrefix = "Spotlight on "

var errSpotlightVolumeAbsent = errors.New("the recorded Spotlight volume is not mounted")

type spotlightDisk struct {
	VolumeUUID   string
	MountPoint   string
	ErrorMessage string
}

func findSpotlightDisk(ctx context.Context, id string) (spotlightDisk, error) {
	var disk spotlightDisk
	plist, diskErr := run(ctx, "/usr/sbin/diskutil", "info", "-plist", id)
	cmd := command(ctx, "/usr/bin/plutil", "-convert", "json", "-o", "-", "-")
	cmd.Stdin = strings.NewReader(plist)
	data, err := cmd.Output()
	if err != nil {
		return disk, errors.Join(diskErr, err)
	}
	if err := json.Unmarshal(data, &disk); err != nil {
		return disk, errors.Join(diskErr, err)
	}
	if strings.HasPrefix(disk.ErrorMessage, "Could not find disk:") {
		return disk, errSpotlightVolumeAbsent
	}
	if diskErr != nil {
		return disk, diskErr
	}
	if disk.VolumeUUID == "" || disk.MountPoint == "" {
		return disk, errSpotlightVolumeAbsent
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
	return m.changeSetting(spotlightUndoPrefix+disk.VolumeUUID, before, "off", func() error {
		return setSpotlight(ctx, disk.VolumeUUID, "off")
	})
}

func spotlightMount(ctx context.Context, uuid string) (string, error) {
	disk, err := findSpotlightDisk(ctx, uuid)
	if err != nil {
		return "", err
	}
	if disk.VolumeUUID != uuid {
		return "", errSpotlightVolumeAbsent
	}
	return disk.MountPoint, nil
}

func setSpotlight(ctx context.Context, uuid, want string) error {
	mount, err := spotlightMount(ctx, uuid)
	if err != nil {
		return err
	}
	_, err = run(ctx, "/usr/bin/mdutil", "-i", want, mount)
	return err
}

func restoreSpotlight(ctx context.Context, key, uuid string, value undoValue, out io.Writer) error {
	setting := undoSetting{key, key, func() (string, error) {
		mount, err := spotlightMount(ctx, uuid)
		if err != nil {
			return "", err
		}
		return spotlightSetting(ctx, mount)
	}, func(want string) error { return setSpotlight(ctx, uuid, want) }}
	err := compareRestore(setting, value, out)
	if errors.Is(err, errSpotlightVolumeAbsent) {
		fmt.Fprintf(out, "Volume %s is unavailable and may still have Spotlight indexing off. If it returns, run sudo mdutil -i on with that volume's mount point.\n", uuid)
		return nil
	}
	return err
}
