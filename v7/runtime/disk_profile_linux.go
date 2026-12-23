package runtime

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/v7/localfs"
)

// LogDiskProfiles describes the host prerequisites for proportional I/O.
func LogDiskProfiles(roots ...string) {
	qos, qosErr := os.ReadFile(filepath.Join(cgroupRoot, "io.cost.qos"))
	model, modelErr := os.ReadFile(filepath.Join(cgroupRoot, "io.cost.model"))
	if qosErr != nil || modelErr != nil {
		log.Printf("worker: cannot read io.cost profiles (QoS: %v, model: %v)", qosErr, modelErr)
		return
	}
	seen := map[string]bool{}
	for _, root := range roots {
		device, err := ioCostDevice(root)
		if err != nil {
			log.Printf("worker: cannot identify io.cost device for %s: %v", root, err)
			continue
		}
		if seen[device] {
			continue
		}
		seen[device] = true
		log.Printf("worker: io.cost device %s (storage at %s): %s", device, root, diskProfileStatus(device, string(qos), string(model)))
	}
}

func ioCostDevice(root string) (string, error) {
	id, err := localfs.Device(root)
	if err != nil {
		return "", err
	}
	device := fmt.Sprintf("%d:%d", unix.Major(id), unix.Minor(id))
	sys, err := filepath.EvalSymlinks(filepath.Join("/sys/dev/block", device))
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(filepath.Join(sys, "partition")); os.IsNotExist(err) {
		return device, nil
	} else if err != nil {
		return "", err
	}
	parent, err := os.ReadFile(filepath.Join(filepath.Dir(sys), "dev"))
	return strings.TrimSpace(string(parent)), err
}

func diskProfileStatus(device, qos, model string) string {
	qosFields := diskProfileFields(device, qos)
	if len(qosFields) == 0 {
		return "no io.cost QoS profile"
	}
	if qosFields["enable"] != "1" {
		return "io.cost disabled"
	}
	if diskProfileFields(device, model)["ctrl"] != "user" {
		return "io.cost enabled without a device-specific user model"
	}
	if qosFields["ctrl"] != "user" {
		return "io.cost enabled with a user model and automatic QoS"
	}
	return "io.cost enabled with a user model and user QoS"
}

func diskProfileFields(device, table string) map[string]string {
	fields := map[string]string{}
	for row := range strings.SplitSeq(table, "\n") {
		columns := strings.Fields(row)
		if len(columns) == 0 || columns[0] != device {
			continue
		}
		for _, column := range columns[1:] {
			if key, value, ok := strings.Cut(column, "="); ok {
				fields[key] = value
			}
		}
		break
	}
	return fields
}
