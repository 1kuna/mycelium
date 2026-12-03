package myce

import (
	"context"
	"os"
)

// RunInstalledService opens local authority and dispatches the service runtime.
func RunInstalledService(path, custodian string, override []string, start func([]string) error) (serviceErr error) {
	if e := ProtectServiceCredentials(); e != nil {
		return e
	}
	c, e := ReadServiceConfig(path)
	if e != nil {
		return e
	}
	defer func() {
		if serviceErr != nil && custodian != "" {
			// Only a pre-snapshot failure can prove no payload began. Never
			// include config contents, paths or subprocess errors in the receipt.
			_ = RecordCustodianStartupFailure(c.State, custodian)
		}
	}()
	if c.LocalDisableReceipts {
		return ErrLegacyLocalDisableReceipts
	}
	if e = EnsureXPUHealthAccess(context.Background(), c, LocalMachineProbe().Command); e != nil {
		return e
	}
	if c.EnvironmentFile != "" {
		_, queue, err := ReadFleetEnvironment(c.EnvironmentFile)
		if err != nil {
			return err
		}
		if err = os.Setenv("MYCE_QUEUE", queue); err != nil {
			return err
		}
	}
	token, e := ReadServiceToken(c)
	if e != nil {
		return e
	}
	// Keep credentials out of argv. run/worker removes MYCE_TOKEN from jobs/builds.
	if c.Path != "" {
		if e = os.Setenv("PATH", c.Path); e != nil {
			return e
		}
	}
	if e = os.Setenv("MYCE_TOKEN", token); e != nil {
		return e
	}
	// New service units carry only the config path. The saved config is the
	// runtime authority, while the override path below keeps older units with
	// explicit argv working through managed takeover.
	args := c.ServiceArgs()
	if len(override) > 0 {
		args = append([]string(nil), override...)
	}
	args = append(args, "--service-config", c.Config)
	if custodian != "" {
		args = append(args, "--attempt-custodian", custodian)
	}
	return start(args)
}
