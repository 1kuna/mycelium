package installation

import (
	"fmt"
	"html"
	"path/filepath"
	"strconv"
	"strings"
)

func (s Service) Definition() string {
	var unit strings.Builder
	if s.OS == "darwin" {
		argv := []string{s.Binary, "service", "--config", s.Config}
		if s.Role == "queue" && s.OutputDeliveryRoot != "" {
			argv = append(append(argv, "--"), s.Args...)
		}
		unit.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n")
		fmt.Fprintf(&unit, "<plist version=\"1.0\"><dict><key>Label</key><string>local.mycelium.%s</string><key>ProgramArguments</key><array>", s.Role)
		for _, arg := range argv {
			fmt.Fprintf(&unit, "<string>%s</string>", html.EscapeString(arg))
		}
		logPath := html.EscapeString(filepath.Join(filepath.Dir(s.Config), "service.log"))
		fmt.Fprintf(&unit, "</array><key>RunAtLoad</key><true/><key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict><key>StandardOutPath</key><string>%s</string><key>StandardErrorPath</key><string>%s</string></dict></plist>\n", logPath, logPath)
		return unit.String()
	}

	fmt.Fprintf(&unit, "[Unit]\nDescription=Mycelium %s\nAfter=network-online.target\n\n[Service]\nExecStart=:%s service --config %s --", s.Role, quoteUnitArg(s.Binary), quoteUnitArg(s.Config))
	for _, arg := range s.Args {
		fmt.Fprintf(&unit, " %s", quoteUnitArg(arg))
	}
	unit.WriteByte('\n')
	// Relative service-subtree policy. Detached attempts use the jobs slice.
	if s.IOWeight != 0 {
		fmt.Fprintf(&unit, "IOAccounting=yes\nIOWeight=%d\n", s.IOWeight)
	}
	if s.EnvironmentFile != "" {
		fmt.Fprintf(&unit, "EnvironmentFile=%s\n", unitValue(s.EnvironmentFile))
	}
	if s.Role == "queue" {
		// Retained-state recovery can exceed systemd’s default start timeout.
		unit.WriteString("Type=notify\nNotifyAccess=main\nTimeoutStartSec=infinity\n")
		fmt.Fprintf(&unit, "PrivateDevices=%s\nNoNewPrivileges=%s\nNice=%d\nCPUQuota=%s\nMemoryMax=%s\nTasksMax=%s\nTimeoutStopSec=150\n",
			unitBool(s.PrivateDevices), unitBool(s.NoNewPrivileges), s.Nice, s.CPUQuota, s.MemoryMax, s.TasksMax)
	}
	if s.MemoryCeilings {
		unit.WriteString("RestartPreventExitStatus=78\n")
	}
	if s.Role == "worker" {
		// TERM goes to the worker first so it records the stop before systemd
		// kills remaining descendants at the end of the stop allowance.
		fmt.Fprintf(&unit, "EnvironmentFile=%s\nOOMScoreAdjust=0\nSlice=%s\n", unitValue(s.GPUFile), s.Slice)
		unit.WriteString("MemoryAccounting=yes\nOOMPolicy=continue\nDelegate=memory cpu\nKillMode=mixed\nSendSIGKILL=yes\nTimeoutStopSec=45s\n")
	}
	unit.WriteString("Restart=on-failure\nRestartSec=3\nUMask=0077\n\n[Install]\nWantedBy=default.target\n")
	return unit.String()
}

func quoteUnitArg(arg string) string {
	return strconv.Quote(strings.ReplaceAll(arg, "%", "%%"))
}

func unitValue(value string) string {
	return strings.NewReplacer("%", "%%", "\n", "\\x0a", "\r", "\\x0d").Replace(value)
}

func unitBool(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}
