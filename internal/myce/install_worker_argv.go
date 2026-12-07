package myce

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"io"
	"slices"
	"strconv"
	"strings"
)

var retiredWorkerUnitFlags = []string{"host-memory-budget-gb", "host-memory-budget-measured", "memory-ceiling-slack-gb", "require-memory-ceilings", "model-listen", "model-advertise"}

// migrateWorkerUnitArgv imports settings that remain part of the worker
// configuration and drops settings removed by MY-63 or MY-69. The incumbent
// unit is the only source available when an older saved config omitted them.
func migrateWorkerUnitArgv(c ServiceConfig, unit []byte) (ServiceConfig, error) {
	var argv []string
	directive := "ExecStart"
	if c.Detection.OS == "darwin" {
		directive = "ProgramArguments"
		argv = launchdProgramArguments(unit)
	} else {
		argv = systemdWorkerArguments(unit)
	}
	refuse := func(names ...string) (ServiceConfig, error) {
		return c, errors.New("worker_unit_argv: reinstall would discard or cannot verify " + strings.Join(names, ", ") +
			"; preserve the incumbent unit and reconcile its settings with the saved config before reinstalling")
	}
	if len(argv) < 2 || argv[0] != c.Binary {
		return refuse(directive)
	}
	args := argv[1:]
	if args[0] == "service" {
		wrapper := flag.NewFlagSet("service", flag.ContinueOnError)
		wrapper.SetOutput(io.Discard)
		config := wrapper.String("config", "", "")
		if wrapper.Parse(args[1:]) != nil || *config != c.Config {
			return refuse("--config")
		}
		args = wrapper.Args()
		if len(args) == 0 {
			return c, nil
		}
	}
	if args[0] != "join" {
		return refuse(directive)
	}

	f := flag.NewFlagSet("join", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	var actual ServiceConfig
	BindServiceFlags(f, &actual)
	f.String("service-config", "", "")
	f.String("job-file-root", "", "")
	f.Var((*NativeRootPaths)(&actual.NativeReadRoots), "native-read-root", "")
	f.Var((*NativeRootPaths)(&actual.NativeExecuteRoots), "native-exec-root", "")
	deviceSettings := f.String("device-settings", "", "")
	// These runtime-only options have no saved equivalent. Recognize their
	// names so a refusal can identify them without exposing their values.
	for _, name := range []string{"attempt-custodian", "environments", "extension-root", "fake-memory-gb",
		"file-cache", "max-jobs", "model-copy-parallel", "model-idle", "model-wait", "models", "token"} {
		f.String(name, "", "")
	}
	f.Bool("shared-queue-proof", false, "")
	// Old units can still pass this now-ignored option.
	f.Bool("onboarding-benchmark", false, "")
	for _, name := range retiredWorkerUnitFlags {
		if f.Lookup(name) == nil {
			if name == "require-memory-ceilings" || name == "host-memory-budget-measured" {
				f.Bool(name, false, "")
			} else {
				f.String(name, "", "")
			}
		}
	}
	saved := c.ServiceFlagValues()
	saved["service-config"] = c.Config
	saved["job-file-root"] = c.NAS
	saved["native-read-root"] = (*NativeRootPaths)(&c.NativeReadRoots).String()
	saved["native-exec-root"] = (*NativeRootPaths)(&c.NativeExecuteRoots).String()
	if f.Parse(args[1:]) != nil || f.NArg() != 0 || slices.Contains(args[1:], "--") {
		return refuse(directive)
	}

	visited := map[string]bool{}
	f.Visit(func(v *flag.Flag) { visited[v.Name] = true })
	for name := range visited {
		switch name {
		case "reserve-cpu-cores":
			c.CPUReserveCores = actual.CPUReserveCores
		case "cpu-budget-cores":
			c.CPUBudgetCores = actual.CPUBudgetCores
		case "reserve-memory-gb":
			c.Detection.ReserveGB = actual.Detection.ReserveGB
		case "memory-gb", "memory-mode":
			// A fixed GPU memory budget or mode is a ceiling MY-63 replaced
			// with measured memory: the installer detects both again.
			c.Detection.MemoryGB, c.Detection.MemoryMode = 0, ""
		case "reserve-host-memory-gb":
			c.ReserveHostMemoryGB = actual.ReserveHostMemoryGB
		case "daily-use":
			c.DailyUse = actual.DailyUse
		case "laptop":
			c.Laptop = actual.Laptop
		case "desktop":
			c.Desktop = actual.Desktop
		case "host-memory-budget-gb", "host-memory-budget-measured":
			c.HostMemoryBudgetGB, c.HostMemoryBudgetMeasured = 0, false
		case "memory-ceiling-slack-gb":
			c.MemoryCeilingSlackGB = 0
		case "require-memory-ceilings":
			c.RequireMemoryCeilings = false
		}
	}

	// Retired settings are deliberately absent from the generated config. The
	// model endpoint was removed by MY-69, and fixed host ceilings were replaced
	// by measured free-memory admission by MY-63.
	saved = c.ServiceFlagValues()
	saved["service-config"] = c.Config
	saved["job-file-root"] = c.NAS
	saved["native-read-root"] = (*NativeRootPaths)(&c.NativeReadRoots).String()
	saved["native-exec-root"] = (*NativeRootPaths)(&c.NativeExecuteRoots).String()
	var differing []string
	f.Visit(func(v *flag.Flag) {
		switch v.Name {
		case "onboarding-benchmark":
			return
		case "device-settings":
			if *deviceSettings == "" {
				return // The runtime uses the saved devices.
			}
			var devices []DeviceInstall
			if json.Unmarshal([]byte(*deviceSettings), &devices) == nil && slices.Equal(devices, c.MachineDevices) {
				return
			}
		case "host-memory-budget-gb", "host-memory-budget-measured", "memory-ceiling-slack-gb", "require-memory-ceilings", "model-listen", "model-advertise", "memory-gb", "memory-mode":
			return
		case "reserve-cpu-cores", "cpu-budget-cores", "reserve-memory-gb", "reserve-host-memory-gb", "daily-use", "laptop", "desktop":
			return
		default:
			if expected, ok := saved[v.Name]; ok && v.Value.String() == expected {
				return
			}
		}
		differing = append(differing, "--"+v.Name)
	})
	if len(differing) > 0 {
		return refuse(differing...)
	}
	return c, nil
}

func mergeLegacyWorkerSettings(c, installed, legacy ServiceConfig) ServiceConfig {
	if c.CPUReserveCores == installed.CPUReserveCores {
		c.CPUReserveCores = legacy.CPUReserveCores
	}
	if c.CPUBudgetCores == installed.CPUBudgetCores {
		c.CPUBudgetCores = legacy.CPUBudgetCores
	}
	if c.Detection.ReserveGB == installed.Detection.ReserveGB {
		c.Detection.ReserveGB = legacy.Detection.ReserveGB
	}
	if c.ReserveHostMemoryGB == installed.ReserveHostMemoryGB {
		c.ReserveHostMemoryGB = legacy.ReserveHostMemoryGB
	}
	if c.DailyUse == installed.DailyUse {
		c.DailyUse = legacy.DailyUse
	}
	if c.Laptop == installed.Laptop {
		c.Laptop = legacy.Laptop
	}
	if c.Desktop == installed.Desktop {
		c.Desktop = legacy.Desktop
	}
	c.HostMemoryBudgetGB, c.HostMemoryBudgetMeasured = 0, false
	c.MemoryCeilingSlackGB = 0
	c.RequireMemoryCeilings = false
	return c
}

func systemdWorkerArguments(unit []byte) []string {
	var starts []string
	inService := false
	for _, line := range strings.Split(string(unit), "\n") {
		line = strings.TrimSpace(line)
		// A continued directive can change which lines systemd interprets.
		// The installer only emits single-line commands.
		if strings.HasSuffix(line, "\\") {
			return nil
		}
		if strings.HasPrefix(line, "[") {
			inService = line == "[Service]"
		}
		key, value, ok := strings.Cut(line, "=")
		if inService && ok && strings.TrimSpace(key) == "ExecStart" {
			value = strings.TrimSpace(value)
			if value == "" {
				starts = nil
			} else {
				starts = append(starts, value)
			}
		}
	}
	if len(starts) != 1 {
		return nil
	}
	return systemdExecStartWords(starts[0])
}

func launchdProgramArguments(unit []byte) []string {
	// Read the top-level dictionary in order so keys in nested dictionaries
	// cannot stand in for ProgramArguments.
	type item struct {
		XMLName xml.Name
		Text    string `xml:",chardata"`
		Items   []item `xml:",any"`
	}
	var plist item
	if xml.Unmarshal(unit, &plist) != nil || plist.XMLName.Local != "plist" ||
		len(plist.Items) != 1 || plist.Items[0].XMLName.Local != "dict" {
		return nil
	}
	items := plist.Items[0].Items
	if len(items)%2 != 0 {
		return nil
	}
	var argv []string
	for i := 0; i < len(items); i += 2 {
		key, value := items[i], items[i+1]
		if key.XMLName.Local != "key" || len(key.Items) != 0 || key.Text == "Program" {
			return nil
		}
		if key.Text != "ProgramArguments" {
			continue
		}
		if argv != nil || value.XMLName.Local != "array" || len(value.Items) == 0 {
			return nil
		}
		for _, arg := range value.Items {
			if arg.XMLName.Local != "string" || len(arg.Items) != 0 {
				return nil
			}
			argv = append(argv, arg.Text)
		}
	}
	return argv
}

func systemdExecStartWords(start string) []string {
	// Only ':' has the generated unit's ordinary execution semantics. Other
	// executable prefixes change identity, argv or error handling.
	literal := strings.HasPrefix(start, ":")
	start = strings.TrimPrefix(start, ":")
	words, err := installEnvironmentWords(start)
	if err != nil || len(words) < 2 {
		return nil
	}
	for i, word := range words {
		if !literal && strings.Contains(word, "$") {
			return nil // Environment expansion cannot prove equivalence.
		}
		withoutEscapes := strings.ReplaceAll(word, "%%", "")
		if strings.Contains(withoutEscapes, "%") {
			return nil // Unknown systemd specifier.
		}
		words[i] = strings.ReplaceAll(word, "%%", "%")
	}
	return words
}

// systemd Environment= is a whitespace-separated list with single/double quotes
// and C escapes, not shell expansion. Never include assignment values in errors.
func installEnvironmentWords(value string) ([]string, error) {
	var words []string
	for value = strings.TrimSpace(value); value != ""; value = strings.TrimSpace(value) {
		var word strings.Builder
		var quote byte
		for value != "" {
			ch := value[0]
			if quote == 0 && (ch == ' ' || ch == '\t') {
				break
			}
			if ch == '\'' || ch == '"' {
				if quote == 0 {
					quote = ch
					value = value[1:]
					continue
				}
				if quote == ch {
					quote = 0
					value = value[1:]
					continue
				}
			}
			if ch != '\\' {
				word.WriteByte(ch)
				value = value[1:]
				continue
			}
			if strings.HasPrefix(value, `\s`) {
				word.WriteByte(' ')
				value = value[2:]
				continue
			}
			decodeQuote := byte('"')
			if strings.HasPrefix(value, `\'`) {
				decodeQuote = '\''
			}
			r, _, rest, err := strconv.UnquoteChar(value, decodeQuote)
			if err != nil {
				return nil, errors.New("invalid unit environment quoting")
			}
			word.WriteRune(r)
			value = rest
		}
		if quote != 0 {
			return nil, errors.New("unterminated unit environment quoting")
		}
		words = append(words, word.String())
	}
	return words, nil
}
