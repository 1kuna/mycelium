package follow

import "os"

// Command names the run that keeps one job's guest. Windows has none.
const Command = "follow-run"

func Main([]string) int {
	os.Stderr.WriteString("Linux guests aren't available on Windows\n")
	return 125
}
