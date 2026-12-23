package follow

import "os"

// Command names the run that keeps a job able to move. Windows has no such lane.
const Command = "follow-run"

func Main([]string) int {
	os.Stderr.WriteString("moving jobs isn't available on Windows\n")
	return 125
}
