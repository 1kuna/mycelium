package author

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
)

// trialCommands runs one command with each value in turn. {} marks where a
// value goes, and without it the value goes last. A value on its own may
// hold several arguments, such as "--seed 1 --rate 0.1".
func trialCommands(root string, command, values []string) [][]string {
	if !slices.ContainsFunc(command, func(arg string) bool { return strings.Contains(arg, "{}") }) {
		command = append(slices.Clone(command), "{}")
	}
	var out [][]string
	for _, value := range values {
		var trial []string
		for _, arg := range command {
			if arg != "{}" {
				trial = append(trial, strings.ReplaceAll(arg, "{}", value))
			} else if _, err := os.Stat(under(root, value)); err == nil {
				trial = append(trial, value)
			} else {
				trial = append(trial, strings.Fields(value)...)
			}
		}
		out = append(out, trial)
	}
	return out
}

var notKey = regexp.MustCompile(`[^a-z0-9._-]+`)

// trialPieces splits the commands into the arguments they share and one piece
// each for the rest, named after its value.
func trialPieces(commands [][]string, values []string) ([]piece, error) {
	shared := 0
	for ; ; shared++ {
		if slices.ContainsFunc(commands, func(c []string) bool { return len(c) <= shared || c[shared] != commands[0][shared] }) {
			break
		}
	}
	if shared == 0 {
		return nil, errors.New("trials must start the same program with different arguments")
	}
	var pieces []piece
	used := map[string]bool{}
	for i, command := range commands {
		key := strings.Trim(notKey.ReplaceAllString(strings.ToLower(values[i]), "-"), "._-")
		if key = strings.Trim(key[:min(48, len(key))], "._-"); key == "" {
			key = "trial"
		}
		for name, n := key, 2; used[key]; n++ {
			key = fmt.Sprintf("%s-%d", name, n)
		}
		used[key] = true
		pieces = append(pieces, piece{Key: key, Args: command[shared:]})
	}
	return pieces, nil
}
