package myce

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

// Adapt operator instructions sent by the previous release. Keep this at the
// consumer boundary so the queue's stored evidence and mixed-release API
// payloads retain their original wording.
var retiredStatusCommands = strings.NewReplacer(
	"run myce exclude remove ", "use the owner API to remove exclusion ",
	"myce exclude remove ", "remove the exclusion via the owner API for ",
	"myce resolve to check compatibility", "myce spec check --resolve FILE to check compatibility",
)

var retiredQuarantineAdvice = regexp.MustCompile("after repair clear it on the host with `myce device clear-quarantine [^`]+`, or reboot \\(a new boot clears it\\)")

// StatusAdvice renders queue advice with commands understood by this CLI.
func StatusAdvice(text string) string {
	text = retiredQuarantineAdvice.ReplaceAllString(text, "after repair, confirm work and cleanup have settled, then reboot the host")
	return retiredStatusCommands.Replace(text)
}

// AdviceWriter renders a CLI report in the requested format.
func AdviceWriter(out io.Writer, asJSON bool) io.Writer {
	if asJSON {
		return StatusJSONWriter{Writer: out}
	}
	return StatusTextWriter{Writer: out}
}

type StatusTextWriter struct{ io.Writer }

func (w StatusTextWriter) Write(p []byte) (int, error) {
	_, err := io.WriteString(w.Writer, StatusAdvice(string(p)))
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

// StatusJSONWriter adapts only advice fields. Snapshot and history JSON keep
// their original field order, number representations and unrecognized fields.
type StatusJSONWriter struct{ io.Writer }

func (w StatusJSONWriter) Write(p []byte) (int, error) {
	if err := w.writeJSON(bytes.NewReader(p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w StatusJSONWriter) writeJSON(src io.Reader) error {
	var pending bytes.Buffer
	out := bufio.NewWriter(w.Writer)
	decoder := json.NewDecoder(io.TeeReader(src, &pending))
	decoder.UseNumber()
	type container struct {
		kind json.Delim
		key  string
		skip bool
	}
	var stack []container
	var offset int64
	err := readJSONDocument(decoder, func(token json.Token) error {
		end := decoder.InputOffset()
		raw := pending.Next(int(end - offset))
		offset = end
		syntax := bytes.TrimLeft(raw, " \t\r\n,")
		var parent container
		if len(stack) > 0 {
			parent = stack[len(stack)-1]
		}
		switch token := token.(type) {
		case json.Delim:
			switch token {
			case '{', '[':
				// Specs may contain arbitrary author text, including maps
				// with keys named like queue advice fields.
				stack = append(stack, container{kind: token, key: parent.key, skip: parent.skip || parent.key == "spec"})
			case '}', ']':
				stack = stack[:len(stack)-1]
			}
		case string:
			switch {
			case parent.kind == '{' && syntax[0] == '"':
				stack[len(stack)-1].key = token
			case !parent.skip && statusAdviceField(parent.key):
				if rewritten := StatusAdvice(token); rewritten != token {
					quoted, _ := json.Marshal(rewritten)
					if _, err := out.Write(raw[:bytes.IndexByte(raw, '"')]); err != nil {
						return err
					}
					raw = quoted
				}
			}
		}
		if _, err := out.Write(raw); err != nil {
			return err
		}
		if pending.Len() == 0 {
			return out.Flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := pending.WriteTo(out); err != nil {
		return err
	}
	return out.Flush()
}

func statusAdviceField(key string) bool {
	switch key {
	case "next", "next_step", "action", "actions", "fix", "notes", "reason", "operator_findings", "fleet_upgrade", "findings":
		return true
	default:
		return false
	}
}
