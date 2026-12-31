package author

import (
	"regexp"
	"strings"
)

// Scan shell words and operators without interpreting expansions. Quotes are
// part of a word, so an operator in a string cannot introduce an output.
const shellWordPart = `(?:[^ \t\r\n'"\x60\\;|&<>()]+|'[^']*'|"(?:[^"\\]|\\[\s\S])*"|\x60(?:[^\x60\\]|\\[\s\S])*\x60|\\[\s\S])`

var shellToken = regexp.MustCompile(`^(?:[ \t\r]+|\n|<<<|<<-|<<|&>>|&>|>>|>\||>&|<>|<&|[;|&<>()]|` + shellWordPart + `+|.)`)

type hereDocument struct {
	delimiter string
	tabs      bool
}

func (h hereDocument) end(text string, offset int) int {
	for offset < len(text) {
		line, _, newline := strings.Cut(text[offset:], "\n")
		offset += len(line)
		if newline {
			offset++
		}
		if h.tabs {
			line = strings.TrimLeft(line, "\t")
		}
		if line == h.delimiter {
			break
		}
	}
	return offset
}

var shellParts = regexp.MustCompile(shellWordPart)
var doubleQuoteEscapes = strings.NewReplacer(`\\`, `\`, `\"`, `"`, `\$`, `$`, "\\\x60", "\x60", "\\\n", "")

func hereDelimiter(word string) string {
	var out strings.Builder
	for _, part := range shellParts.FindAllString(word, -1) {
		switch part[0] {
		case '\'':
			out.WriteString(part[1 : len(part)-1])
		case '"':
			out.WriteString(doubleQuoteEscapes.Replace(part[1 : len(part)-1]))
		case '\\':
			if part != "\\\n" {
				out.WriteString(part[1:])
			}
		default:
			out.WriteString(part)
		}
	}
	return out.String()
}

// inlineOutputs identifies literal output operands and spans occupied by
// here documents, leaving path selection to the existing argument mapper.
func inlineOutputs(text string) (map[int]bool, [][2]int) {
	outputs := map[int]bool{}
	var bodies [][2]int
	var documents []hereDocument
	pending := ""
	head, tee := true, false
	for offset := 0; offset < len(text); {
		start := offset
		token := shellToken.FindString(text[offset:])
		offset += len(token)
		switch token[0] {
		case ' ', '\t', '\r':
			continue
		case '#':
			line := strings.IndexByte(text[start:], '\n')
			if line < 0 {
				return outputs, bodies
			}
			offset = start + line
			continue
		}
		switch token {
		case "\n":
			if len(documents) > 0 {
				body := offset
				for _, doc := range documents {
					offset = doc.end(text, offset)
				}
				bodies = append(bodies, [2]int{body, offset})
				documents = documents[:0]
			}
			head, tee, pending = true, false, ""
		case ";", "|", "&", "(", ")", "{", "}", "then", "do", "else", "elif":
			head, tee, pending = true, false, ""
		case ">", ">>", ">|", ">&", "&>", "&>>", "<>":
			pending = "output"
		case "<<", "<<-", "<<<", "<", "<&":
			pending = token
		case "\\\n":
			continue
		default:
			if pending == "<<" || pending == "<<-" {
				documents = append(documents, hereDocument{hereDelimiter(token), pending == "<<-"})
			}
			if pending == "output" || pending == "" && tee {
				if token[0] == '\'' || token[0] == '"' {
					start++
				}
				outputs[start] = true
			}
			if pending == "" && head {
				head, tee = false, token == "tee"
			}
			pending = ""
		}
	}
	return outputs, bodies
}
