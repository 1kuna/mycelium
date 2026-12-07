package myce

import (
	"bytes"
	"errors"
	"strconv"
)

// Releases through r6.77 wrote settled job records with a leading "$refs"
// table: each repeated value was kept once and written as {"$ref":N} where it
// occurred. Rows hold facts now and are written as ordinary job JSON; the
// reader still expands rows in the old form until history retention removes
// them. This is a SQLite form only; replies, status and the wire never carry it.
var (
	jobRecordRefsPrefix = []byte(`{"$refs":[`)
	jobRecordRefToken   = []byte(`{"$ref":`)
)

func skipJSONString(data []byte, i int) (int, bool) {
	if i >= len(data) || data[i] != '"' {
		return 0, false
	}
	for i++; i < len(data); i++ {
		switch data[i] {
		case '\\':
			i++
		case '"':
			return i + 1, true
		}
	}
	return 0, false
}

var errJobRecordRefs = errors.New("invalid shared job record reference")

// expandJobRecord returns ordinary job JSON. Records without the table are
// returned as the same slice, so ordinary rows pay only a prefix comparison.
func expandJobRecord(data []byte) ([]byte, error) {
	if !bytes.HasPrefix(data, jobRecordRefsPrefix) {
		return data, nil
	}
	var table [][]byte
	i := len(jobRecordRefsPrefix)
	if i < len(data) && data[i] == ']' {
		i++
	} else {
		for {
			end, ok := skipJSONValue(data, i)
			if !ok || end >= len(data) {
				return nil, errJobRecordRefs
			}
			table = append(table, data[i:end])
			i = end + 1
			if data[end] == ']' {
				break
			}
			if data[end] != ',' {
				return nil, errJobRecordRefs
			}
		}
	}
	if i < len(data) && data[i] == ',' {
		i++
	}
	expanded := make([][]byte, len(table))
	state := make([]byte, len(table)) // 0 unseen, 1 expanding, 2 done
	var expand func(out, segment []byte) ([]byte, error)
	resolve := func(index int) ([]byte, error) {
		if index < 0 || index >= len(table) || state[index] == 1 {
			return nil, errJobRecordRefs
		}
		if state[index] == 0 {
			state[index] = 1
			value, err := expand(nil, table[index])
			if err != nil {
				return nil, err
			}
			expanded[index], state[index] = value, 2
		}
		return expanded[index], nil
	}
	expand = func(out, segment []byte) ([]byte, error) {
		position := 0
		for j := 0; j < len(segment); j++ {
			switch segment[j] {
			case '"':
				end, ok := skipJSONString(segment, j)
				if !ok {
					return nil, errJobRecordRefs
				}
				j = end - 1
			case '{':
				if !bytes.HasPrefix(segment[j:], jobRecordRefToken) {
					continue
				}
				k := j + len(jobRecordRefToken)
				digits := k
				for k < len(segment) && segment[k] >= '0' && segment[k] <= '9' {
					k++
				}
				if k == digits || k >= len(segment) || segment[k] != '}' {
					return nil, errJobRecordRefs
				}
				index, err := strconv.Atoi(string(segment[digits:k]))
				if err != nil {
					return nil, errJobRecordRefs
				}
				value, err := resolve(index)
				if err != nil {
					return nil, err
				}
				out = append(append(out, segment[position:j]...), value...)
				position, j = k+1, k
			}
		}
		return append(out, segment[position:]...), nil
	}
	out := make([]byte, 0, 2*len(data))
	out = append(out, '{')
	return expand(out, data[i:])
}

func skipJSONValue(data []byte, i int) (int, bool) {
	depth := 0
	for ; i < len(data); i++ {
		switch data[i] {
		case '"':
			end, ok := skipJSONString(data, i)
			if !ok {
				return 0, false
			}
			i = end - 1
		case '{', '[':
			depth++
		case '}', ']':
			if depth == 0 {
				return i, true
			}
			depth--
		case ',':
			if depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}
