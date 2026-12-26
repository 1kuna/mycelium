package anygpu

import (
	"bytes"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"maps"
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Verdict is what a comparison shows. Unproven is not a pass: the form stays
// a trial, and nothing it makes is delivered.
type Verdict string

const (
	Same       Verdict = "same"
	NeedsNoise Verdict = "needs_noise" // not equal: only another noise run can tell how close is close enough
	Unproven   Verdict = "unproven"
	Differs    Verdict = "differs"
)

// NoiseFactor is how far past the program's own movement an answer may be.
// Two independent runs that each move by n differ by about 1.4n on average,
// and by more than 3n in well under one in a hundred.
const NoiseFactor = 3

// An answer whose numbers differ gets at least leastNoise noise runs and at
// most NoiseRuns, judged by what they move it by together. One run moves a
// single number by next to nothing, or by far too much, often enough to refuse
// a right answer or pass a wrong one by chance.
const (
	leastNoise = 3
	NoiseRuns  = 5
)

// chaotic is a relative movement too large for agreement to mean anything: a
// program that moves this much by itself could hide an error of a few percent.
const chaotic = 0.01

// maxNumeric bounds the files read into memory. Larger ones must be equal.
const maxNumeric = 256 << 20

// Files opens one run's outputs by name.
type Files map[string]func() (io.ReadCloser, error)

// Compare judges candidate against the known-good reference. Each of noise is
// a further run of the candidate with rounding-sized noise of its own, which
// together measure how much the program's own answer moves. An answer further
// off than they explain NeedsNoise until there are NoiseRuns of them.
func Compare(reference, candidate Files, noise ...Files) (Verdict, string, error) {
	if len(reference) == 0 {
		return Unproven, "the job leaves no output files to compare", nil
	}
	if missing := difference(reference, candidate); missing != "" {
		return Differs, "output files differ: " + missing, nil
	}
	verdict, why := Same, ""
	masks := map[string]*series{}
	for _, name := range slices.Sorted(maps.Keys(reference)) {
		runs := make([]opener, len(noise))
		for i, n := range noise {
			if runs[i] = n[name]; runs[i] == nil {
				return Unproven, "rounding noise alone changes which files it leaves", nil
			}
		}
		v, reason, err := compareFile(name, reference[name], candidate[name], runs, masks)
		if err != nil {
			return "", "", fmt.Errorf("compare %s: %w", name, err)
		}
		if v == Differs {
			return v, name + ": " + reason, nil
		}
		// One file that can't be judged settles it, noise run or not.
		if v == Unproven && verdict != Unproven || v == NeedsNoise && verdict == Same {
			verdict, why = v, name+": "+reason
		}
	}
	for _, name := range slices.Sorted(maps.Keys(masks)) {
		if v, reason := masks[name].judge(len(noise)); v == Differs {
			return v, name + ": " + reason, nil
		} else if v == Unproven && verdict != Unproven || v == NeedsNoise && verdict == Same {
			verdict, why = v, name+": "+reason
		}
	}
	return verdict, why, nil
}

// series is a numbered set of masks. A mask has two levels, so it changes by
// whole pixels that flip: a few in millions, too rare in any one file to
// measure. The set together says how often noise alone flips one.
type series struct {
	off, own gap
	files    map[string]gap // each file's difference
	widest   float64        // the largest share of one mask that noise flipped
}

func (s *series) judge(runs int) (Verdict, string) {
	if runs < leastNoise && s.off.share() <= NoiseFactor*chaotic {
		return NeedsNoise, "the masks differ"
	}
	if own := s.own.share(); own >= chaotic {
		return Unproven, fmt.Sprintf("%.2g of the masks flips from rounding noise alone", own)
	}
	if off, own := s.off.share(), s.own.share(); off > NoiseFactor*own {
		return tooFar(off, runs), fmt.Sprintf("%.2g of the masks is different; rounding noise flips %.2g", off, own)
	}
	for _, name := range slices.Sorted(maps.Keys(s.files)) {
		if off := s.files[name].share(); off > NoiseFactor*s.widest {
			return tooFar(off, runs), fmt.Sprintf("%.2g of %s is different; rounding noise flips at most %.2g of any", off, name, s.widest)
		}
	}
	return Same, ""
}

// tooFar is the verdict on an answer off by more than runs noise runs explain:
// another run, unless there were enough or no movement that still counts
// could explain it.
func tooFar(off float64, runs int) Verdict {
	if runs >= NoiseRuns || off > NoiseFactor*chaotic {
		return Differs
	}
	return NeedsNoise
}

var number = regexp.MustCompile(`[0-9]+`)

func difference(a, b Files) string {
	var out []string
	for name := range a {
		if b[name] == nil {
			out = append(out, name+" is missing")
		}
	}
	for name := range b {
		if a[name] == nil {
			out = append(out, name+" is extra")
		}
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

// enough is how much an answer has to say before matching it means anything:
// four figures of measured numbers, or forty characters of its own words.
// {"done":true}, an empty file or silence would match whatever the GPU did.
const enough = 40

// TooLittle reports whether outputs, even if equal, would show nothing.
func TooLittle(reference Files) (bool, error) {
	said := 0
	for _, name := range slices.Sorted(maps.Keys(reference)) {
		b, whole, err := read(reference[name])
		if err != nil {
			return false, fmt.Errorf("read %s: %w", name, err)
		}
		c, ok := parse(name, b)
		if !ok || !whole {
			said += varied(b) * enough / 4
		} else {
			said += c.says()
		}
		if said >= enough {
			return false, nil
		}
	}
	return true, nil
}

// varied counts different values, up to four.
func varied[T comparable](xs []T) int {
	seen := map[T]bool{}
	for _, x := range xs {
		if seen[x] = true; len(seen) == 4 {
			break
		}
	}
	return len(seen)
}

func (c content) says() int {
	said := c.said
	for _, vs := range c.values {
		if len(vs) >= 64 && varied(vs) > 1 {
			return enough
		}
		seen := map[float64]bool{}
		for _, v := range vs {
			if seen[v] || math.IsNaN(v) || math.IsInf(v, 0) {
				continue
			}
			seen[v] = true
			figures, _, _ := strings.Cut(strconv.FormatFloat(math.Abs(v), 'e', -1, 64), "e")
			said += enough / 4 * len(strings.Trim(strings.ReplaceAll(figures, ".", ""), "0"))
			if said >= enough {
				return said
			}
		}
	}
	return said
}

type opener = func() (io.ReadCloser, error)

func read(open opener) ([]byte, bool, error) {
	f, err := open()
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxNumeric+1))
	return b, len(b) <= maxNumeric, err
}

func compareFile(name string, reference, candidate opener, noise []opener, masks map[string]*series) (Verdict, string, error) {
	r, whole, err := read(reference)
	if err != nil {
		return "", "", err
	}
	c, _, err := read(candidate)
	if err != nil {
		return "", "", err
	}
	if !whole {
		return Unproven, "too large to compare by value", nil
	}
	equal := bytes.Equal(r, c)
	if equal && (len(noise) == 0 || !picture(name)) {
		return Same, "", nil
	}
	want, ok := parse(name, r)
	if equal && !(ok && want.mask) {
		return Same, "", nil
	}
	if !ok {
		return Unproven, "not a kind of file whose values can be compared", nil
	}
	got, ok := parse(name, c)
	if !ok {
		return Differs, "unreadable", nil
	}
	var moved []content
	still, masked := true, want.mask && got.mask && len(noise) > 0
	for _, open := range noise {
		n, _, err := read(open)
		if err != nil {
			return "", "", err
		}
		v, ok := parse(name, n)
		still, masked = still && ok && got.sameShape(v), masked && v.mask
		moved = append(moved, v)
	}
	if !still {
		return Unproven, "rounding noise alone changes the words or the layout of the answer", nil
	}
	if masked && want.sameShape(got) {
		key := number.ReplaceAllString(name, "#")
		s := masks[key]
		if s == nil {
			s = &series{files: map[string]gap{}}
			masks[key] = s
		}
		off := maskDistance(want.values[pixels], got.values[pixels])
		s.files[name], s.off = off, s.off.add(off)
		for _, m := range moved {
			own := maskDistance(got.values[pixels], m.values[pixels])
			s.own, s.widest = s.own.add(own), max(s.widest, own.share())
		}
		return Same, "", nil
	}
	if !want.sameShape(got) {
		if len(noise) == 0 {
			return NeedsNoise, "the words or the layout differ", nil
		}
		return Differs, "the words or the layout differ, and rounding noise does not change them", nil
	}
	verdict, why := Same, ""
	for _, key := range slices.Sorted(maps.Keys(want.values)) {
		d, changed := distance(want.values[key], got.values[key])
		if !changed {
			continue
		}
		if len(moved) == 0 || len(moved) < leastNoise && max(d.rms, d.most) <= NoiseFactor*chaotic {
			if verdict == Same {
				verdict, why = NeedsNoise, "the numbers differ"
			}
			continue
		}
		var own gap // over the runs, as the root of the mean square
		var runs [][]float64
		for _, m := range moved {
			g, _ := distance(got.values[key], m.values[key])
			own.rms, own.most = own.rms+g.rms*g.rms, own.most+g.most*g.most
			runs = append(runs, m.values[key])
		}
		own.rms, own.most = math.Sqrt(own.rms/float64(len(moved))), math.Sqrt(own.most/float64(len(moved)))
		v, reason := Same, ""
		switch {
		case max(own.rms, own.most) >= chaotic:
			v, reason = Unproven, fmt.Sprintf("%s moves by %.2g of its size from rounding noise alone", key, max(own.rms, own.most))
		case d.rms > NoiseFactor*own.rms || d.most > NoiseFactor*own.most:
			v, reason = tooFar(max(d.rms, d.most), len(moved)), fmt.Sprintf("%s is off by %.2g of its size; rounding noise moves it by %.2g", key, d.rms, own.rms)
		default:
			if small := smallOnes(want.values[key], got.values[key], runs, own.rms); small != "" {
				v, reason = tooFar(0, len(moved)), key+" "+small
			}
		}
		if v == Differs {
			return v, reason, nil
		}
		if v == Unproven && verdict != Unproven || v == NeedsNoise && verdict == Same {
			verdict, why = v, reason
		}
	}
	return verdict, why, nil
}

// smallOnes judges the values of each size apart, a factor of ten at a time,
// so that a large one can't hide an error in a small one listed beside it.
// Each size is held to what noise moved there, and at least the share by
// which noise moved the whole group. It returns what is wrong, or "".
func smallOnes(want, got []float64, moved [][]float64, share float64) string {
	type size struct {
		n              int
		unit           float64
		off, own, size float64 // squares
	}
	sizes := map[int]*size{}
	for i, x := range want {
		if x == 0 || math.IsNaN(x) || math.IsInf(x, 0) {
			continue // the whole group's rule holds for these
		}
		at := int(math.Floor(math.Log10(math.Abs(x))))
		s := sizes[at]
		if s == nil {
			s = &size{unit: math.Abs(x)}
			sizes[at] = s
		}
		off := scaledDifference(x, got[i], s.unit)
		x /= s.unit
		s.n, s.off, s.size = s.n+1, s.off+off*off, s.size+x*x
		for _, m := range moved {
			own := scaledDifference(got[i], m[i], s.unit)
			s.own += own * own / float64(len(moved))
		}
	}
	if len(sizes) < 2 {
		return ""
	}
	step := printed(want, got)
	for _, at := range slices.Sorted(maps.Keys(sizes)) {
		s := sizes[at]
		allowed := NoiseFactor * max(math.Sqrt(s.own), share*math.Sqrt(s.size))
		allowed = max(allowed, min(step/s.unit*math.Sqrt(float64(s.n)), chaotic*math.Sqrt(s.size)))
		if off := math.Sqrt(s.off); off > allowed {
			return fmt.Sprintf("is off by %.2g of its size in values near 1e%d; %.2g is what noise explains", off/math.Sqrt(s.size), at, allowed/math.Sqrt(s.size))
		}
	}
	return ""
}

// printed is the last place short lists of numbers were rounded to, 1 for
// counts. One step there can be an answer that did not move at all.
func printed(lists ...[]float64) float64 {
	places := 0
	for _, list := range lists {
		if len(list) > 10000 {
			return 0
		}
		for _, v := range list {
			_, decimals, _ := strings.Cut(strconv.FormatFloat(v, 'f', -1, 64), ".")
			places = max(places, len(decimals))
		}
	}
	return math.Pow10(-places)
}

// content is a file as fixed text plus named groups of measured numbers.
// Whole numbers count as text: they are ids, counts and choices. Only a
// table's columns are kept as numbers, because an area or a count there moves
// with the answer it describes. One that noise never moves must still be equal.
type content struct {
	text   string
	values map[string][]float64
	mask   bool // a picture of two levels, one of them zero
	said   int  // characters of the answer in text, without names of fields and files
}

// words is how much of an answer some text is. A path is not one.
func words(s string) int {
	s = strings.TrimSpace(s)
	if strings.Contains(s, "/") && !strings.Contains(s, " ") {
		return 0
	}
	return len(s)
}

func (c content) sameShape(o content) bool {
	return c.text == o.text && maps.EqualFunc(c.values, o.values, func(a, b []float64) bool { return len(a) == len(b) })
}

type gap struct {
	rms, most float64
	diff, all float64 // unscaled squares for mask comparisons
}

func (g gap) add(o gap) gap { return gap{diff: g.diff + o.diff, all: g.all + o.all} }

// share is how much of a mask is different, against the size of the mask.
func (g gap) share() float64 {
	if g.diff == 0 {
		return 0
	}
	return g.diff / g.all
}

// Mask values are bounded pixel intensities. Keep the unscaled squares so
// they can be summed across images before computing the share.
func maskDistance(a, b []float64) gap {
	var g gap
	for i, x := range a {
		d := x - b[i]
		g.diff += d * d
		g.all += x * x
	}
	return g
}

func scaledDifference(x, y, unit float64) float64 {
	d := x - y
	if math.IsInf(d, 0) {
		return x/unit - y/unit
	}
	return d / unit
}

// distance is relative to the size of a's values. A value that is infinite
// or not a number must be the same in both.
func distance(a, b []float64) (gap, bool) {
	var unit float64
	for _, x := range a {
		if !math.IsInf(x, 0) && !math.IsNaN(x) {
			unit = max(unit, math.Abs(x))
		}
	}
	var dd, aa, most float64
	changed := false
	for i, x := range a {
		y := b[i]
		if unit > 0 && !math.IsInf(x, 0) && !math.IsNaN(x) {
			n := x / unit
			aa += n * n
		}
		if x == y || math.IsNaN(x) && math.IsNaN(y) {
			continue
		}
		changed = true
		if unit == 0 || math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) {
			return gap{rms: math.Inf(1), most: math.Inf(1)}, true
		}
		d := math.Abs(scaledDifference(x, y, unit))
		dd += d * d
		most = max(most, d)
	}
	if !changed {
		return gap{}, false
	}
	return gap{rms: math.Sqrt(dd) / math.Sqrt(aa), most: most}, true
}

func parse(name string, b []byte) (content, bool) {
	switch strings.ToLower(path.Ext(name)) {
	case ".json", ".jsonl", ".ndjson":
		return parseJSON(b)
	case ".npy":
		return parseNPY(b)
	case ".safetensors":
		return parseSafetensors(b)
	case ".wav":
		return parseWAV(b)
	case ".png", ".jpg", ".jpeg":
		return parseImage(b)
	}
	if bytes.IndexByte(b, 0) < 0 && utf8.Valid(b) {
		switch strings.ToLower(path.Ext(name)) {
		case ".csv":
			if t, ok := parseTable(string(b), ','); ok {
				return t, true
			}
		case ".tsv":
			if t, ok := parseTable(string(b), '\t'); ok {
				return t, true
			}
		}
		return parseText(string(b)), true
	}
	return content{}, false
}

func parseJSON(b []byte) (content, bool) {
	out := content{values: map[string][]float64{}}
	var text strings.Builder
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	for {
		var v any
		if err := d.Decode(&v); err == io.EOF {
			break
		} else if err != nil {
			return content{}, false
		}
		out.walk(&text, "", v)
	}
	out.text = text.String()
	return out, true
}

func (c *content) walk(text *strings.Builder, key string, v any) {
	switch v := v.(type) {
	case map[string]any:
		text.WriteByte('{')
		for _, k := range slices.Sorted(maps.Keys(v)) {
			fmt.Fprintf(text, "%q:", k)
			c.walk(text, strings.TrimPrefix(key+"."+k, "."), v[k])
		}
		text.WriteByte('}')
	case []any:
		text.WriteByte('[')
		for _, e := range v {
			c.walk(text, key, e)
		}
		text.WriteByte(']')
	case json.Number:
		c.number(text, key, v.String())
	default:
		if s, ok := v.(string); ok {
			c.said += words(s)
		}
		fmt.Fprintf(text, "%#v,", v)
	}
}

func (c *content) number(text *strings.Builder, key, s string) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || !strings.ContainsAny(s, ".eE") {
		text.WriteString(s + ",")
		c.said += len(strings.TrimRight(s, "0"))
		return
	}
	if key == "" {
		key = "the values"
	}
	c.values[key] = append(c.values[key], f)
	text.WriteString("#,")
}

var decimal = regexp.MustCompile(`[-+]?\b\d+\.\d+([eE][-+]?\d+)?\b`)

var digits = regexp.MustCompile(`[-+]?[0-9][0-9.]*(?:[eE][-+]?[0-9]+)?`)

// parseText groups numbers by the words before them on their line, so a large
// one (an accuracy of 98.5) can't hide an error in small ones (losses).
func parseText(s string) content {
	out := content{values: map[string][]float64{}}
	var text strings.Builder
	at := 0
	for _, m := range decimal.FindAllStringIndex(s, -1) {
		text.WriteString(s[at:m[0]])
		line := s[max(0, m[0]-80):m[0]]
		line = line[strings.LastIndexByte(line, '\n')+1:]
		out.number(&text, strings.Join(strings.Fields(digits.ReplaceAllString(line, "")), " "), s[m[0]:m[1]])
		at = m[1]
	}
	text.WriteString(s[at:])
	out.text = text.String()
	out.said += words(out.text)
	return out
}

// parseTable keeps each column's numbers together, whole ones too.
func parseTable(s string, comma rune) (content, bool) {
	r := csv.NewReader(strings.NewReader(s))
	r.Comma, r.FieldsPerRecord = comma, -1
	rows, err := r.ReadAll()
	if err != nil {
		return content{}, false
	}
	out := content{values: map[string][]float64{}}
	var text strings.Builder
	for n, row := range rows {
		for i, c := range row {
			f, err := strconv.ParseFloat(strings.TrimSpace(c), 64)
			if err != nil {
				if fmt.Fprintf(&text, "%q,", c); n > 0 {
					out.said += words(c)
				}
				continue
			}
			key := fmt.Sprintf("column %d", i+1)
			if n > 0 && i < len(rows[0]) {
				if _, err := strconv.ParseFloat(rows[0][i], 64); err != nil {
					key += " (" + rows[0][i] + ")"
				}
			}
			out.values[key] = append(out.values[key], f)
			text.WriteString("#,")
		}
		text.WriteByte('\n')
	}
	out.text = text.String()
	return out, true
}

// numbers decodes little-endian values. Whole-number types are kept as text.
func (c *content) numbers(key, kind string, b []byte) bool {
	size := map[string]int{"f2": 2, "f4": 4, "f8": 8, "bf": 2}[kind]
	if size == 0 {
		c.text += key + ":" + kind + ":" + string(b) + ";"
		c.said += varied(b) * enough / 4
		return true
	}
	if len(b)%size != 0 {
		return false
	}
	out := make([]float64, len(b)/size)
	for i := range out {
		p := b[i*size:]
		switch kind {
		case "f8":
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(p))
		case "f4":
			out[i] = float64(math.Float32frombits(binary.LittleEndian.Uint32(p)))
		case "bf":
			out[i] = float64(math.Float32frombits(uint32(binary.LittleEndian.Uint16(p)) << 16))
		case "f2":
			out[i] = half(binary.LittleEndian.Uint16(p))
		}
	}
	c.values[key] = out
	return true
}

func half(h uint16) float64 {
	sign := 1 - 2*float64(h>>15)
	exp, frac := int(h>>10&31), float64(h&1023)
	switch exp {
	case 0:
		return sign * math.Ldexp(frac, -24)
	case 31:
		if frac != 0 {
			return math.NaN()
		}
		return math.Inf(int(sign))
	}
	return sign * math.Ldexp(1024+frac, exp-25)
}

var npyKind = regexp.MustCompile(`'descr':\s*'([<>|=])([a-z]\d+)'`)

func parseNPY(b []byte) (content, bool) {
	if len(b) < 12 || string(b[:6]) != "\x93NUMPY" {
		return content{}, false
	}
	start, size := 10, int(binary.LittleEndian.Uint16(b[8:]))
	if b[6] > 1 {
		start, size = 12, int(binary.LittleEndian.Uint32(b[8:]))
	}
	if size < 0 || start+size > len(b) {
		return content{}, false
	}
	header := string(b[start : start+size])
	m := npyKind.FindStringSubmatch(header)
	if m == nil || m[1] == ">" {
		return content{}, false
	}
	out := content{text: header, values: map[string][]float64{}}
	return out, out.numbers("the array", m[2], b[start+size:])
}

func parseSafetensors(b []byte) (content, bool) {
	if len(b) < 8 {
		return content{}, false
	}
	size := binary.LittleEndian.Uint64(b)
	if size > uint64(len(b)-8) {
		return content{}, false
	}
	var header map[string]struct {
		DType   string `json:"dtype"`
		Shape   []int  `json:"shape"`
		Offsets [2]int `json:"data_offsets"`
	}
	data := b[8+size:]
	var raw map[string]json.RawMessage
	if json.Unmarshal(b[8:8+size], &raw) != nil {
		return content{}, false
	}
	delete(raw, "__metadata__")
	tensors, _ := json.Marshal(raw)
	if json.Unmarshal(tensors, &header) != nil {
		return content{}, false
	}
	out := content{values: map[string][]float64{}}
	for _, name := range slices.Sorted(maps.Keys(header)) {
		t := header[name]
		if t.Offsets[0] < 0 || t.Offsets[1] < t.Offsets[0] || t.Offsets[1] > len(data) {
			return content{}, false
		}
		out.text += fmt.Sprint(name, t.DType, t.Shape)
		kind, known := map[string]string{"F16": "f2", "F32": "f4", "F64": "f8", "BF16": "bf"}[t.DType]
		if !known {
			kind = t.DType
		}
		if !out.numbers(name, kind, data[t.Offsets[0]:t.Offsets[1]]) {
			return content{}, false
		}
	}
	return out, true
}

// parseWAV reads PCM and float sound. Samples are measurements, even when
// they are stored as whole numbers.
func parseWAV(b []byte) (content, bool) {
	if len(b) < 12 || string(b[:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return content{}, false
	}
	out := content{values: map[string][]float64{}}
	var format, bits uint16
	for p := 12; p+8 <= len(b); {
		id, size := string(b[p:p+4]), int(binary.LittleEndian.Uint32(b[p+4:]))
		body := b[p+8:]
		if size < 0 || size > len(body) {
			size = len(body) // a streamed file's length is not filled in
		}
		body = body[:size]
		switch id {
		case "fmt ":
			if size < 16 {
				return content{}, false
			}
			format, bits = binary.LittleEndian.Uint16(body), binary.LittleEndian.Uint16(body[14:])
			if format == 0xFFFE && size >= 26 {
				format = binary.LittleEndian.Uint16(body[24:])
			}
			out.text = fmt.Sprint(format, binary.LittleEndian.Uint16(body[2:]), binary.LittleEndian.Uint32(body[4:]), bits)
		case "data":
			step := int(bits / 8)
			switch {
			case format == 3 && (bits == 32 || bits == 64):
				return out, out.numbers("the sound", fmt.Sprint("f", step), body)
			case format == 1 && (bits == 16 || bits == 24 || bits == 32):
				v := make([]float64, len(body)/step)
				for i := range v {
					var n int32
					for k := range step {
						n |= int32(body[i*step+k]) << (32 - 8*step + 8*k)
					}
					v[i] = float64(n >> (32 - 8*step))
				}
				out.values["the sound"] = v
				return out, true
			}
			return content{}, false
		}
		p += 8 + size + size%2
	}
	return content{}, false
}

func parseImage(b []byte) (content, bool) {
	size, kind, err := image.DecodeConfig(bytes.NewReader(b))
	if err != nil || size.Width*size.Height > maxNumeric/32 {
		return content{}, false
	}
	m, _, err := image.Decode(bytes.NewReader(b))
	if err != nil {
		return content{}, false
	}
	out := content{text: fmt.Sprintf("%s %dx%d", kind, size.Width, size.Height), mask: true}
	seen, solid := make([]float64, 0, 4*size.Width*size.Height), true
	level := 0.0
	for y := m.Bounds().Min.Y; y < m.Bounds().Max.Y; y++ {
		for x := m.Bounds().Min.X; x < m.Bounds().Max.X; x++ {
			r, g, b, a := m.At(x, y).RGBA()
			seen = append(seen, float64(r), float64(g), float64(b), float64(a))
			solid = solid && a == 0xffff
			if v := float64(r); r != g || g != b || v != 0 && level != 0 && v != level {
				out.mask = false
			} else if v != 0 {
				level = v
			}
		}
	}
	if solid { // the same everywhere, so it says nothing
		kept := seen[:0]
		for i := 0; i < len(seen); i += 4 {
			kept = append(kept, seen[i:i+3]...)
		}
		seen = kept
	}
	out.mask = out.mask && solid
	out.values = map[string][]float64{pixels: seen}
	return out, true
}

const pixels = "the image"

func picture(name string) bool {
	return slices.Contains([]string{".png", ".jpg", ".jpeg"}, strings.ToLower(path.Ext(name)))
}
