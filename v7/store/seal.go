package store

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"mycelium/v7/contract"
)

// Seal hides what private work says from whoever finds a copy of the database
// (#1176): its output, commands, settings, failure texts and receiver
// addresses. The rest of a row stays readable, so SQLite can still select by
// it. A machine that only stands by has the key in memory at most.
type Seal struct {
	key  string // as in its file
	salt []byte
	own  cipher.AEAD

	mu     sync.Mutex
	others map[string]cipher.AEAD // by salt

	rule atomic.Pointer[func(project string) bool]
}

const (
	sealSalt    = 16
	sealedField = "sealed"
)

// NewSealKey makes a key, as text for a file.
func NewSealKey() string {
	key := make([]byte, 32)
	rand.Read(key)
	return hex.EncodeToString(key)
}

// NewSeal uses a key's text. Each process seals with a key derived for it
// alone, so that random nonces never run out.
func NewSeal(key string) (*Seal, error) {
	s := &Seal{key: strings.TrimSpace(key), salt: make([]byte, sealSalt), others: map[string]cipher.AEAD{}}
	rand.Read(s.salt)
	var err error
	s.own, err = s.derive(s.salt)
	return s, err
}

func (s *Seal) derive(salt []byte) (cipher.AEAD, error) {
	raw, err := hex.DecodeString(s.key)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("store: the key to private work is unreadable")
	}
	key, err := hkdf.Key(sha256.New, raw, salt, "mycelium private fields 1", 32)
	if err != nil {
		return nil, err
	}
	b, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(b)
}

// Key is the key's text.
func (s *Seal) Key() string { return s.key }

// ID tells keys apart and gives nothing of the key away.
func (s *Seal) ID() string {
	sum := sha256.Sum256([]byte("mycelium private work " + s.key))
	return hex.EncodeToString(sum[:16])
}

// keySetting holds the ID of the key that a database's private work has.
const keySetting = "store.key"

// NeedsKey refuses a database whose private work is sealed.
type NeedsKey struct{ ID string }

func (e *NeedsKey) Error() string {
	return "store: this database holds sealed private work, and its key is not here"
}

// hasKey asks through the connections that the run goes on with. Another one
// would fold in the WAL as it closed, and with it the trace of a crash.
func (d *DB) hasKey() error {
	if d.seal != nil || d.scratch {
		return nil
	}
	var id string
	if err := d.Read(func(tx *Tx) error { _, err := tx.Get(Settings, keySetting, &id); return err }); err != nil || id == "" {
		return err
	}
	return &NeedsKey{id}
}

// KeyID says which key the database in file needs, or "" for none. It reads the
// file alone, so it is only for one that has no WAL: a copy that the log wrote.
// Nothing may write to it meanwhile, and nothing of it changes.
func KeyID(file string) (id string, err error) {
	if info, err := os.Stat(file); errors.Is(err, os.ErrNotExist) || err == nil && info.Size() == 0 {
		return "", nil // it is yet to be made
	}
	name, err := sqlitePath(file)
	if err != nil {
		return "", err
	}
	d, err := sql.Open("sqlite", sqliteDSN(name, "mode=ro&immutable=1"))
	if err != nil {
		return "", err
	}
	defer d.Close()
	var data []byte
	err = d.QueryRow("SELECT data FROM settings WHERE id=?", keySetting).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) || err != nil && strings.Contains(err.Error(), "no such table") {
		return "", nil
	}
	if err == nil {
		err = json.Unmarshal(data, &id)
	}
	return id, Corrupt(err)
}

// Rule says whose projects are private. Production jobs always are, and jobs
// whose data must not outlive them on a machine.
func (s *Seal) Rule(private func(project string) bool) { s.rule.Store(&private) }

func (s *Seal) ruled(project string) bool {
	f := s.rule.Load()
	return f == nil || (*f)(project) // before anyone said, all are
}

func (s *Seal) hides(j contract.Spec) bool {
	return j.WorkerData != "" || j.EffectiveClass() == "production" || s.ruled(j.Project)
}

func (s *Seal) close(table string, plain []byte) string {
	return base64.StdEncoding.EncodeToString(append(slices.Clone(s.salt), s.own.Seal(nil, nil, plain, []byte(table))...))
}

func (s *Seal) open(table, box string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(box)
	if err != nil || len(raw) < sealSalt {
		return nil, errors.New("store: a sealed value is unreadable")
	}
	salt, with := raw[:sealSalt], s.own
	if !bytes.Equal(salt, s.salt) {
		s.mu.Lock()
		if with = s.others[string(salt)]; with == nil {
			if with, err = s.derive(salt); err == nil {
				s.others[string(salt)] = with
			}
		}
		s.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	plain, err := with.Open(nil, nil, raw[sealSalt:], []byte(table))
	if err != nil {
		return nil, fmt.Errorf("store: private work sealed with another key: %w", err)
	}
	return plain, nil
}

// sealedFields are the parts of each table's rows that say what private work
// is, says or produces. "*" stands for every entry of a list or object.
var sealedFields = func() map[string][][]string {
	job := `spec.args spec.run.command spec.run.env spec.run.sidecars spec.run.workdir spec.execution spec.environment.files spec.extension_check
		spec.fan_out.pieces.*.args spec.reason spec.requirement_reasons cause.reason reason last_hold.reason last_hold.detail last_hold.next piece_holds.*.*.reason
		piece_holds.*.*.detail piece_holds.*.*.next launch_failures.*.*.detail form_why no_guest needs_you pause.reason`
	for _, stage := range strings.Fields(job) {
		if rest, ok := strings.CutPrefix(stage, "spec."); ok && !strings.HasPrefix(rest, "fan_out") {
			job += " spec.pipeline.stages.*.job." + rest
		}
	}
	out := map[string][][]string{}
	for table, paths := range map[string]string{
		Jobs:         job,
		Attempts:     "cause.reason stays_why environment_view.reason",
		Logs:         "text raw",
		Ledger:       "reason",
		Observations: "no_guest form.refused",
		Receivers:    "url",
		// A build belongs to no project, so these are sealed for every one, and
		// so are receivers, which any job of their project can use.
		Machines: "preparations.*.fault.log preparations.*.fault.cause.reason load_failures.*.*.detail",
	} {
		for _, path := range strings.Fields(paths) {
			out[table] = append(out[table], strings.Split(path, "."))
		}
	}
	out[Settings] = [][]string{{}} // whole
	return out
}()

// textSettings hold what failed programs said.
var textSettings = map[string]bool{"core.learned": true, "core.trials": true}

// take moves what paths name out of the JSON value at raw. It returns the rest
// and what it took, both nil when there was nothing.
func take(raw json.RawMessage, paths [][]string) (rest, taken json.RawMessage, err error) {
	kids := map[string][][]string{}
	for _, p := range paths {
		if len(p) == 0 {
			return nil, raw, nil
		}
		kids[p[0]] = append(kids[p[0]], p[1:])
	}
	get, put, err := parts(raw)
	if err != nil || get == nil {
		return nil, nil, err
	}
	out := map[string]json.RawMessage{}
	for name, below := range kids {
		names := []string{name}
		if name == "*" {
			names = slices.Collect(get.keys())
		}
		for _, name := range names {
			v, ok := get.at(name)
			if !ok || string(v) == "null" {
				continue
			}
			left, some, err := take(v, below)
			if err != nil {
				return nil, nil, err
			}
			if some != nil {
				out[name] = some
				put(name, left)
			}
		}
	}
	if len(out) == 0 {
		return nil, nil, nil
	}
	if taken, err = json.Marshal(out); err != nil {
		return nil, nil, err
	}
	rest, err = get.join()
	return rest, taken, err
}

// container is a JSON object or list whose entries stay as they were written.
type container struct {
	object map[string]json.RawMessage
	list   []json.RawMessage
}

func parts(raw json.RawMessage) (c *container, put func(string, json.RawMessage), err error) {
	c = &container{}
	switch raw = bytes.TrimSpace(raw); {
	case len(raw) > 0 && raw[0] == '{':
		err = json.Unmarshal(raw, &c.object)
	case len(raw) > 0 && raw[0] == '[':
		err = json.Unmarshal(raw, &c.list)
	default:
		return nil, nil, nil
	}
	return c, c.put, err
}

func (c *container) keys() func(func(string) bool) {
	return func(yield func(string) bool) {
		for i := range c.list {
			if !yield(strconv.Itoa(i)) {
				return
			}
		}
		for k := range c.object {
			if !yield(k) {
				return
			}
		}
	}
}

func (c *container) at(name string) (json.RawMessage, bool) {
	if c.list != nil {
		i, err := strconv.Atoi(name)
		if err != nil || i < 0 || i >= len(c.list) {
			return nil, false
		}
		return c.list[i], true
	}
	v, ok := c.object[name]
	return v, ok
}

// put with nothing removes an entry of an object, and empties one of a list.
func (c *container) put(name string, v json.RawMessage) {
	if c.list != nil {
		if i, err := strconv.Atoi(name); err == nil && i >= 0 && i < len(c.list) {
			if v == nil {
				v = json.RawMessage("null")
			}
			c.list[i] = v
		}
	} else if v == nil {
		delete(c.object, name)
	} else {
		c.object[name] = v
	}
}

func (c *container) join() (json.RawMessage, error) {
	if c.list != nil {
		return json.Marshal(c.list)
	}
	return json.Marshal(c.object)
}

// give puts back what take took from the same value.
func give(raw, taken json.RawMessage, paths [][]string) (json.RawMessage, error) {
	kids := map[string][][]string{}
	for _, p := range paths {
		if len(p) == 0 {
			return taken, nil
		}
		kids[p[0]] = append(kids[p[0]], p[1:])
	}
	c, put, err := parts(raw)
	if err != nil {
		return nil, err
	}
	var some map[string]json.RawMessage
	if err := json.Unmarshal(taken, &some); err != nil {
		return nil, err
	}
	for name, v := range some {
		was, _ := c.at(name)
		next, err := give(was, v, append(slices.Clone(kids[name]), kids["*"]...))
		if err != nil {
			return nil, err
		}
		put(name, next)
	}
	return c.join()
}

// seal hides the private parts of a row about to be written.
func (s *Seal) seal(table string, data []byte) ([]byte, error) {
	rest, taken, err := take(data, sealedFields[table])
	if err != nil || taken == nil {
		return data, err
	}
	var row map[string]json.RawMessage
	if rest != nil {
		err = json.Unmarshal(rest, &row)
	} else {
		row = map[string]json.RawMessage{}
	}
	if err != nil {
		return nil, err
	}
	if row[sealedField], err = json.Marshal(s.close(table, taken)); err != nil {
		return nil, err
	}
	return json.Marshal(row)
}

var sealedMark = []byte(`"` + sealedField + `":"`)

// unseal is a stored row as it was given. Text can't hold the mark: its quotes
// are escaped.
func (s *Seal) unseal(table string, data []byte) ([]byte, error) {
	if s == nil { // nothing is sealed: see hasKey
		return data, nil
	}
	if len(sealedFields[table]) == 0 || !bytes.Contains(data, sealedMark) {
		return data, nil
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal(data, &row); err != nil || row[sealedField] == nil {
		return data, nil // the reader reports what it can't decode
	}
	var box string
	if err := json.Unmarshal(row[sealedField], &box); err != nil {
		return nil, err
	}
	taken, err := s.open(table, box)
	if err != nil {
		return nil, err
	}
	delete(row, sealedField)
	rest, err := json.Marshal(row)
	if err != nil {
		return nil, err
	}
	return give(rest, taken, sealedFields[table])
}

// private reports whether a row of table with these index columns belongs to
// private work.
func (t *Tx) private(table, id string, v any, cols []any) (bool, error) {
	if len(sealedFields[table]) == 0 {
		return false, nil
	}
	job := id
	switch table {
	case Machines, Receivers:
		return true, nil
	case Settings:
		return textSettings[id], nil
	case Jobs:
		if j, ok := v.(*Job); ok {
			return t.seal.hides(j.Spec), nil
		}
	case Attempts, Logs, Ledger:
		job, _ = cols[0].(string)
	case Observations:
		if o, ok := v.(contract.Observation); ok {
			job = o.Job
		}
	}
	return t.privateJob(job)
}

// privateJob looks a job's row up once in each transaction. One without a row
// counts as private.
func (t *Tx) privateJob(id string) (bool, error) {
	if known, ok := t.privates[id]; ok {
		return known, nil
	}
	var j Job // only what says so
	err := t.tx.QueryRow("SELECT project, coalesce(json_extract(data, '$.spec.worker_data'), ''), coalesce(json_extract(data, '$.spec.class'), ''), coalesce(json_extract(data, '$.spec.priority'), '') FROM jobs WHERE id=?", id).
		Scan(&j.Spec.Project, &j.Spec.WorkerData, &j.Spec.Class, &j.Spec.Priority)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	private := err != nil || t.seal.hides(j.Spec)
	if t.privates == nil {
		t.privates = map[string]bool{}
	}
	t.privates[id] = private
	return private, nil
}

// stored is v as its row holds it.
func (t *Tx) stored(table, id string, v any, cols []any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil || t.seal == nil {
		return data, err
	}
	private, err := t.private(table, id, v, cols)
	if err != nil || !private {
		return data, err
	}
	return t.seal.seal(table, data)
}

// Reseal writes every row as the rule now has it: private work sealed, or, when
// open is set, everything readable again. It takes a few rows at a time, so
// decisions go on between, and overwrites what it replaces.
func (d *DB) Reseal(ctx context.Context, open bool) error {
	for table := range sealedFields {
		key := "id"
		if _, ok := appended[table]; ok {
			key = "n"
		}
		var last any
		for more := true; more; {
			start := diskClock.Now()
			var size int64
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := d.Write(func(t *Tx) (err error) {
				if _, err := t.tx.Exec("PRAGMA secure_delete=1"); err != nil {
					return err
				}
				last, size, more, err = t.reseal(table, key, last, open)
				_, undone := t.tx.Exec("PRAGMA secure_delete=0")
				return errors.Join(err, undone)
			}); err != nil {
				return fmt.Errorf("store: seal %s: %w", table, err)
			}
			if d.shipping == nil {
				continue // nobody waits for it
			}
			if err := Yield(ctx, start, size); err != nil {
				return err
			}
		}
	}
	_, err := d.Write(func(t *Tx) error {
		if open {
			return t.Delete(Settings, keySetting)
		}
		return t.Put(Settings, keySetting, d.seal.ID())
	})
	return err
}

func (t *Tx) reseal(table, key string, after any, open bool) (last any, size int64, more bool, err error) {
	const each = 200
	job := "''"
	switch table {
	case Attempts, Logs, Ledger:
		job = "job"
	case Observations:
		job = "coalesce(json_extract(data, '$.job'), '')"
	case Jobs:
		job = "id"
	}
	where, args := "1", []any{}
	if after != nil {
		where, args = key+">?", []any{after}
	}
	rows, err := t.tx.Query("SELECT "+key+", data, "+job+", "+t.intact(table, "")+" FROM "+table+" WHERE "+where+" ORDER BY "+key+" LIMIT "+strconv.Itoa(each), args...)
	if err != nil {
		return nil, 0, false, err
	}
	type row struct {
		key  any
		job  string
		data []byte
	}
	var all []row
	for rows.Next() {
		var r row
		var intact bool
		if err = rows.Scan(&r.key, &r.data, &r.job, &intact); err == nil && !intact {
			err = corruptRow(table, fmt.Sprint(r.key))
		}
		if err != nil {
			break
		}
		all = append(all, r)
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil || len(all) == 0 {
		return nil, 0, false, err
	}
	for _, r := range all {
		size += int64(len(r.data))
		sealed := bytes.Contains(r.data, sealedMark)
		private := table == Machines || table == Receivers
		if table == Settings {
			private = textSettings[fmt.Sprint(r.key)]
		} else if !private && !open {
			if private, err = t.privateJob(r.job); err != nil {
				return nil, 0, false, err
			}
		}
		if private = private && !open; private == sealed {
			continue
		}
		next, err := t.seal.unseal(table, r.data)
		if err == nil && private {
			next, err = t.seal.seal(table, next)
		}
		if err != nil {
			return nil, 0, false, err
		}
		if bytes.Equal(next, r.data) {
			continue // nothing in it to hide
		}
		if _, err := t.affected("UPDATE "+table+" SET data=? WHERE "+key+"=?", next, r.key); err != nil {
			return nil, 0, false, err
		}
	}
	return all[len(all)-1].key, size, len(all) == each, nil
}

// SealWith sets the key of a database opened alone, before it is read.
func (d *DB) SealWith(s *Seal) { d.seal = s }

// Seal is what private work is sealed with, nil when nothing is.
func (d *DB) Seal() *Seal { return d.seal }
