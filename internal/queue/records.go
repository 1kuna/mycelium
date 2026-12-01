package queue

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
)

const upsertRecord = "INSERT INTO queue_state(key,data) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET data=excluded.data WHERE queue_state.data<>excluded.data"

func splitRecord(key string) bool {
	return key == "state" || strings.HasPrefix(key, "jobs/") || strings.HasPrefix(key, "submissions/")
}

func fieldPrefix(key string) string {
	return "fields/" + base64.RawURLEncoding.EncodeToString([]byte(key)) + "/"
}

type recordQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// ReadRecord reads one logical row, including records the previous queue
// split at field boundaries. One query pins the same generation for every
// fragment even when another connection commits concurrently.
func (s *Store) ReadRecord(ctx context.Context, key string) ([]byte, error) {
	return readRecord(ctx, s.reader, key)
}

func readRecord(ctx context.Context, db *sql.DB, key string) ([]byte, error) {
	if !splitRecord(key) {
		var data []byte
		err := db.QueryRowContext(ctx, "SELECT data FROM queue_state WHERE key = ?", key).Scan(&data)
		return data, err
	}
	prefix := fieldPrefix(key)
	rows, err := db.QueryContext(ctx, "SELECT key,data FROM queue_state WHERE key=? OR key GLOB ?", key, prefix+"*")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var compact, root []byte
	fields := make(map[string]json.RawMessage)
	for rows.Next() {
		var name string
		var data []byte
		if err := rows.Scan(&name, &data); err != nil {
			return nil, err
		}
		switch name {
		case key:
			compact = data
		case prefix:
			root = data
		default:
			field, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(name, prefix))
			if err != nil {
				return nil, errors.New("invalid queue field name")
			}
			fields[string(field)] = data
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if compact != nil && (root != nil || len(fields) != 0) {
		return nil, errors.New("mixed queue record formats")
	}
	if compact != nil {
		return compact, nil
	}
	if root == nil {
		if len(fields) != 0 {
			return nil, errors.New("queue field root missing")
		}
		return nil, sql.ErrNoRows
	}
	if len(fields) == 0 {
		return root, nil
	}
	return assembleRecord(root, fields)
}

// VisitRecords walks an existing compact namespace, such as machines or
// extensions. Prefixes are schema constants ending in a slash.
func (s *Store) VisitRecords(ctx context.Context, prefix string, visit func(string, []byte) error) error {
	return visitRecords(ctx, s.reader, prefix, visit)
}

func visitRecords(ctx context.Context, db recordQueryer, prefix string, visit func(string, []byte) error) error {
	return visitRows(ctx, db, "SELECT key,data FROM queue_state WHERE key GLOB ? ORDER BY key", []any{prefix + "*"}, func(key string, data []byte) error {
		return visit(strings.TrimPrefix(key, prefix), data)
	})
}

// VisitJobHeaders walks the compact jobs and just the parts of split jobs
// needed to decide whether to hydrate a job. Unselected detached values are
// never copied out of SQLite. A nil/corrupt header fails at the caller.
func (s *Store) VisitJobHeaders(ctx context.Context, fields []string, visit func(string, []byte) error) error {
	return s.visitSplitRecords(ctx, "jobs/", fields, visit)
}

// VisitSplitRecords reads complete logical rows in a split namespace. Use
// VisitJobHeaders when the caller needs only a few detached job fields.
func (s *Store) VisitSplitRecords(ctx context.Context, prefix string, visit func(string, []byte) error) error {
	return s.visitSplitRecords(ctx, prefix, nil, visit)
}

func (s *Store) visitSplitRecords(ctx context.Context, prefix string, fields []string, visit func(string, []byte) error) error {
	// A writer can move a row between representations. The two key ranges
	// must come from the same WAL snapshot to see each logical row once.
	tx, err := s.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := visitRecords(ctx, tx, prefix, visit); err != nil {
		return err
	}
	// Only complete base64 groups are a literal prefix of the encoded key.
	// Use those groups to bound the scan and check the decoded prefix below.
	pattern := "fields/" + base64.RawURLEncoding.EncodeToString([]byte(prefix[:len(prefix)/3*3])) + "*"
	args := []any{pattern}
	query := "SELECT key,data FROM queue_state WHERE key GLOB ?"
	if fields != nil {
		clauses := []string{"key GLOB '*/'"}
		for _, field := range fields {
			clauses = append(clauses, "key GLOB ?")
			args = append(args, "*/"+base64.RawURLEncoding.EncodeToString([]byte(field)))
		}
		query += " AND (" + strings.Join(clauses, " OR ") + ")"
	}
	query += " ORDER BY key"
	var previous string
	var root []byte
	members := make(map[string]json.RawMessage)
	flush := func() error {
		if previous == "" {
			return nil
		}
		data, err := assembleRecord(root, members)
		if err != nil {
			return err
		}
		return visit(previous, data)
	}
	err = visitRows(ctx, tx, query, args, func(key string, data []byte) error {
		record, field, ok := strings.Cut(strings.TrimPrefix(key, "fields/"), "/")
		if !ok {
			return errors.New("invalid queue field key")
		}
		logical, err := base64.RawURLEncoding.DecodeString(record)
		if err != nil {
			return err
		}
		id, matches := strings.CutPrefix(string(logical), prefix)
		if !matches {
			return nil
		}
		if id == "" {
			return errors.New("missing queue record id")
		}
		if previous != id {
			if err := flush(); err != nil {
				return err
			}
			previous, root = id, nil
			clear(members)
		}
		if field == "" {
			root = data
		} else {
			name, err := base64.RawURLEncoding.DecodeString(field)
			if err != nil {
				return err
			}
			members[string(name)] = data
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

func assembleRecord(root []byte, fields map[string]json.RawMessage) ([]byte, error) {
	if root == nil {
		return nil, errors.New("queue field root missing")
	}
	if len(fields) == 0 {
		return root, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(root, &object); err != nil {
		return nil, err
	}
	if object == nil {
		return nil, errors.New("null queue record has fields")
	}
	for field, value := range fields {
		if _, exists := object[field]; exists {
			return nil, errors.New("duplicate queue field")
		}
		object[field] = value
	}
	return json.Marshal(object)
}

func visitRows(ctx context.Context, db recordQueryer, query string, args []any, visit func(string, []byte) error) error {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var data []byte
		if err := rows.Scan(&key, &data); err != nil {
			return err
		}
		if err := visit(key, data); err != nil {
			return err
		}
	}
	return rows.Err()
}

// WriteRecord keeps large fields on separate SQLite pages, as the previous
// queue did. Unchanged fragments incur no write or shared change row. Nil
// data deletes the logical record, including every physical fragment.
func WriteRecord(key string, data []byte, pageBytes int) ([]Statement, error) {
	compactDelete := Statement{"DELETE FROM queue_state WHERE key=?", []any{key}}
	if !splitRecord(key) {
		if data == nil {
			return []Statement{compactDelete}, nil
		}
		return []Statement{{upsertRecord, []any{key, data}}}, nil
	}
	prefix := fieldPrefix(key)
	detachedDelete := Statement{"DELETE FROM queue_state WHERE key GLOB ?", []any{prefix + "*"}}
	if data == nil {
		return []Statement{compactDelete, detachedDelete}, nil
	}
	if len(data) <= pageBytes {
		return []Statement{detachedDelete, {upsertRecord, []any{key, data}}}, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return nil, err
	}
	fragments := make(map[string][]byte)
	for field, value := range object {
		if len(value) > pageBytes {
			fragments[prefix+base64.RawURLEncoding.EncodeToString([]byte(field))] = value
			delete(object, field)
		}
	}
	if len(fragments) == 0 {
		return []Statement{detachedDelete, {upsertRecord, []any{key, data}}}, nil
	}
	root, err := json.Marshal(object)
	if err != nil {
		return nil, err
	}
	fragments[prefix] = root
	keys := slices.Sorted(maps.Keys(fragments))
	detachedDelete.SQL += " AND key NOT IN (" + strings.TrimSuffix(strings.Repeat("?,", len(keys)), ",") + ")"
	batch := []Statement{compactDelete, detachedDelete}
	for _, name := range keys {
		batch[1].Args = append(batch[1].Args, name)
		batch = append(batch, Statement{upsertRecord, []any{name, fragments[name]}})
	}
	return batch, nil
}
