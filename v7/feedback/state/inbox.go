package state

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	_ "modernc.org/sqlite"

	"mycelium/v7/feedback"
)

func InboxDir(queueDB string) string {
	return filepath.Join(filepath.Dir(queueDB), "feedback")
}

const schema = `
CREATE TABLE IF NOT EXISTS reports (
	id TEXT PRIMARY KEY,
	group_id TEXT NOT NULL,
	body TEXT
);
CREATE INDEX IF NOT EXISTS report_groups ON reports(group_id);
CREATE TABLE IF NOT EXISTS dispositions (
	group_id TEXT PRIMARY KEY,
	category TEXT NOT NULL,
	note TEXT NOT NULL
);
`

// open uses its own private database so intake and review never hold the
// queue lock or expose report text through job storage, APIs or backups.
func open(ctx context.Context, dir string) (*sql.DB, error) {
	if err := makePrivateDir(dir); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	path := filepath.ToSlash(abs)
	if filepath.VolumeName(abs) != "" {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path + "/inbox.db", RawQuery: "_pragma=busy_timeout(3000)&_pragma=secure_delete(ON)&_pragma=synchronous(FULL)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func Record(ctx context.Context, dir string, r feedback.Report) (feedback.Receipt, error) {
	db, err := open(ctx, dir)
	if err != nil {
		return feedback.Receipt{}, err
	}
	defer db.Close()
	b, _ := json.Marshal(r)
	id := r.ID()
	_, err = db.ExecContext(ctx, "INSERT INTO reports VALUES (?, ?, ?) ON CONFLICT(id) DO NOTHING", id, r.GroupID(), string(b))
	return feedback.Receipt{ID: id, State: "received"}, err
}

type Disposition struct {
	Category string `json:"category"`
	Note     string `json:"note"`
}

type Evidence struct {
	ID string `json:"id"`
	feedback.Report
}

type Group struct {
	ID          string       `json:"group_id"`
	Reports     []Evidence   `json:"reports,omitempty"`
	Disposition *Disposition `json:"disposition,omitempty"`
}

func Review(ctx context.Context, dir string) ([]Group, error) {
	// Reviewing a queue with no reports is read-only.
	if _, err := os.Stat(filepath.Join(dir, "inbox.db")); errors.Is(err, os.ErrNotExist) {
		return []Group{}, nil
	}
	db, err := open(ctx, dir)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `
		SELECT group_id, id, body, '', '' FROM reports WHERE body IS NOT NULL
		UNION ALL
		SELECT group_id, '', '', category, note FROM dispositions
		WHERE group_id IN (SELECT group_id FROM reports WHERE body IS NOT NULL)
		ORDER BY group_id, id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := []Group{}
	for rows.Next() {
		var group, id, body string
		var d Disposition
		if err := rows.Scan(&group, &id, &body, &d.Category, &d.Note); err != nil {
			return nil, err
		}
		if len(groups) == 0 || groups[len(groups)-1].ID != group {
			groups = append(groups, Group{ID: group})
		}
		g := &groups[len(groups)-1]
		if id == "" {
			g.Disposition = &d
			continue
		}
		r := Evidence{ID: id}
		if err := json.Unmarshal([]byte(body), &r.Report); err != nil {
			return nil, err
		}
		g.Reports = append(g.Reports, r)
	}
	return groups, rows.Err()
}

const Categories = "missing-capability, discoverability, confusing-default, poor-diagnostics, incorrect-behavior, unresolved-evidence"

// Resolve removes examined evidence, replacing it with a short disposition.
// Only report IDs from the maintainer's review are removed. Concurrent arrivals
// still appear with the previous disposition on the next review.
func Resolve(ctx context.Context, dir, group string, ids []string, d Disposition) error {
	d.Note = strings.TrimSpace(d.Note)
	if !feedback.ValidID(group) || len(ids) == 0 || !slices.Contains(strings.Split(Categories, ", "), d.Category) ||
		d.Note == "" || len(d.Note) > 500 || strings.ContainsFunc(d.Note, unicode.IsControl) {
		return errors.New("provide a group ID, reviewed report IDs, a listed category and a short single-line note")
	}
	db, err := open(ctx, dir)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	query := "UPDATE reports SET body = NULL WHERE id = ? AND group_id = ? AND body IS NOT NULL"
	if d.Category == "unresolved-evidence" {
		query = "UPDATE reports SET body = body WHERE id = ? AND group_id = ? AND body IS NOT NULL"
	}
	for _, id := range ids {
		if !feedback.ValidID(id) {
			return errors.New("invalid reviewed report ID")
		}
		result, err := tx.ExecContext(ctx, query, id, group)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("reviewed report is absent or already resolved; run myce feedback review again")
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO dispositions VALUES (?, ?, ?)
		ON CONFLICT(group_id) DO UPDATE SET category = excluded.category, note = excluded.note`,
		group, d.Category, d.Note); err != nil {
		return err
	}
	return tx.Commit()
}

func makePrivateDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return protectDir(dir)
}
