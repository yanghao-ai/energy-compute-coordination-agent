// Package evidence stores immutable, replayable Meter measurement evidence.
package evidence

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite" // Register the project's existing SQLite driver.
)

// ErrConflict means an evidence identity was reused with different content.
var ErrConflict = errors.New("immutable meter evidence conflict")

// Record binds content to an explicit scope/run and its original observation time.
type Record struct {
	Kind    string          `json:"kind"`
	ID      string          `json:"id"`
	ScopeID string          `json:"scopeID"`
	RunID   string          `json:"runID"`
	At      time.Time       `json:"at"`
	Body    json.RawMessage `json:"body"`
	Digest  string          `json:"digest"`
}

func (r Record) hash() (string, error) {
	r.Digest = ""
	raw, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// Journal acknowledges only durable SQLite commits; it never falls back to memory.
type Journal struct {
	db *sql.DB
}

// Open opens a persistent journal without overwriting existing evidence.
func Open(path string) (*Journal, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("a persistent meter evidence path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0700); err != nil {
		return nil, err
	}
	// Reserve the main database privately before SQLite creates its WAL files.
	file, err := os.OpenFile(absolute, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: absolute}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	journal := &Journal{db: db}
	for _, statement := range []string{
		"PRAGMA busy_timeout=5000",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=FULL",
		`CREATE TABLE IF NOT EXISTS meter_evidence (
			sequence INTEGER PRIMARY KEY AUTOINCREMENT,
			kind TEXT NOT NULL, id TEXT NOT NULL, scope_id TEXT NOT NULL, run_id TEXT NOT NULL,
			record_json TEXT NOT NULL,
			UNIQUE(scope_id, run_id, kind, id)
		)`,
	} {
		if _, err := db.Exec(statement); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return journal, nil
}

// Close closes the journal after all measurement operations have stopped.
func (j *Journal) Close() error { return j.db.Close() }

// Put commits evidence idempotently; an identity can never acquire new content.
func (j *Journal) Put(ctx context.Context, kind, id, scope, run string, at time.Time, value any) (Record, error) {
	return j.put(ctx, kind, id, scope, run, at, value, nil)
}

func (j *Journal) put(ctx context.Context, kind, id, scope, run string, at time.Time, value any,
	check func([]Record) error) (Record, error) {
	out := Record{Kind: kind, ID: id, ScopeID: scope, RunID: run, At: at.UTC()}
	if kind == "" || id == "" || scope == "" || run == "" || at.IsZero() {
		return out, fmt.Errorf("complete scoped evidence identity is required")
	}
	body, err := json.Marshal(value)
	if err != nil {
		return out, err
	}
	if len(body) > 8<<20 {
		return out, fmt.Errorf("meter evidence exceeds size limit")
	}
	out.Body = body
	out.Digest, err = out.hash()
	if err != nil {
		return out, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback() //nolint:errcheck
	if check != nil {
		rows, err := tx.QueryContext(ctx, `SELECT record_json FROM meter_evidence
			WHERE scope_id=? AND run_id=? AND kind=? ORDER BY sequence`, scope, run, kind)
		if err != nil {
			return out, err
		}
		var previous []Record
		for rows.Next() {
			var text string
			if err := rows.Scan(&text); err != nil {
				_ = rows.Close()
				return out, err
			}
			record, err := decodeRecord(text)
			if err != nil {
				_ = rows.Close()
				return out, err
			}
			previous = append(previous, record)
		}
		err = rows.Err()
		if closeErr := rows.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return out, err
		}
		if err := check(previous); err != nil {
			return out, err
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO meter_evidence(kind,id,scope_id,run_id,record_json)
		VALUES(?,?,?,?,?) ON CONFLICT(scope_id,run_id,kind,id) DO NOTHING`, kind, id, scope, run, string(raw))
	if err != nil {
		return out, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return out, err
	}
	if changed == 0 {
		var existing string
		if err := tx.QueryRowContext(ctx, `SELECT record_json FROM meter_evidence
			WHERE scope_id=? AND run_id=? AND kind=? AND id=?`, scope, run, kind, id).Scan(&existing); err != nil {
			return out, err
		}
		previous, err := decodeRecord(existing)
		if err != nil {
			return out, err
		}
		if previous.Digest != out.Digest {
			return out, ErrConflict
		}
	}
	if err := tx.Commit(); err != nil {
		return out, err
	}
	return out, nil
}

func decodeRecord(raw string) (Record, error) {
	var out Record
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return out, err
	}
	digest, err := out.hash()
	if err != nil || digest != out.Digest {
		return out, fmt.Errorf("stored meter evidence digest mismatch")
	}
	return out, nil
}

// Get returns one scoped record and verifies its archive digest.
func (j *Journal) Get(ctx context.Context, kind, id, scope, run string) (Record, error) {
	var raw string
	if err := j.db.QueryRowContext(ctx, `SELECT record_json FROM meter_evidence
		WHERE scope_id=? AND run_id=? AND kind=? AND id=?`, scope, run, kind, id).Scan(&raw); err != nil {
		return Record{}, err
	}
	record, err := decodeRecord(raw)
	if err == nil && (record.Kind != kind || record.ID != id || record.ScopeID != scope || record.RunID != run) {
		return Record{}, fmt.Errorf("stored meter evidence identity mismatch")
	}
	return record, err
}

// List replays one run in commit order, optionally restricted to one evidence kind.
func (j *Journal) List(ctx context.Context, scope, run, kind string) ([]Record, error) {
	if scope == "" || run == "" {
		return nil, fmt.Errorf("evidence replay requires explicit scope and run")
	}
	rows, err := j.db.QueryContext(ctx, `SELECT record_json FROM meter_evidence
		WHERE scope_id=? AND run_id=? AND (?='' OR kind=?) ORDER BY sequence`, scope, run, kind, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	var records []Record
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		record, err := decodeRecord(raw)
		if err != nil {
			return nil, err
		}
		if record.ScopeID != scope || record.RunID != run || kind != "" && record.Kind != kind {
			return nil, fmt.Errorf("stored meter evidence replay scope mismatch")
		}
		records = append(records, record)
	}
	return records, rows.Err()
}
