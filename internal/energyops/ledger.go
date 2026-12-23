package energyops

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

// Ledger is the append-only audit log that a run keeps next to its evidence.
type Ledger struct {
	db *sql.DB
}

// OpenLedger creates or reopens the audit log at path.
func OpenLedger(path string) (*Ledger, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, fmt.Errorf("create ledger directory: %w", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open EnergyOps ledger: %w", err)
	}
	db.SetMaxOpenConns(1)
	const schema = `
PRAGMA journal_mode=WAL;
PRAGMA temp_store=MEMORY;
CREATE TABLE IF NOT EXISTS audit_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  experiment_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  details_json TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize EnergyOps ledger: %w", err)
	}
	return &Ledger{db: db}, nil
}

// Close releases the database file.
func (l *Ledger) Close() error { return l.db.Close() }

// LogEvent appends one event; a run stops when its evidence cannot be stored.
func (l *Ledger) LogEvent(ctx context.Context, experimentID, planID, eventType string, detail any) error {
	data, err := json.Marshal(detail)
	if err != nil {
		return fmt.Errorf("encode audit event: %w", err)
	}
	if _, err := l.db.ExecContext(ctx, `INSERT INTO audit_events(experiment_id,plan_id,event_type,created_at_ms,details_json)
		VALUES(?,?,?,?,?)`, experimentID, planID, eventType, time.Now().UTC().UnixMilli(), string(data)); err != nil {
		return fmt.Errorf("write audit event: %w", err)
	}
	return nil
}
