// Package aggregation implements the built-in Aitra Meter aggregation-service
// capabilities (window classification, K8s attribution, CV stability, cost/CO2
// derivation, SQLite chargeback storage, and aitra_* Prometheus exposition)
// natively inside the Energy-Compute Coordination Agent.
package aggregation

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// WindowRecord is one persisted serving window (OutputTokens >= 30).
type WindowRecord struct {
	WindowID        string
	TimestampUnixMs int64
	Node            string
	Namespace       string
	Model           string
	Workload        string
	Precision       string
	Team            string
	CostCentre      string
	Hardware        string
	EnergyJoules    float64
	OutputTokens    uint64
	PowerWatts      float64
	JPerToken       float64
	CostUSD         float64
	CV              float64
	Stable          bool
}

// NamespaceChargeback matches upstream GET /api/v1/namespaces response items.
type NamespaceChargeback struct {
	Namespace         string  `json:"Namespace"`
	EnergyJoulesRaw   float64 `json:"EnergyJoulesRaw"`
	EnergyJoulesPUE   float64 `json:"EnergyJoulesPUE"`
	OutputTokens      uint64  `json:"OutputTokens"`
	CostUSD           float64 `json:"CostUSD"`
	AttributionMethod string  `json:"AttributionMethod"`
	Team              string  `json:"Team"`
	CostCentre        string  `json:"CostCentre"`
}

// Store persists serving window records and answers namespace chargeback queries.
type Store interface {
	WriteWindow(ctx context.Context, rec WindowRecord) error
	QueryNamespaces(ctx context.Context, from, to time.Time, pue float64) ([]NamespaceChargeback, error)
	Close() error
}

// MemoryStore is an in-memory Store for testing or ephemeral deployments.
type MemoryStore struct {
	mu      sync.Mutex
	records []WindowRecord
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

func (s *MemoryStore) WriteWindow(_ context.Context, rec WindowRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, rec)
	return nil
}

func (s *MemoryStore) QueryNamespaces(_ context.Context, from, to time.Time, pue float64) ([]NamespaceChargeback, error) {
	if pue <= 0 {
		pue = 1.0
	}
	fromMs, toMs := from.UnixMilli(), to.UnixMilli()
	s.mu.Lock()
	defer s.mu.Unlock()
	agg := map[string]*NamespaceChargeback{}
	for _, r := range s.records {
		if r.TimestampUnixMs < fromMs || r.TimestampUnixMs > toMs {
			continue
		}
		item := agg[r.Namespace]
		if item == nil {
			item = &NamespaceChargeback{
				Namespace:         r.Namespace,
				AttributionMethod: "direct",
				Team:              r.Team,
				CostCentre:        r.CostCentre,
			}
			agg[r.Namespace] = item
		}
		item.EnergyJoulesRaw += r.EnergyJoules
		item.EnergyJoulesPUE += r.EnergyJoules * pue
		item.OutputTokens += r.OutputTokens
		item.CostUSD += r.CostUSD * pue
	}
	out := make([]NamespaceChargeback, 0, len(agg))
	for _, v := range agg {
		out = append(out, *v)
	}
	return out, nil
}

func (s *MemoryStore) Close() error { return nil }

// SQLiteStore persists serving window records to a local SQLite database.
type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(path string) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("sqlite path is required")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`
		PRAGMA journal_mode=WAL;
		PRAGMA synchronous=NORMAL;
		CREATE TABLE IF NOT EXISTS window_records (
			window_id TEXT PRIMARY KEY,
			timestamp_unix_ms INTEGER NOT NULL,
			node TEXT NOT NULL,
			namespace TEXT NOT NULL,
			model TEXT NOT NULL,
			workload TEXT NOT NULL,
			precision TEXT NOT NULL,
			team TEXT NOT NULL,
			cost_centre TEXT NOT NULL,
			hardware TEXT NOT NULL,
			energy_joules REAL NOT NULL,
			output_tokens INTEGER NOT NULL,
			power_watts REAL NOT NULL,
			j_per_token REAL NOT NULL,
			cost_usd REAL NOT NULL,
			cv REAL NOT NULL,
			stable INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_window_records_ts ON window_records(timestamp_unix_ms);
	`); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &SQLiteStore{db: db}, nil
}

func (s *SQLiteStore) WriteWindow(ctx context.Context, r WindowRecord) error {
	stable := 0
	if r.Stable {
		stable = 1
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO window_records (
			window_id, timestamp_unix_ms, node, namespace, model, workload, precision,
			team, cost_centre, hardware, energy_joules, output_tokens, power_watts,
			j_per_token, cost_usd, cv, stable
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.WindowID, r.TimestampUnixMs, r.Node, r.Namespace, r.Model, r.Workload, r.Precision,
		r.Team, r.CostCentre, r.Hardware, r.EnergyJoules, int64(r.OutputTokens), r.PowerWatts,
		r.JPerToken, r.CostUSD, r.CV, stable,
	)
	return err
}

func (s *SQLiteStore) QueryNamespaces(ctx context.Context, from, to time.Time, pue float64) ([]NamespaceChargeback, error) {
	if pue <= 0 {
		pue = 1.0
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT namespace, SUM(energy_joules), SUM(output_tokens), SUM(cost_usd), MAX(team), MAX(cost_centre)
		FROM window_records
		WHERE timestamp_unix_ms >= ? AND timestamp_unix_ms <= ?
		GROUP BY namespace
		ORDER BY namespace ASC`,
		from.UnixMilli(), to.UnixMilli(),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	out := []NamespaceChargeback{}
	for rows.Next() {
		var ns, team, cc string
		var energyJ, costUSD float64
		var tokens int64
		if err := rows.Scan(&ns, &energyJ, &tokens, &costUSD, &team, &cc); err != nil {
			return nil, err
		}
		if tokens < 0 {
			tokens = 0
		}
		out = append(out, NamespaceChargeback{
			Namespace:         ns,
			EnergyJoulesRaw:   energyJ,
			EnergyJoulesPUE:   energyJ * pue,
			OutputTokens:      uint64(tokens),
			CostUSD:           costUSD * pue,
			AttributionMethod: "direct",
			Team:              team,
			CostCentre:        cc,
		})
	}
	return out, rows.Err()
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}
