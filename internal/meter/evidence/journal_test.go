package evidence

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestJournalDurableIdempotentAndScoped(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "evidence.db")
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	value := map[string]any{"tokens": 23, "source": "meter"}
	record, err := journal.Put(ctx, "final", "pod-1", "scope", "run", at, value)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := journal.Put(ctx, "final", "pod-1", "scope", "run", at, value)
	if err != nil || repeated.Digest != record.Digest {
		t.Fatalf("same final proof was not idempotent: %+v %v", repeated, err)
	}
	if _, err := journal.Put(ctx, "final", "pod-1", "scope", "run", at,
		map[string]any{"tokens": 24}); !errors.Is(err, ErrConflict) {
		t.Fatalf("overwriting acknowledged evidence must fail: %v", err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	saved, err := journal.Get(ctx, "final", "pod-1", "scope", "run")
	if err != nil || saved.Digest != record.Digest {
		t.Fatalf("evidence did not survive reopen: %+v %v", saved, err)
	}
	records, err := journal.List(ctx, "scope", "run", "")
	if err != nil || len(records) != 1 {
		t.Fatalf("duplicate evidence or replay failure: %+v %v", records, err)
	}
	if _, err := journal.Get(ctx, "final", "pod-1", "scope", "another-run"); err == nil {
		t.Fatal("cross-run evidence returned")
	}
	if _, err := journal.Put(ctx, "final", "pod-1", "scope", "another-run", at, value); err != nil {
		t.Fatal(err)
	}
}

func TestJournalDoesNotAcknowledgeCorruptionOrFailedWrites(t *testing.T) {
	journal, err := Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := journal.Put(ctx, "final", "pod", "scope", "run", time.Now(), map[string]int{"tokens": 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.db.Exec(`UPDATE meter_evidence SET record_json=replace(record_json,'"tokens":1','"tokens":2')`); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Get(ctx, "final", "pod", "scope", "run"); err == nil {
		t.Fatal("corrupt evidence was accepted")
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := journal.Put(ctx, "final", "pod-2", "scope", "run", time.Now(), 2); err == nil {
		t.Fatal("failed commit was acknowledged")
	}
}

func TestJournalConcurrentDuplicateHasOneRecord(t *testing.T) {
	journal, err := Open(filepath.Join(t.TempDir(), "evidence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	at := time.Now().UTC()
	var group sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		group.Go(func() {
			_, err := journal.Put(context.Background(), "final", "pod", "scope", "run", at, 123)
			errs <- err
		})
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	rows, err := journal.List(context.Background(), "scope", "run", "final")
	if err != nil || len(rows) != 1 {
		t.Fatalf("not exactly one acknowledged final record: %d %v", len(rows), err)
	}
}
