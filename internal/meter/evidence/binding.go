package evidence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/aitra-ai/energy-compute-coordination-agent/internal/meter/contract"
)

// BindRun freezes the trusted Meter collector's target/nonce before acquisition.
func (j *Journal) BindRun(ctx context.Context, binding contract.Binding) error {
	if err := binding.Validate(); err != nil {
		return err
	}
	record, err := j.Get(ctx, "run-binding", "owner", binding.ScopeID, binding.RunID)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = j.Put(ctx, "run-binding", "owner", binding.ScopeID, binding.RunID, time.Now(), binding)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrConflict) {
			return err
		}
		record, err = j.Get(ctx, "run-binding", "owner", binding.ScopeID, binding.RunID)
	}
	if err != nil {
		return err
	}
	var prior contract.Binding
	if err := json.Unmarshal(record.Body, &prior); err != nil {
		return err
	}
	if prior != binding {
		return ErrConflict
	}
	return nil
}
