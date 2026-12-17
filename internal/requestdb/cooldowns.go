package requestdb

import (
	"context"
	"time"
)

// StoredCooldown represents a cooldown for an account or one of its models; empty Model means the whole account.
type StoredCooldown struct {
	Account string
	Model   string
	Until   time.Time
	Reason  string
}

// SaveCooldowns replaces all saved cooldowns with cooldowns in a single transaction.
func (store *Store) SaveCooldowns(ctx context.Context, cooldowns []StoredCooldown) error {
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM cooldowns`); err != nil {
		_ = tx.Rollback()
		return err
	}
	for _, cooldown := range cooldowns {
		if _, err := tx.ExecContext(ctx, `INSERT INTO cooldowns(account,model,until,reason) VALUES(?,?,?,?)`,
			cooldown.Account, cooldown.Model, cooldown.Until.UnixMilli(), cooldown.Reason); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// Cooldowns deletes cooldowns that expired before now and returns the remaining ones.
func (store *Store) Cooldowns(ctx context.Context, now time.Time) ([]StoredCooldown, error) {
	if _, err := store.db.ExecContext(ctx, `DELETE FROM cooldowns WHERE until < ?`, now.UnixMilli()); err != nil {
		return nil, err
	}
	rows, err := store.reads.QueryContext(ctx, `SELECT account,model,until,reason FROM cooldowns`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cooldowns []StoredCooldown
	for rows.Next() {
		var cooldown StoredCooldown
		var until int64
		if err := rows.Scan(&cooldown.Account, &cooldown.Model, &until, &cooldown.Reason); err != nil {
			return nil, err
		}
		cooldown.Until = time.UnixMilli(until)
		cooldowns = append(cooldowns, cooldown)
	}
	return cooldowns, rows.Err()
}
