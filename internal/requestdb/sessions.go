package requestdb

import (
	"context"
	"database/sql"
	"time"
)

// StoredSession holds the web session state, owning account, and expiration time for a session key.
type StoredSession struct {
	Key           string
	CID           string
	RID           string
	RCID          string
	Token         string
	ModelMode     int
	Turns         int
	Account       string
	ContextTokens int
	ToolTokens    int
	ExpiresAt     time.Time
}

// SaveSessions enqueues session upserts to be coalesced with ledger writes in the same commit window without blocking for disk flush.
func (store *Store) SaveSessions(sessions []StoredSession) {
	store.enqueue(write{sessions: sessions})
}

// saveSession inserts or replaces a session within a transaction.
func saveSession(tx *sql.Tx, session StoredSession) error {
	_, err := tx.Exec(`INSERT INTO sessions(key,cid,rid,rcid,token,model_mode,turns,account,context_tokens,tool_tokens,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(key) DO UPDATE SET cid=excluded.cid, rid=excluded.rid, rcid=excluded.rcid, token=excluded.token, model_mode=excluded.model_mode,
turns=excluded.turns, account=excluded.account, context_tokens=excluded.context_tokens, tool_tokens=excluded.tool_tokens, expires_at=excluded.expires_at`,
		session.Key, session.CID, session.RID, session.RCID, session.Token, session.ModelMode, session.Turns, session.Account,
		session.ContextTokens, session.ToolTokens, session.ExpiresAt.UnixMilli())
	return err
}

// Sessions prunes expired sessions and returns the remaining ones.
func (store *Store) Sessions(ctx context.Context, now time.Time) ([]StoredSession, error) {
	store.flush()
	if err := store.PruneSessions(ctx, now); err != nil {
		return nil, err
	}
	rows, err := store.reads.QueryContext(ctx, `SELECT key,cid,rid,rcid,token,model_mode,turns,account,context_tokens,tool_tokens,expires_at FROM sessions`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sessions []StoredSession
	for rows.Next() {
		var session StoredSession
		var expires int64
		if err := rows.Scan(&session.Key, &session.CID, &session.RID, &session.RCID, &session.Token, &session.ModelMode, &session.Turns,
			&session.Account, &session.ContextTokens, &session.ToolTokens, &expires); err != nil {
			return nil, err
		}
		session.ExpiresAt = time.UnixMilli(expires)
		sessions = append(sessions, session)
	}
	return sessions, rows.Err()
}

// PruneSessions deletes sessions whose expiration time is before now.
func (store *Store) PruneSessions(ctx context.Context, now time.Time) error {
	_, err := store.db.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at < ?`, now.UnixMilli())
	return err
}
