package requestdb

import (
	"context"
)

// PendingChat records a non-temporary web conversation awaiting deletion from account history along with the model mode, variant key, and thinking level used to delete it.
type PendingChat struct {
	CID     string
	Account string
	Mode    int
	Variant string
	Level   int
}

// SavePendingChat inserts or replaces a pending web chat deletion record and commits before returning.
func (store *Store) SavePendingChat(ctx context.Context, chat PendingChat) error {
	_, err := store.db.ExecContext(ctx, `INSERT INTO pending_chats(cid,account,mode,variant,level) VALUES(?,?,?,?,?)
ON CONFLICT(cid) DO UPDATE SET account=excluded.account, mode=excluded.mode, variant=excluded.variant, level=excluded.level`,
		chat.CID, chat.Account, chat.Mode, chat.Variant, chat.Level)
	return err
}

// RemovePendingChat removes a pending web chat record once deleted from upstream history.
func (store *Store) RemovePendingChat(ctx context.Context, cid string) error {
	_, err := store.db.ExecContext(ctx, `DELETE FROM pending_chats WHERE cid=?`, cid)
	return err
}

// PendingChats returns all persisted web chats still awaiting deletion from previous runs.
func (store *Store) PendingChats(ctx context.Context) ([]PendingChat, error) {
	rows, err := store.reads.QueryContext(ctx, `SELECT cid,account,mode,variant,level FROM pending_chats`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var chats []PendingChat
	for rows.Next() {
		var chat PendingChat
		if err := rows.Scan(&chat.CID, &chat.Account, &chat.Mode, &chat.Variant, &chat.Level); err != nil {
			return nil, err
		}
		chats = append(chats, chat)
	}
	return chats, rows.Err()
}
