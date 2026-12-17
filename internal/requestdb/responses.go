package requestdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// ErrNotFound indicates the stored response, file, or video does not exist.
var ErrNotFound = errors.New("record not found")

// StoredResponse holds a stored response object and its input items for the Responses API.
type StoredResponse struct {
	ID         string
	CreatedAt  time.Time
	PreviousID string
	Background bool
	Status     string
	// Response is the full response object JSON.
	Response json.RawMessage
	// Input is the JSON array of input items with IDs.
	Input json.RawMessage
	// Conversation is the conversation ID of the request that generated this response.
	Conversation string
}

// SaveResponse inserts or replaces a stored response.
func (store *Store) SaveResponse(ctx context.Context, response StoredResponse) error {
	if len(response.Input) == 0 {
		response.Input = json.RawMessage("[]")
	}
	_, err := store.db.ExecContext(ctx, `INSERT INTO stored_responses(id,created_at,previous_id,background,status,response,input,conversation) VALUES(?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET status=excluded.status, response=excluded.response, input=excluded.input`,
		response.ID, response.CreatedAt.UnixMilli(), response.PreviousID, response.Background, response.Status, compress(response.Response), compress(response.Input), response.Conversation)
	return err
}

// Response returns a stored response, or ErrNotFound if missing.
func (store *Store) Response(ctx context.Context, id string) (StoredResponse, error) {
	response := StoredResponse{ID: id}
	var created int64
	var body, input []byte
	err := store.reads.QueryRowContext(ctx, `SELECT created_at,previous_id,background,status,response,input FROM stored_responses WHERE id=?`, id).
		Scan(&created, &response.PreviousID, &response.Background, &response.Status, &body, &input)
	if errors.Is(err, sql.ErrNoRows) {
		return StoredResponse{}, ErrNotFound
	}
	if err != nil {
		return StoredResponse{}, err
	}
	response.CreatedAt = time.UnixMilli(created)
	return response, response.decompress(body, input)
}

// ConversationResponses returns all stored responses in a conversation ordered by creation time.
func (store *Store) ConversationResponses(ctx context.Context, conversation string) ([]StoredResponse, error) {
	rows, err := store.reads.QueryContext(ctx, `SELECT id,created_at,previous_id,background,status,response,input FROM stored_responses WHERE conversation=? ORDER BY created_at, rowid`, conversation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var responses []StoredResponse
	for rows.Next() {
		response := StoredResponse{Conversation: conversation}
		var created int64
		var body, input []byte
		if err := rows.Scan(&response.ID, &created, &response.PreviousID, &response.Background, &response.Status, &body, &input); err != nil {
			return nil, err
		}
		response.CreatedAt = time.UnixMilli(created)
		if err := response.decompress(body, input); err != nil {
			return nil, err
		}
		responses = append(responses, response)
	}
	return responses, rows.Err()
}

// DeleteResponse deletes a stored response and returns whether it existed.
func (store *Store) DeleteResponse(ctx context.Context, id string) (bool, error) {
	result, err := store.db.ExecContext(ctx, `DELETE FROM stored_responses WHERE id=?`, id)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	return affected > 0, err
}

// UnfinishedResponses returns background responses with status queued or in_progress.
func (store *Store) UnfinishedResponses(ctx context.Context) ([]StoredResponse, error) {
	rows, err := store.reads.QueryContext(ctx, `SELECT id,created_at,previous_id,background,status,response,input FROM stored_responses WHERE background=1 AND status IN ('queued','in_progress')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var responses []StoredResponse
	for rows.Next() {
		var response StoredResponse
		var created int64
		var body, input []byte
		if err := rows.Scan(&response.ID, &created, &response.PreviousID, &response.Background, &response.Status, &body, &input); err != nil {
			return nil, err
		}
		response.CreatedAt = time.UnixMilli(created)
		if err := response.decompress(body, input); err != nil {
			return nil, err
		}
		responses = append(responses, response)
	}
	return responses, rows.Err()
}

// decompress decompresses the stored response object and input items.
func (response *StoredResponse) decompress(body, input []byte) error {
	var err error
	if body, err = decompress(body); err != nil {
		return err
	}
	if input, err = decompress(input); err != nil {
		return err
	}
	response.Response, response.Input = body, input
	return nil
}
