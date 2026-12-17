package requestdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// incrementalVacuum is the PRAGMA auto_vacuum value for incremental vacuuming.
const incrementalVacuum = 2

// applySchema synchronizes the database with schema: drops and rebuilds derived tables whose definitions changed (returning their names), adds missing columns to other existing tables, and drops obsolete objects not in schema.
func applySchema(db *sql.DB, derived ...string) ([]string, error) {
	defined, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	defer defined.Close()
	defined.SetMaxOpenConns(1)
	if _, err := defined.Exec(schema); err != nil {
		return nil, err
	}
	want, wantSQL, err := schemaObjects(defined)
	if err != nil {
		return nil, err
	}
	have, haveSQL, err := schemaObjects(db)
	if err != nil {
		return nil, err
	}
	var rebuilt []string
	for _, name := range derived {
		if want[name] == "table" && have[name] == "table" && normalizeSQL(wantSQL[name]) != normalizeSQL(haveSQL[name]) {
			if _, err := db.Exec(`DROP TABLE IF EXISTS ` + quoteIdentifier(name)); err != nil {
				return nil, err
			}
			delete(have, name)
			rebuilt = append(rebuilt, name)
		}
	}
	for name, kind := range want {
		if kind == "table" && have[name] == "table" && !slices.Contains(derived, name) {
			if err := addMissingColumns(defined, db, name); err != nil {
				return nil, err
			}
		}
	}
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}
	for name, kind := range have {
		if _, ok := want[name]; !ok {
			if _, err := db.Exec(`DROP ` + strings.ToUpper(kind) + ` IF EXISTS ` + quoteIdentifier(name)); err != nil {
				return nil, err
			}
		}
	}
	return rebuilt, nil
}

// normalizeSQL collapses whitespace in SQL definitions to detect structural changes.
func normalizeSQL(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

// schemaObjects returns names, types, and SQL definitions for non-internal tables, indexes, views, and triggers.
func schemaObjects(db *sql.DB) (map[string]string, map[string]string, error) {
	rows, err := db.Query(`SELECT name, type, COALESCE(sql, '') FROM sqlite_master WHERE type IN ('table', 'index', 'view', 'trigger') AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	objects := make(map[string]string)
	defs := make(map[string]string)
	for rows.Next() {
		var name, kind, def string
		if err := rows.Scan(&name, &kind, &def); err != nil {
			return nil, nil, err
		}
		objects[name] = kind
		defs[name] = def
	}
	return objects, defs, rows.Err()
}

// addMissingColumns alters table in db to add any columns present in the reference table in defined.
func addMissingColumns(defined *sql.DB, db *sql.DB, table string) error {
	existing := make(map[string]bool)
	rows, err := db.Query(`SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		return err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return errors.Join(err, rows.Close())
		}
		existing[name] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	rows, err = defined.Query(`SELECT name, type, "notnull", dflt_value FROM pragma_table_info(?)`, table)
	if err != nil {
		return err
	}
	var additions []string
	for rows.Next() {
		var name, kind string
		var notNull bool
		var fallback sql.NullString
		if err := rows.Scan(&name, &kind, &notNull, &fallback); err != nil {
			return errors.Join(err, rows.Close())
		}
		if existing[name] {
			continue
		}
		column := quoteIdentifier(name) + " " + kind
		if notNull {
			column += " NOT NULL"
		}
		if fallback.Valid {
			column += " DEFAULT " + fallback.String
		}
		additions = append(additions, `ALTER TABLE `+quoteIdentifier(table)+` ADD COLUMN `+column)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	for _, addition := range additions {
		if _, err := db.Exec(addition); err != nil {
			return err
		}
	}
	return nil
}

// quoteIdentifier returns a double-quoted SQL identifier.
func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// useIncrementalVacuum switches new or existing databases to INCREMENTAL auto_vacuum and vacuums once so future deletes return free pages via reclaim.
func useIncrementalVacuum(db *sql.DB) error {
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	var mode int
	if err := conn.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		return fmt.Errorf("read auto_vacuum mode: %w", err)
	}
	if mode == incrementalVacuum {
		return nil
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA auto_vacuum = INCREMENTAL`); err != nil {
		return fmt.Errorf("set auto_vacuum mode: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `VACUUM`); err != nil {
		return fmt.Errorf("vacuum database: %w", err)
	}
	return nil
}

// walTruncateFrames is the minimum WAL frame count (~16 MB) before truncating the WAL file.
const walTruncateFrames = 4096

// reclaim returns free pages to the filesystem and runs a passive WAL checkpoint, truncating the WAL when it reaches walTruncateFrames and all frames are checkpointed; incremental_vacuum yields one row per freed page so all rows must be consumed.
func reclaim(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `PRAGMA incremental_vacuum`)
	if err != nil {
		return fmt.Errorf("incremental vacuum: %w", err)
	}
	for rows.Next() {
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return fmt.Errorf("incremental vacuum: %w", err)
	}
	var busy, frames, checkpointed int
	if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &frames, &checkpointed); err != nil {
		return fmt.Errorf("passive WAL checkpoint: %w", err)
	}
	if busy != 0 || frames < walTruncateFrames || checkpointed != frames {
		return nil
	}
	if _, err := db.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		return fmt.Errorf("truncate WAL: %w", err)
	}
	return nil
}
