package store

import (
	"context"
	"database/sql"
)

// RenameBuffer follows a query peer's nick change on every device that has a row for the old
// nick (fromKey, folded), open or closed: the row becomes the new nick's (toKey, display
// toDisplay), keeping is_open and closed_at_id. A device that already has a row for toKey keeps
// both as they are (owner ruling, "keep both"): nothing changes there. renamed_from keeps the
// name the device's last sync listed it under: an earlier, unreported renamed_from of the old
// row, else the old row's display (a case-only change, fromKey == toKey, sets none). It returns
// the client_ids whose rows were renamed and whether some device kept both. When no device kept
// both and some row was renamed, the shared read marker moves from fromKey to toKey too, unless
// toKey has its own.
func (s *Store) RenameBuffer(ctx context.Context, networkID int64, fromKey, toKey, toDisplay string) (changed []string, keptOld bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	type row struct {
		client, display, renamedFrom string
		open                         bool
		closedAt                     int64
	}
	rows, err := tx.QueryContext(ctx, `SELECT client_id, display, is_open, closed_at_id, renamed_from FROM open_buffers
		WHERE network_id=? AND target=? ORDER BY client_id`, networkID, fromKey)
	if err != nil {
		return nil, false, err
	}
	var from []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.client, &r.display, &r.open, &r.closedAt, &r.renamedFrom); err != nil {
			rows.Close()
			return nil, false, err
		}
		from = append(from, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(from) == 0 {
		return nil, false, err
	}
	now := nowText()
	for _, f := range from {
		if toKey != fromKey {
			var one int
			err := tx.QueryRowContext(ctx, `SELECT 1 FROM open_buffers WHERE client_id=? AND network_id=? AND target=?`,
				f.client, networkID, toKey).Scan(&one)
			if err == nil {
				keptOld = true
				continue
			}
			if !isNoRows(err) {
				return nil, false, err
			}
		}
		renamedFrom := f.renamedFrom
		if renamedFrom == "" && toKey != fromKey {
			renamedFrom = f.display
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM open_buffers WHERE client_id=? AND network_id=? AND target=?`,
			f.client, networkID, fromKey); err != nil {
			return nil, false, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO open_buffers (client_id, network_id, target, display, is_open, closed_at_id, updated_at, renamed_from)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, f.client, networkID, toKey, toDisplay, f.open, f.closedAt, now, renamedFrom); err != nil {
			return nil, false, err
		}
		changed = append(changed, f.client)
	}
	if len(changed) > 0 && !keptOld && toKey != fromKey {
		if _, err := tx.ExecContext(ctx, `UPDATE read_markers SET target=? WHERE network_id=? AND target=?
			AND NOT EXISTS (SELECT 1 FROM read_markers o WHERE o.network_id=? AND o.target=?)`,
			toKey, networkID, fromKey, networkID, toKey); err != nil {
			return nil, false, err
		}
		if err := moveQueryAliases(ctx, tx, networkID, fromKey, toKey); err != nil {
			return nil, false, err
		}
	}
	return changed, keptOld, tx.Commit()
}

// moveQueryAliases records, with the read marker's move, that toKey's query was fromKey's: the
// lines stored under fromKey so far (up to its newest id) are the query's from before the
// change, and so are fromKey's own earlier names. An alias equal to toKey (a rename back to an
// earlier name) is dropped: those lines are toKey's own again.
func moveQueryAliases(ctx context.Context, tx *sql.Tx, networkID int64, fromKey, toKey string) error {
	var newest sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT MAX(id) FROM messages WHERE network_id=? AND target=?`,
		networkID, fromKey).Scan(&newest); err != nil {
		return err
	}
	stmts := []struct {
		q    string
		args []any
	}{
		{`INSERT INTO query_aliases (network_id, target, alias, up_to_id)
			SELECT network_id, ?, alias, up_to_id FROM query_aliases WHERE network_id=? AND target=?
			ON CONFLICT(network_id, target, alias) DO UPDATE SET up_to_id=MAX(up_to_id, excluded.up_to_id)`,
			[]any{toKey, networkID, fromKey}},
		{`DELETE FROM query_aliases WHERE network_id=? AND target=?`, []any{networkID, fromKey}},
		{`DELETE FROM query_aliases WHERE network_id=? AND target=? AND alias=?`, []any{networkID, toKey, toKey}},
	}
	if newest.Valid && newest.Int64 > 0 {
		stmts = append(stmts, struct {
			q    string
			args []any
		}{`INSERT INTO query_aliases (network_id, target, alias, up_to_id) VALUES (?, ?, ?, ?)
			ON CONFLICT(network_id, target, alias) DO UPDATE SET up_to_id=MAX(up_to_id, excluded.up_to_id)`,
			[]any{networkID, toKey, fromKey, newest.Int64}})
	}
	for _, st := range stmts {
		if _, err := tx.ExecContext(ctx, st.q, st.args...); err != nil {
			return err
		}
	}
	return nil
}

// QueryAlias is one earlier name of a query: the lines stored under Key with an id up to UpToID
// were the query's before its peer changed nick.
type QueryAlias struct {
	Key    string
	UpToID int64
}

// AliasFloor is the newest id stored under target while it was another query's earlier name
// (moveQueryAliases): those lines are that query's, so target's own start above it. 0 when none.
func (s *Store) AliasFloor(ctx context.Context, networkID int64, target string) (int64, error) {
	var floor sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT MAX(up_to_id) FROM query_aliases WHERE network_id=? AND alias=?`,
		networkID, target).Scan(&floor)
	return floor.Int64, err
}

// QueryAliases lists target's earlier names (moveQueryAliases), oldest record first.
func (s *Store) QueryAliases(ctx context.Context, networkID int64, target string) ([]QueryAlias, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT alias, up_to_id FROM query_aliases WHERE network_id=? AND target=? ORDER BY rowid`,
		networkID, target)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QueryAlias
	for rows.Next() {
		var a QueryAlias
		if err := rows.Scan(&a.Key, &a.UpToID); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// DeviceHoldsBoth reports whether some device has rows for both keys: a peer's nick change then
// keeps both queries there (RenameBuffer), and the old one shows the change too.
func (s *Store) DeviceHoldsBoth(ctx context.Context, networkID int64, fromKey, toKey string) (bool, error) {
	if fromKey == toKey {
		return false, nil
	}
	return s.exists(ctx, `SELECT 1 FROM open_buffers a JOIN open_buffers b
		ON b.client_id=a.client_id AND b.network_id=a.network_id AND b.target=?
		WHERE a.network_id=? AND a.target=? LIMIT 1`, toKey, networkID, fromKey)
}

// ClearRenamedFrom forgets a row's renamed_from once a sync reported it. A row renamed again
// since the sync read it (a different renamed_from) is left alone.
func (s *Store) ClearRenamedFrom(ctx context.Context, clientID string, networkID int64, target, renamedFrom string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE open_buffers SET renamed_from='' WHERE client_id=? AND network_id=? AND target=? AND renamed_from=?`,
		clientID, networkID, target, renamedFrom)
	return err
}

// HasBufferRows reports whether any device has a row (open or closed) for the buffer.
func (s *Store) HasBufferRows(ctx context.Context, networkID int64, target string) (bool, error) {
	return s.exists(ctx, `SELECT 1 FROM open_buffers WHERE network_id=? AND target=? LIMIT 1`, networkID, target)
}

func isNoRows(err error) bool { return err == sql.ErrNoRows }
