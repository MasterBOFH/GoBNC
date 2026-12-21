package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// MaxMessageID is the newest messages.id stored for networkID (0 when none). Every module
// snapshot asks it, under the Session's bus lock: it reads the end of idx_messages_network_id
// (sqlMaxMessageID), never the network's whole history.
func (s *Store) MaxMessageID(ctx context.Context, networkID int64) (int64, error) {
	var id sql.NullInt64
	if err := s.db.QueryRowContext(ctx, sqlMaxMessageID, networkID).Scan(&id); err != nil {
		return 0, err
	}
	return id.Int64, nil
}

// HasTarget reports whether any message is stored for (networkID, target); target is the
// folded name historyTargets stores under.
func (s *Store) HasTarget(ctx context.Context, networkID int64, target string) (bool, error) {
	return s.exists(ctx, `SELECT 1 FROM messages WHERE network_id=? AND target=? LIMIT 1`, networkID, target)
}

// sqlMaxMessageID is MaxMessageID's query: the last entry of idx_messages_network_id.
const sqlMaxMessageID = `SELECT MAX(id) FROM messages WHERE network_id=?`

// IDAtOrBefore is the newest message id of (networkID, target) with time ≤ t (0 when none).
// target "*" is the Server buffer (messagesOf), as in the Messages* reads.
func (s *Store) IDAtOrBefore(ctx context.Context, networkID int64, target string, t time.Time) (int64, error) {
	where, args, err := s.messagesOf(ctx, networkID, target)
	if err != nil {
		return 0, err
	}
	var id int64
	err = s.db.QueryRowContext(ctx, fmt.Sprintf(sqlIDAtOrBefore, where), append(args, formatTime(t))...).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return id, err
}

// sqlIDAtOrBefore is IDAtOrBefore's query; %s is messagesOf's buffer filter. It walks the
// buffer's ids down from the newest and stops at the first line at or before the time, so it
// reads only the lines after it (a read marker's unread lines). MAX(id) over the same rows
// read every line of the buffer up to the time, its whole history for a recent marker: one
// read_markers.get per buffer made a lite bootstrap cost the size of the history store.
const sqlIDAtOrBefore = `SELECT id FROM messages INDEXED BY idx_messages_target_id WHERE %s AND time<=? ORDER BY id DESC LIMIT 1`

const idCols = `id, network_id, target, time, msgid, command, source, raw, text`

// queryBuffer runs a query on the rows of the buffer keyed target: query holds "%s" where its
// WHERE clause goes (messagesOf), args follow that clause's own.
func (s *Store) queryBuffer(ctx context.Context, networkID int64, target, query string, args ...any) ([]Message, error) {
	where, wargs, err := s.messagesOf(ctx, networkID, target)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, strings.Replace(query, "%s", where, 1), append(wargs, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func (s *Store) queryIDPage(ctx context.Context, query string, args ...any) ([]Message, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanMessages(rows)
}

func reverseMessages(ms []Message) []Message {
	for i, j := 0, len(ms)-1; i < j; i, j = i+1, j-1 {
		ms[i], ms[j] = ms[j], ms[i]
	}
	return ms
}

// The Messages* queries page one buffer's history by messages.id (the module API's cursor),
// ascending. target is the folded name historyTargets stores under, or "*" for the Server
// buffer: every server-name target of the network together (messagesOf).

// The buffer-scoped id queries; %s is messagesOf's buffer filter. Each walks
// idx_messages_target_id for one target (TestIDQueriesUseTargetIDIndex).
const (
	sqlMessagesBefore  = `SELECT ` + idCols + ` FROM messages WHERE %s AND id<? ORDER BY id DESC LIMIT ?`
	sqlMessagesAfter   = `SELECT ` + idCols + ` FROM messages WHERE %s AND id>? ORDER BY id ASC LIMIT ?`
	sqlMessagesBetween = `SELECT ` + idCols + ` FROM messages WHERE %s AND id>? AND id<? ORDER BY id ASC LIMIT ?`
	sqlMessagesLatest  = `SELECT ` + idCols + ` FROM messages WHERE %s ORDER BY id DESC LIMIT ?`
	sqlMessageBefore   = `SELECT ` + idCols + ` FROM messages WHERE %s AND id<? ORDER BY id DESC LIMIT 1`
	sqlMessageAfter    = `SELECT ` + idCols + ` FROM messages WHERE %s AND id>? ORDER BY id ASC LIMIT 1`
)

// MessagesBefore returns up to limit messages with id < before.
func (s *Store) MessagesBefore(ctx context.Context, networkID int64, target string, before int64, limit int) ([]Message, error) {
	ms, err := s.queryBuffer(ctx, networkID, target, sqlMessagesBefore, before, limit)
	return reverseMessages(ms), err
}

// MessagesAfter returns up to limit messages with id > after.
func (s *Store) MessagesAfter(ctx context.Context, networkID int64, target string, after int64, limit int) ([]Message, error) {
	return s.queryBuffer(ctx, networkID, target, sqlMessagesAfter, after, limit)
}

// MessagesBetween returns up to limit messages with after < id < before, oldest first: the
// gap fill's page, which starts at the gap's older edge.
func (s *Store) MessagesBetween(ctx context.Context, networkID int64, target string, after, before int64, limit int) ([]Message, error) {
	return s.queryBuffer(ctx, networkID, target, sqlMessagesBetween, after, before, limit)
}

// MessagesAround returns up to limit messages centred on id: about half before it, the rest
// from it on.
func (s *Store) MessagesAround(ctx context.Context, networkID int64, target string, id int64, limit int) ([]Message, error) {
	half := limit / 2
	before, err := s.MessagesBefore(ctx, networkID, target, id, half)
	if err != nil {
		return nil, err
	}
	from, err := s.MessagesAfter(ctx, networkID, target, id-1, limit-len(before))
	if err != nil {
		return nil, err
	}
	return append(before, from...), nil
}

// MessagesLatest returns the newest limit messages.
func (s *Store) MessagesLatest(ctx context.Context, networkID int64, target string, limit int) ([]Message, error) {
	ms, err := s.queryBuffer(ctx, networkID, target, sqlMessagesLatest, limit)
	return reverseMessages(ms), err
}

// HasMessageBefore reports whether a message with id < id exists.
func (s *Store) HasMessageBefore(ctx context.Context, networkID int64, target string, id int64) (bool, error) {
	ms, err := s.queryBuffer(ctx, networkID, target, sqlMessageBefore, id)
	return len(ms) > 0, err
}

// HasMessageAfter reports whether a message with id > id exists.
func (s *Store) HasMessageAfter(ctx context.Context, networkID int64, target string, id int64) (bool, error) {
	ms, err := s.queryBuffer(ctx, networkID, target, sqlMessageAfter, id)
	return len(ms) > 0, err
}

func (s *Store) exists(ctx context.Context, query string, args ...any) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, query, args...).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// FirstUnreadID is the oldest message id after the read marker (time > marker; a zero marker
// means none read) and above floorID (a device's closed-at floor); 0 when none.
func (s *Store) FirstUnreadID(ctx context.Context, networkID int64, target string, marker time.Time, floorID int64) (int64, error) {
	where, args, err := s.messagesOf(ctx, networkID, target)
	if err != nil {
		return 0, err
	}
	var id sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT MIN(id) FROM messages WHERE `+where+` AND time>? AND id>?`,
		append(args, formatTime(marker), floorID)...).Scan(&id)
	return id.Int64, err
}

// MessageByID returns one message of networkID by id (nil when none).
func (s *Store) MessageByID(ctx context.Context, networkID, id int64) (*Message, error) {
	ms, err := s.queryIDPage(ctx, `SELECT `+idCols+` FROM messages WHERE network_id=? AND id=?`, networkID, id)
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	return &ms[0], nil
}
