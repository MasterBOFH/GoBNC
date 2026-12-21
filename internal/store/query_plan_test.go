package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// planOf returns SQLite's query plan for query (one buffer's filter in place of %s), one
// detail line per step.
func planOf(t *testing.T, s *Store, query string) string {
	t.Helper()
	q := "EXPLAIN QUERY PLAN " + fmt.Sprintf(query, "network_id=? AND target=?")
	args := make([]any, strings.Count(q, "?"))
	for i := range args {
		args[i] = 1
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

// TestIDQueriesUseTargetIDIndex: every id-ordered read of one buffer walks
// idx_messages_target_id instead of sorting the buffer's whole history (a temp B-tree), which
// cost a 300k-line buffer about 200 ms per query on a small bouncer.
func TestIDQueriesUseTargetIDIndex(t *testing.T) {
	s := openTemp(t)
	queries := map[string]string{
		"newest line":        sqlNewestLine,
		"unread, never read": unreadLinesSQL(false),
		"messages before":    sqlMessagesBefore,
		"messages after":     sqlMessagesAfter,
		"messages between":   sqlMessagesBetween,
		"messages latest":    sqlMessagesLatest,
		"has message before": sqlMessageBefore,
		"has message after":  sqlMessageAfter,
	}
	for name, q := range queries {
		plan := planOf(t, s, q)
		if !strings.Contains(plan, "idx_messages_target_id") || strings.Contains(plan, "TEMP B-TREE") {
			t.Errorf("%s: want a walk of idx_messages_target_id with no sort, plan:\n%s", name, plan)
		}
	}
}

// TestUnreadSinceMarkerRangesOverTime: with a read marker, the unread query ranges over the
// time index (the few lines after the marker), never a backwards walk of the whole buffer by id.
func TestUnreadSinceMarkerRangesOverTime(t *testing.T) {
	s := openTemp(t)
	plan := planOf(t, s, unreadLinesSQL(true))
	if !strings.Contains(plan, "idx_messages_target_time (network_id=? AND target=? AND time>?)") {
		t.Errorf("want a time range on idx_messages_target_time, plan:\n%s", plan)
	}
}

// TestMaxMessageIDReadsNetworkIDIndex: a network's newest id (every module snapshot, under the
// Session's bus lock) is the last entry of idx_messages_network_id. Without that index SQLite
// reads every index entry of the network: about 200 ms for 4M lines on a fast machine, on each
// sync_session and subscribe_buffer.
func TestMaxMessageIDReadsNetworkIDIndex(t *testing.T) {
	s := openTemp(t)
	var lines []string
	rows, err := s.db.Query("EXPLAIN QUERY PLAN "+sqlMaxMessageID, 1)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, detail)
	}
	rows.Close()
	plan := strings.Join(lines, "\n")
	if !strings.Contains(plan, "idx_messages_network_id") {
		t.Errorf("want idx_messages_network_id, plan:\n%s", plan)
	}
}

// TestIDAtOrBeforeReadsOnlyLinesAfterTheTime: a read marker's id (read_markers.get, once per
// buffer in a lite bootstrap) walks the buffer's ids down to the marker and stops; it does not
// read the buffer's history before it. Measured against the same rows' MAX(id), which reads all
// of it: with the marker near the end of a large buffer, the walk is far cheaper.
func TestIDAtOrBeforeReadsOnlyLinesAfterTheTime(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	nid, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 1, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	const rows = 100000
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ins, err := tx.Prepare(`INSERT INTO messages (network_id, target, time, command, raw) VALUES (?, '#c', ?, 'PRIVMSG', 'x')`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < rows; i++ {
		if _, err := ins.Exec(nid, formatTime(t0.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	marker := t0.Add((rows - 10) * time.Second) // ten unread lines
	fastest := func(f func() int64) (time.Duration, int64) {
		best, got := time.Duration(1<<62), int64(0)
		for range 5 {
			start := time.Now()
			got = f()
			best = min(best, time.Since(start))
		}
		return best, got
	}
	walk, id := fastest(func() int64 {
		id, err := s.IDAtOrBefore(ctx, nid, "#c", marker)
		if err != nil {
			t.Fatal(err)
		}
		return id
	})
	full, want := fastest(func() int64 {
		var id int64
		if err := s.db.QueryRow(`SELECT MAX(id) FROM messages WHERE network_id=? AND target='#c' AND time<=?`, nid, formatTime(marker)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	})
	if id != want {
		t.Fatalf("IDAtOrBefore = %d, want %d", id, want)
	}
	if walk*10 > full {
		t.Errorf("IDAtOrBefore took %v, the full read %v: want it to read only the lines after the marker", walk, full)
	}
}

// TestIDAtOrBeforeOutOfOrderTimes: the newest id at or before the time, not the id of the
// newest time: a line stored late with an older time (a playback) still counts by its id.
func TestIDAtOrBeforeOutOfOrderTimes(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	nid, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 1, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var ids []int64
	for _, sec := range []int{10, 30, 20} {
		id, err := s.InsertMessage(ctx, Message{NetworkID: nid, Target: "#c", Time: t0.Add(time.Duration(sec) * time.Second),
			Command: "PRIVMSG", Raw: "x"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, c := range []struct {
		sec  int
		want int64
	}{{5, 0}, {15, ids[0]}, {25, ids[2]}, {35, ids[2]}} {
		got, err := s.IDAtOrBefore(ctx, nid, "#c", t0.Add(time.Duration(c.sec)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if got != c.want {
			t.Errorf("IDAtOrBefore(+%ds) = %d, want %d", c.sec, got, c.want)
		}
	}
}
