package retecloud

import (
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// A channel's NOTICE/PRIVMSG lines from another user (a services bot), with joins and quits
// around them, reach a lite device that does not read them before its app is relaunched. On the
// next launch the device holds the rows already, so its subscription resumes after the newest of
// them (after_id) and the answer carries no rows: the only id of the channel that launch learns
// is the bootstrap's read_id. A read_cursor at that read_id is the marker the bouncer already
// holds — accepted, nothing moves, and the channel is unread again on every launch. Only a
// read_cursor at the newest id the bouncer delivered for the channel (in the earlier launch)
// clears it. This pins the bouncer's half: which id clears the channel, and that the resume
// answer gives the device nothing newer to name.
func TestRelaunchReadNeedsTheNewestDeliveredID(t *testing.T) {
	t.Run("network at boot", func(t *testing.T) {
		relaunchRead(t, newTestEnv(t, "undernet"))
	})
	t.Run("network added at runtime", func(t *testing.T) {
		// A network added while the module runs, with a newer id than an older one's.
		e := newTestEnv(t, "older")
		id := e.addNetwork("undernet")
		e.srv.NetworkChanged(wire.NetworkEvent{Network: id, Name: "undernet", State: wire.NetRegistered, Nick: "me", Change: wire.ChangeAdded})
		relaunchRead(t, e)
	})
}

func relaunchRead(t *testing.T, e *testEnv) {
	e.feed("undernet", ":me!u@h JOIN #opers", ":srv.example 353 me = #opers :me @EuWorld peer",
		":srv.example 366 me #opers :End of /NAMES list.")
	e.knownDevice("ios-a", "undernet") // not a first sync: unread lines stay unread until read
	sid := e.sid("undernet")

	// Launch 1: the channel is read up to here (as the phone would, at the newest row).
	c := e.dial(false)
	c.authenticate("ios-a")
	c.liteSync(sid, "ios-a", nil)
	readTo := lastStoredID(t, e, "undernet", "#opers")
	mark := c.count()
	rid := c.request("read_cursor", map[string]any{"buffer": "#opers", "last_message_id": readTo}, sid)
	if f := c.waitFor(mark, 5*time.Second, reply(rid, "read_cursor_success", "read_cursor_error")); f["type"] != "read_cursor_success" {
		t.Fatalf("first read_cursor = %v", f)
	}

	// Lines arrive while the channel is subscribed, and are not read before the app goes away.
	mark = c.count()
	rid = c.request("subscribe_buffer", map[string]any{"buffer": "#opers", "history": 50, "after_id": readTo}, sid)
	c.waitFor(mark, 5*time.Second, reply(rid, "subscribe_buffer_success"))
	mark = c.count()
	e.feedSpaced("undernet",
		":EuWorld!e@services.example NOTICE #opers :[INFO] module::ccontrol: INVITE #a",
		":peer2!p@h JOIN #opers",
		":peer2!p@h QUIT :gone",
		":EuWorld!e@services.example PRIVMSG #opers :[INFO] module::ccontrol: INVITE #b",
		":peer3!p@h JOIN #opers",
		":EuWorld!e@services.example NOTICE #opers :[INFO] module::ccontrol: INVITE #c",
	)
	var ids []float64
	for deadline := time.Now().Add(5 * time.Second); len(ids) < 6; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("irc_lines for #opers = %v, want 6", ids)
		}
		ids = irclinesFor(c, mark, "#opers")
	}
	delivered := ids[len(ids)-1] // the newest id an irc_line delivered as #opers's
	if want := float64(lastStoredID(t, e, "undernet", "#opers")); delivered != want {
		t.Fatalf("newest delivered id = %v, want the newest stored %v", delivered, want)
	}
	c.ws.Close()

	// Launch 2: three unread lines, the divider at read_id.
	c = e.dial(false)
	c.authenticate("ios-a")
	_, frames := c.liteSync(sid, "ios-a", nil)
	b := bootstrapBuffer(successData(t, frames), "#opers")
	if b == nil || b["unread"] != float64(3) || b["read_id"] != float64(readTo) {
		t.Fatalf("#opers on relaunch = %v, want 3 unread and read_id %d", b, readTo)
	}
	// The subscription resumes after the rows the device holds: no rows, so no ids.
	mark = c.count()
	rid = c.request("subscribe_buffer", map[string]any{"buffer": "#opers", "history": 50, "after_id": delivered}, sid)
	sub := c.waitFor(mark, 5*time.Second, reply(rid, "subscribe_buffer_success"))
	if msgs := sub["data"].(map[string]any)["messages"].([]any); len(msgs) != 0 {
		t.Fatalf("resume after the newest held row carried %d rows, want none", len(msgs))
	}

	// A read_cursor at read_id (the only id of #opers this launch learned) changes nothing.
	mark = c.count()
	rid = c.request("read_cursor", map[string]any{"buffer": "#opers", "last_message_id": readTo}, sid)
	if f := c.waitFor(mark, 5*time.Second, reply(rid, "read_cursor_success", "read_cursor_error")); f["type"] != "read_cursor_success" {
		t.Fatalf("read_cursor at read_id = %v", f)
	}
	_, frames = c.liteSync(sid, "ios-a", nil)
	if b := bootstrapBuffer(successData(t, frames), "#opers"); b == nil || b["unread"] != float64(3) {
		t.Fatalf("#opers after a read_cursor at read_id = %v, want still 3 unread", b)
	}

	// A read_cursor at the newest id delivered for #opers clears it, on this sync and the next.
	mark = c.count()
	rid = c.request("read_cursor", map[string]any{"buffer": "#opers", "last_message_id": delivered}, sid)
	if f := c.waitFor(mark, 5*time.Second, reply(rid, "read_cursor_success", "read_cursor_error")); f["type"] != "read_cursor_success" {
		t.Fatalf("read_cursor at the newest delivered id = %v", f)
	}
	_, frames = c.liteSync(sid, "ios-a", nil)
	if b := bootstrapBuffer(successData(t, frames), "#opers"); b == nil || b["unread"] != nil || b["read_id"] != delivered {
		t.Fatalf("#opers after reading to the newest delivered id = %v, want no unread and read_id %v", b, delivered)
	}
}

// irclinesFor returns the ids of the irc_line frames since from stored under buffer.
func irclinesFor(c *wsClient, from int, buffer string) []float64 {
	var ids []float64
	for _, f := range c.since(from) {
		if f["type"] != "irc_line" {
			continue
		}
		d := f["data"].(map[string]any)
		if d["buffer"] == buffer {
			if id, ok := d["id"].(float64); ok {
				ids = append(ids, id)
			}
		}
	}
	return ids
}
