package retecloud

import (
	"testing"
	"time"
)

// A query whose peer changed nick while the phone was away: the DM it sent first is stored under
// the old nick, the NICK under the new one. The phone's next bootstrap lists the query under the
// new name, and its unread count includes the DM (Rete A3468: the badge said nothing).

func TestRenamedQueryCountsTheLinesUnderItsOldNick(t *testing.T) {
	e := newTestEnv(t, "undernet")
	sid := e.sid("undernet")
	away := e.dial(false)
	away.authenticate("ios-away")
	away.liteSync(sid, "ios-away", nil)
	away.ws.Close() // the phone goes away

	e.feed("undernet", ":bob!b@h PRIVMSG me :are you there?") // opens bob's query on the device
	e.feed("undernet", ":bob!b@h NICK :Robert")
	time.Sleep(100 * time.Millisecond)

	back := e.dial(false)
	back.authenticate("ios-away")
	_, frames := back.liteSync(sid, "ios-away", nil)
	bufs := liteBuffers(t, successData(t, frames))
	robert, ok := bufs["Robert"]
	if !ok || robert["renamed_from"] != "bob" {
		t.Fatalf("bootstrap buffers = %v, want Robert renamed_from bob", bufs)
	}
	if robert["unread"] != float64(1) || robert["highlights"] != float64(1) {
		t.Fatalf("Robert = %v, want the DM from before the nick change counted (unread 1, highlights 1)", robert)
	}
	if _, ok := bufs["bob"]; ok {
		t.Fatalf("the old name is listed: %v", bufs)
	}
}

func TestRenamedQueryDoesNotCountTheNextHolderOfTheOldNick(t *testing.T) {
	e := newTestEnv(t, "undernet")
	sid := e.sid("undernet")
	away := e.dial(false)
	away.authenticate("ios-away")
	away.liteSync(sid, "ios-away", nil)
	away.ws.Close()

	e.feed("undernet", ":bob!b@h PRIVMSG me :are you there?")
	e.feed("undernet", ":bob!b@h NICK :Robert")
	e.feed("undernet", ":bob!x@other PRIVMSG me :I am the new bob") // someone else, same nick
	time.Sleep(100 * time.Millisecond)

	back := e.dial(false)
	back.authenticate("ios-away")
	_, frames := back.liteSync(sid, "ios-away", nil)
	bufs := liteBuffers(t, successData(t, frames))
	if r := bufs["Robert"]; r == nil || r["unread"] != float64(1) {
		t.Fatalf("Robert = %v, want only its own DM (unread 1)", r)
	}
	if b := bufs["bob"]; b == nil || b["unread"] != float64(1) {
		t.Fatalf("bob = %v, want the new bob's query with its one line", b)
	}
}
