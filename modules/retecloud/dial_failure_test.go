package retecloud

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/session"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// addFreshNetwork is a network just added and started: its Session exists but its uplink has
// sent nothing yet (state "connecting"), and the module is told it was added.
func (e *testEnv) addFreshNetwork(name string) *session.Session {
	e.t.Helper()
	id, err := e.be.db.UpsertNetwork(context.Background(), store.Network{Name: name, Host: "h", Port: 1, Nick: "me", Enabled: true})
	if err != nil {
		e.t.Fatal(err)
	}
	n, _ := e.be.db.NetworkByName(context.Background(), name)
	sess := session.New(n, e.be.db, history.New(e.be.db), nil, nil)
	sess.SetStateFeatures(session.StateFeaturesOf(Features))
	sess.SetStateHook(func(state string) { // what internal/server's notifyNetwork does
		e.srv.NetworkChanged(wire.NetworkEvent{Network: id, Name: name, State: state, Nick: sess.Nick(), Change: wire.ChangeState,
			Time: sess.StateRowTime(state), Message: sess.StateMessage(state)})
	})
	e.be.mu.Lock()
	e.be.sessions[id] = sess
	e.be.mu.Unlock()
	e.nets[name] = id
	e.srv.NetworkChanged(wire.NetworkEvent{Network: id, Name: name, State: sess.State(), Nick: "me", Change: wire.ChangeAdded})
	return sess
}

// The owner added a network from the iOS app and it never connected: the bouncer's dial failed
// its TLS handshake and redialed in the background, and the app's Server buffer said nothing.
// Now the lite client following the network gets a state frame naming the reason (the client
// draws it as the Server buffer's disconnect line), every device gets session_state
// "disconnected", and a device that resyncs the Server buffer finds the State row with the same
// reason and instant.
func TestLiteClientSeesWhyANewNetworkDoesNotConnect(t *testing.T) {
	const reason = "tls: failed to verify certificate: x509: cannot validate certificate for 192.0.2.10 because it doesn't contain any IP SANs"
	e := newTestEnv(t)
	sess := e.addFreshNetwork("newnet")
	live := e.syncedClient("ios-live", "newnet")

	mark := live.count()
	sess.HandleDialFailure(errors.New(reason))
	frame := live.waitFor(mark, 5*time.Second, isState(false, false))
	data := frame["data"].(map[string]any)
	if data["message"] != reason {
		t.Fatalf("state frame = %v, want message %q", frame, reason)
	}
	live.waitFor(mark, 5*time.Second, func(f map[string]any) bool {
		d, _ := f["data"].(map[string]any)
		return f["type"] == "session_state" && d["state"] == "disconnected"
	})
	// The redial fails the same way: no second frame (the client already shows the outage).
	mark = live.count()
	sess.HandleDialFailure(errors.New(reason))
	time.Sleep(200 * time.Millisecond)
	for _, f := range live.since(mark) {
		if f["type"] == "state" {
			t.Fatalf("second state frame for the same outage: %v", f)
		}
	}

	away := e.dial(false)
	away.authenticate("ios-away")
	mk := away.count()
	away.liteSync(e.sid("newnet"), "ios-away", map[string]any{
		"subscribe": []any{map[string]any{"buffer": wire.ServerBuffer, "history": 50, "after_id": 0}}})
	page := away.waitFor(mk, 5*time.Second, isType("subscribe_buffer_success"))["data"].(map[string]any)
	var rows []map[string]any
	for _, m := range page["messages"].([]any) {
		row := m.(map[string]any)
		if row["event"] == "State" {
			rows = append(rows, row["event_data"].(map[string]any))
		}
	}
	if len(rows) != 1 || rows[0]["connected"] != false || rows[0]["message"] != reason || rows[0]["timestamp"] != data["timestamp"] {
		t.Fatalf("Server page State rows = %v, want one naming %q at %v", rows, reason, data["timestamp"])
	}
}

// afterTags is a raw line past its leading @tags (the stored time and msgid).
func afterTags(raw string) string {
	if strings.HasPrefix(raw, "@") {
		return raw[strings.Index(raw, " ")+1:]
	}
	return raw
}

// The owner's new network registered after the server's AUTH notices and a nick in use, and the
// app's Server buffer showed none of it: lines before 001 were relayed to IRC clients only (the
// notices) or swallowed by the nick ladder (the 433), neither stored nor sent to modules. Now
// each is a Server-buffer row, sent live to a following lite client in the uplink's order with
// its row id and its own time, served by a later page in the same order, and none of it makes
// the Server buffer unread.
func TestLiteServerBufferShowsTheLinesBeforeRegistration(t *testing.T) {
	e := newTestEnv(t)
	e.addFreshNetwork("newnet")
	live := e.syncedClient("ios-live", "newnet", wire.ServerBuffer)
	mark := live.count()
	e.feedSpaced("newnet",
		"NOTICE AUTH :*** Looking up your hostname",
		":irc.example CAP * LS :multi-prefix",
		"NOTICE AUTH :*** Couldn't look up your hostname",
		":irc.example 433 * me :Nickname is already in use.",
		":irc.example 001 me_ :Welcome",
		":irc.example 004 me_ irc.example v1 i o",
		":irc.example 005 me_ CHANTYPES=# PREFIX=(ov)@+ CASEMAPPING=rfc1459 :ok",
		":irc.example 376 me_ :End")
	live.waitFor(mark, 5*time.Second, isState(true, true))

	want := []string{
		"NOTICE AUTH :*** Looking up your hostname",
		"NOTICE AUTH :*** Couldn't look up your hostname",
		":irc.example 433 * me :Nickname is already in use.",
		":irc.example 001 me_ :Welcome",
		":irc.example 004 me_ irc.example v1 i o",
		":irc.example 005 me_ CHANTYPES=# PREFIX=(ov)@+ CASEMAPPING=rfc1459 :ok",
	}
	var got, times []string
	var lastID float64
	for _, f := range live.since(mark) {
		if f["type"] != "irc_line" {
			continue
		}
		d := f["data"].(map[string]any)
		if d["buffer"] != wire.ServerBuffer {
			t.Fatalf("pre-registration line in buffer %v: %v", d["buffer"], d)
		}
		id, _ := d["id"].(float64)
		if id <= lastID {
			t.Fatalf("live line without a newer row id: %v", d)
		}
		lastID = id
		times = append(times, d["timestamp"].(string))
		got = append(got, afterTags(d["raw"].(string)))
	}
	// 376 ends the MOTD: the lite route sends MOTD replies live only to a /motd that asked; its
	// row is in the page below.
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("live Server lines =\n  %q\nwant\n  %q", got, want)
	}
	for i := 1; i < len(times); i++ {
		prev, err1 := time.Parse(time.RFC3339Nano, times[i-1])
		cur, err2 := time.Parse(time.RFC3339Nano, times[i])
		if err1 != nil || err2 != nil || !cur.After(prev) {
			t.Fatalf("live line times are not each line's own: %v", times)
		}
	}

	away := e.dial(false)
	away.authenticate("ios-away")
	mk := away.count()
	away.liteSync(e.sid("newnet"), "ios-away", map[string]any{
		"subscribe": []any{map[string]any{"buffer": wire.ServerBuffer, "history": 50, "after_id": 0}}})
	page := away.waitFor(mk, 5*time.Second, isType("subscribe_buffer_success"))["data"].(map[string]any)
	var rows []string
	for _, m := range page["messages"].([]any) {
		row := m.(map[string]any)
		ed := row["event_data"].(map[string]any)
		if row["event"] == "State" {
			rows = append(rows, fmt.Sprintf("State registered=%v", ed["registered"]))
			continue
		}
		rows = append(rows, afterTags(ed["raw"].(string)))
	}
	wantRows := append(append([]string{}, want...), ":irc.example 376 me_ :End", "State registered=true")
	if fmt.Sprint(rows) != fmt.Sprint(wantRows) {
		t.Fatalf("Server page =\n  %q\nwant\n  %q", rows, wantRows)
	}
	for _, b := range away.waitFor(0, 5*time.Second, isType("sync_session_success"))["data"].(map[string]any)["buffers"].([]any) {
		if b.(map[string]any)["name"] == wire.ServerBuffer {
			t.Fatalf("Server listed with unread: %v", b)
		}
	}
}
