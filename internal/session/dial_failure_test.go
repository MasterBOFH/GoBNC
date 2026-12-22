package session

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/internal/testutil"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// The keeper's report of a dial whose TLS handshake failed, as seen live on a newly added network.
const tlsDialErr = "tls: failed to verify certificate: x509: cannot validate certificate for 192.0.2.10 because it doesn't contain any IP SANs"

// A newly added network whose first dial fails never sends a line: the session used to stay
// "connecting", and neither an attached IRC client nor a module heard anything while the brain
// redialed. Now the attempt is a failed connection like any other: IRC clients get the
// "Uplink connection failed" NOTICE (one per attempt, as for a failed registration), the
// session goes down with the reason, the state hook is told, and the Server buffer holds one
// State row naming the reason for the outage, however many attempts fail.
func TestDialFailureTellsClientsAndStoresOneStateRow(t *testing.T) {
	db := testutil.TempStore(t)
	nid, err := db.UpsertNetwork(context.Background(), store.Network{Name: "n", Host: "h", Port: 1, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	s := New(store.Network{ID: nid, Name: "n", Nick: "me"}, db, history.New(db), nil, nil)
	var mu sync.Mutex
	var told []string
	s.SetStateHook(func(state string) { mu.Lock(); told = append(told, state); mu.Unlock() })
	d := &fakeDL{id: "irc", caps: map[string]bool{}}
	_ = s.Attach(d)
	d.clearSent()
	if st := s.State(); st != wire.NetConnecting {
		t.Fatalf("fresh session state = %q", st)
	}

	s.HandleDialFailure(errors.New(tlsDialErr))
	s.HandleDialFailure(errors.New(tlsDialErr)) // the redial fails the same way

	want := "Uplink connection failed: " + tlsDialErr + ". Retrying..."
	sent := d.snapshot()
	if len(sent) != 2 || sent[0].Command != "NOTICE" || sent[0].Trailing() != want || sent[1].Trailing() != want {
		t.Fatalf("IRC client got %+v, want two NOTICEs %q", sent, want)
	}
	if st := s.State(); st != wire.NetDisconnected {
		t.Fatalf("state = %q, want %q", st, wire.NetDisconnected)
	}
	if got := s.StateMessage(wire.NetDisconnected); got != tlsDialErr {
		t.Fatalf("StateMessage = %q", got)
	}
	mu.Lock()
	if len(told) == 0 || told[0] != wire.NetDisconnected {
		t.Fatalf("state hook told %v", told)
	}
	mu.Unlock()

	rows, err := db.MessagesLatest(context.Background(), nid, store.ServerRowsTarget, 50)
	if err != nil {
		t.Fatal(err)
	}
	var states []stateRow
	for _, r := range rows {
		if r.Command == wire.HistoryStateCommand {
			var row stateRow
			if err := json.Unmarshal([]byte(r.Text), &row); err != nil {
				t.Fatal(err)
			}
			states = append(states, row)
		}
	}
	if len(states) != 1 || states[0].Connected || states[0].Message != tlsDialErr {
		t.Fatalf("State rows = %+v, want one disconnected row naming the TLS failure", states)
	}
	if s.StateRowTime(wire.NetDisconnected) != states[0].Timestamp {
		t.Fatalf("StateRowTime %q, row %q", s.StateRowTime(wire.NetDisconnected), states[0].Timestamp)
	}
}

// What an IRC client attached while the uplink registers is told, beside the rows modules now
// get: the server's notices before 001 (relayed live, as ever), not the 433 the nick ladder
// swallows (it is relayed only when the ladder gives up), then the burst. The Server buffer's
// module-only rows hold the notices and the 433 too, in the uplink's order.
func TestPreRegistrationLinesForIRCClientsAndServerRows(t *testing.T) {
	db := testutil.TempStore(t)
	nid, err := db.UpsertNetwork(context.Background(), store.Network{Name: "n", Host: "h", Port: 1, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	s := New(store.Network{ID: nid, Name: "n", Nick: "me"}, db, history.New(db), nil, nil)
	d := &fakeDL{id: "irc", caps: map[string]bool{}}
	_ = s.Attach(d)
	d.clearSent()
	feed(s, "NOTICE AUTH :*** Looking up your hostname",
		"NOTICE AUTH :*** Couldn't look up your hostname",
		":irc.example 433 * me :Nickname is already in use.",
		":irc.example 001 me_ :Welcome")

	var irc []string
	for _, m := range d.snapshot() {
		irc = append(irc, m.Command)
	}
	if want := []string{"NOTICE", "NOTICE", "001"}; len(irc) < 3 || irc[0] != want[0] || irc[1] != want[1] || irc[len(irc)-1] != "001" {
		t.Fatalf("IRC client got %v, want the two notices then (after any self NICK) 001", irc)
	}
	for _, c := range irc {
		if c == "433" {
			t.Fatalf("IRC client got the swallowed 433: %v", irc)
		}
	}

	rows, err := db.MessagesLatest(context.Background(), nid, store.ServerRowsTarget, 50)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rows {
		got = append(got, r.Command+" "+r.Text)
	}
	want := []string{"NOTICE *** Looking up your hostname", "NOTICE *** Couldn't look up your hostname",
		"433 Nickname is already in use.", "001 Welcome"}
	if len(got) != len(want) {
		t.Fatalf("Server rows = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Server rows = %q, want %q", got, want)
		}
	}
}

// A dial failure that arrives once a newer connection has sent a line is a stale result for an
// attempt that connection superseded: it must not tear the live connection down.
func TestDialFailureAfterALineIsStale(t *testing.T) {
	s := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	d := &fakeDL{id: "irc", caps: map[string]bool{}}
	_ = s.Attach(d)
	s.HandleLine([]byte(":srv.example NOTICE * :*** Looking up your hostname"), 1)
	d.clearSent()

	s.HandleDialFailure(errors.New("dial tcp 192.0.2.10:6697: connect: connection refused"))

	for _, m := range d.snapshot() {
		if m.Command == "NOTICE" && m.Source == ServerName {
			t.Fatalf("stale dial failure told the client: %+v", m)
		}
	}
	if st := s.State(); st != wire.NetConnecting {
		t.Fatalf("state = %q, want %q", st, wire.NetConnecting)
	}
}
