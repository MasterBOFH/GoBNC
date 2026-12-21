package module

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/config"
	"github.com/MasterBOFH/GoBNC/internal/session"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// unregisteredSendFixture is a module with a virtual client attached to network 11, whose
// Session runs (started) but is not registered with the ircd, with a BNC handler that answers
// any command with one line naming it.
func unregisteredSendFixture(t *testing.T) (*testConn, *session.Session) {
	t.Helper()
	sess := session.New(store.Network{ID: 11, Name: "net", Nick: "me"}, nil, nil, nil, nil)
	sess.SetAdmin(func(args []string) ([]string, error) {
		return []string{"bnc answered " + strings.Join(args, " ")}, nil
	})
	if sess.Registered() {
		t.Fatal("fixture session is registered")
	}
	be := &fakeBackend{ready: true, sessions: map[int64]*session.Session{11: sess}}
	_, path := startServer(t, []config.ModuleConfig{{Name: "rc", Features: []string{"events", "clients", "send"}}}, be)
	tc := dialModule(t, path)
	tc.hello("rc", "events", "clients", "send")
	tc.call(wire.MethodClientsAttach, wire.ClientParams{Network: 11, Client: "ws1"}, nil)
	return tc, sess
}

// A BNC line is answered by the bouncer itself, so a module's virtual client can use it while
// the network is not registered, as an IRC client attached to that network can.
func TestSendLineBNCOnUnregisteredNetworkIsAnswered(t *testing.T) {
	tc, _ := unregisteredSendFixture(t)
	if code := tc.callErr(wire.MethodSendLine, wire.SendLineParams{Network: 11, Client: "ws1", Line: "BNC status"}); code != "" {
		t.Fatalf("BNC on an unregistered network: code %q, want success", code)
	}
	var ev wire.ClientLineEvent
	if err := json.Unmarshal(tc.nextEvent(wire.EventClientLine), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Client != "ws1" || !strings.Contains(ev.Raw, "NOTICE") || !strings.Contains(ev.Raw, "bnc answered status") {
		t.Fatalf("client_line = %+v, want the BNC notice", ev)
	}
}

// A line for the ircd on an unregistered network is refused as not_connected, not as the
// brain's not_ready (which a module reports as the bouncer reloading).
func TestSendLineUplinkBoundOnUnregisteredNetworkIsNotConnected(t *testing.T) {
	tc, _ := unregisteredSendFixture(t)
	if code := tc.callErr(wire.MethodSendLine, wire.SendLineParams{Network: 11, Client: "ws1", Line: "PRIVMSG #c :x"}); code != wire.CodeNotConnected {
		t.Fatalf("PRIVMSG on an unregistered network: code %q, want %q", code, wire.CodeNotConnected)
	}
}

// A stopped network has no Session at all (an IRC client cannot attach to it either), so every
// send.line, BNC included, stays not_found.
func TestSendLineOnStoppedNetworkIsNotFound(t *testing.T) {
	be := &fakeBackend{ready: true, sessions: map[int64]*session.Session{}}
	_, path := startServer(t, []config.ModuleConfig{{Name: "rc", Features: []string{"events", "clients", "send"}}}, be)
	tc := dialModule(t, path)
	tc.hello("rc", "events", "clients", "send")
	for _, line := range []string{"BNC status", "PRIVMSG #c :x"} {
		if code := tc.callErr(wire.MethodSendLine, wire.SendLineParams{Network: 12, Client: "ws1", Line: line}); code != wire.CodeNotFound {
			t.Fatalf("%q on a stopped network: code %q, want not_found", line, code)
		}
	}
}
