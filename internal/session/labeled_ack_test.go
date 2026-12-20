package session

import (
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/store"
)

// An ACK is only ever the answer to a command the client itself labeled
// (labeled-response). GoBNC labels uplink requests whenever the uplink has
// labeled-response, so an ACK can come back for a client that never
// negotiated the cap, or never sent a label: such a client must not get it.

func ackSession(t *testing.T) (*Session, *fakeDL, *fakeDL) {
	t.Helper()
	s := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	plain := &fakeDL{id: "plain", caps: map[string]bool{"message-tags": true}}
	lr := &fakeDL{id: "lr", caps: map[string]bool{"message-tags": true, "labeled-response": true}}
	_ = s.Attach(plain)
	_ = s.Attach(lr)
	s.mu.Lock()
	s.registered = true
	s.self.Nick = "me"
	s.mu.Unlock()
	plain.clearSent()
	lr.clearSent()
	return s, plain, lr
}

func countACK(d *fakeDL) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, m := range d.sent {
		if m.Command == "ACK" {
			n++
		}
	}
	return n
}

func TestLabeledACKNotSentToClientWithoutLabeledResponse(t *testing.T) {
	s, plain, lr := ackSession(t)
	up, _, _ := s.tracker.Begin(BeginOpts{Client: plain.ID(), Cmd: "MODE", PreferLabel: true})
	s.HandleMessage(irc.Message{Tags: map[string]string{"label": up}, Source: "srv", Command: "ACK"})
	if n := countACK(plain); n != 0 {
		t.Fatalf("client without labeled-response got %d ACK: %+v", n, plain.sent)
	}
	if n := countACK(lr); n != 0 {
		t.Fatalf("other client got %d ACK", n)
	}
}

func TestLabeledACKNotSentWhenClientSentNoLabel(t *testing.T) {
	s, _, lr := ackSession(t)
	up, _, _ := s.tracker.Begin(BeginOpts{Client: lr.ID(), Cmd: "MODE", PreferLabel: true})
	s.HandleMessage(irc.Message{Tags: map[string]string{"label": up}, Source: "srv", Command: "ACK"})
	if n := countACK(lr); n != 0 {
		t.Fatalf("client that sent no label got %d ACK: %+v", n, lr.sent)
	}
}

func TestLabeledACKKeepsClientLabel(t *testing.T) {
	s, plain, lr := ackSession(t)
	up, _, _ := s.tracker.Begin(BeginOpts{Client: lr.ID(), Cmd: "MODE", ClientLabel: "abc", PreferLabel: true})
	s.HandleMessage(irc.Message{Tags: map[string]string{"label": up}, Source: "srv", Command: "ACK"})
	if n := countACK(lr); n != 1 {
		t.Fatalf("labeling client: want 1 ACK, got %d: %+v", n, lr.sent)
	}
	if got, _ := lr.sent[0].Tag("label"); got != "abc" {
		t.Fatalf("ACK label=%q want abc", got)
	}
	if n := countACK(plain); n != 0 {
		t.Fatalf("other client got %d ACK", n)
	}
}

func TestUnmatchedACKGoesToNobody(t *testing.T) {
	s, plain, lr := ackSession(t)
	s.HandleMessage(irc.Message{Tags: map[string]string{"label": "nobody-knows"}, Source: "srv", Command: "ACK"})
	if n := countACK(plain) + countACK(lr); n != 0 {
		t.Fatalf("unmatched ACK broadcast: plain %+v lr %+v", plain.sent, lr.sent)
	}
}

func TestSelfEchoACKNotSentWithoutClientLabel(t *testing.T) {
	s, plain, _ := ackSession(t)
	up := s.registerSelfEcho(plain.ID(), "x1")
	s.HandleMessage(irc.Message{Tags: map[string]string{"label": up}, Source: "srv", Command: "ACK"})
	if n := countACK(plain); n != 0 {
		t.Fatalf("self-echo ACK to client without labeled-response: %+v", plain.sent)
	}
}

// TestUplinkLabelNeverReachesClients: the label on an uplink reply is
// GoBNC's own (L1, L2, …). A client gets its own label back or none, never
// the bouncer's, whether or not it negotiated labeled-response.
func TestUplinkLabelNeverReachesClients(t *testing.T) {
	s, plain, lr := ackSession(t)
	whois := func(d *fakeDL, clientLabel string) {
		up, _, _ := s.tracker.Begin(BeginOpts{Client: d.ID(), Cmd: "WHOIS", ClientLabel: clientLabel, PreferLabel: true})
		s.HandleMessage(irc.Message{Tags: map[string]string{"label": up}, Source: "srv", Command: "311", Params: []string{"me", "bob", "u", "h", "*", "Bob"}})
	}
	last := func(d *fakeDL) irc.Message {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.sent[len(d.sent)-1]
	}
	whois(plain, "")
	if l, ok := last(plain).Tag("label"); ok {
		t.Fatalf("client without labeled-response got label %q", l)
	}
	whois(lr, "")
	if l, ok := last(lr).Tag("label"); ok {
		t.Fatalf("client that sent no label got label %q", l)
	}
	whois(lr, "mine")
	if l, _ := last(lr).Tag("label"); l != "mine" {
		t.Fatalf("labeling client: label %q want mine", l)
	}
}
