package session

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// eventsAround returns sink's buffer_open events for buffer key with their positions, and the
// position of the first line event mentioning text.
func eventsAround(sink *recSink, key, text string) (opens []wire.BufferOpenEvent, openIdx []int, lineIdx int) {
	lineIdx = -1
	for i, ev := range sink.events() {
		switch e := ev.(type) {
		case wire.BufferOpenEvent:
			if e.Key == key {
				opens = append(opens, e)
				openIdx = append(openIdx, i)
			}
		case wire.LineEvent:
			if lineIdx < 0 && strings.Contains(e.Raw, text) {
				lineIdx = i
			}
		}
	}
	return
}

func TestDMOpensQueryOnEveryDeviceBeforeItsLine(t *testing.T) {
	s, sink := newEnvelopeSession(t) // peer already has a query in history
	ctx := context.Background()
	_ = s.store.SetDeviceNetwork(ctx, "phone", s.Network.ID, true)
	_ = s.store.SetDeviceNetwork(ctx, "pad", s.Network.ID, true)
	_ = s.store.SetBufferOpen(ctx, "pad", s.Network.ID, "peer", "peer", false, 1) // closed earlier

	feed(s, ":peer!p@h PRIVMSG me :new dm")
	opens, openIdx, lineIdx := eventsAround(sink, "peer", "new dm")
	if len(opens) != 2 || opens[0].Reason != wire.OpenMessage {
		t.Fatalf("buffer_open events = %+v, want one per device", opens)
	}
	for _, i := range openIdx {
		if lineIdx < 0 || i > lineIdx {
			t.Fatalf("buffer_open at %d, line at %d: buffer_open must come first", i, lineIdx)
		}
	}
	line := sink.events()[lineIdx].(wire.LineEvent)
	if floor, _ := s.store.BufferClosedAt(ctx, "pad", s.Network.ID, "peer"); floor != line.Buffers[0].ID-1 {
		t.Fatalf("reopened floor = %d, want %d", floor, line.Buffers[0].ID-1)
	}
}

// CTCP requests and replies, server lines, $mask lines and channel lines (STATUSMSG included)
// open no query; a CTCP ACTION does.
func TestCTCPAndServerLinesDoNotOpenQueries(t *testing.T) {
	s, sink := newEnvelopeSession(t)
	_ = s.store.SetDeviceNetwork(context.Background(), "phone", s.Network.ID, true)
	feed(s, ":carol!c@h PRIVMSG me :\x01VERSION\x01", ":erin!e@h NOTICE me :\x01VERSION Foo 1.0\x01",
		":srv.example PRIVMSG me :from the server", ":srv.example NOTICE me :server notice",
		":oper!o@h NOTICE $*.example :global", ":peer!p@h PRIVMSG #a :channel line",
		":peer!p@h NOTICE #a :channel notice", ":peer!p@h NOTICE @#a :ops notice")
	for _, ev := range sink.events() {
		if e, ok := ev.(wire.BufferOpenEvent); ok {
			t.Fatalf("unexpected buffer_open %+v", e)
		}
	}
	feed(s, ":dave!d@h PRIVMSG me :\x01ACTION waves\x01")
	if opens, _, _ := eventsAround(sink, "dave", "waves"); len(opens) != 1 {
		t.Fatalf("an ACTION should open the query: %+v", opens)
	}
}

// A person's plain NOTICE opens their query on every device, before its line, as a PRIVMSG
// does: one to us opens the sender's query, our own opens the recipient's.
func TestNoticeOpensQueryLikeAPrivmsg(t *testing.T) {
	for _, tc := range []struct{ line, key, display, text string }{
		{":NickServ!s@services. NOTICE me :This nick is registered", "nickserv", "NickServ", "is registered"},
		{":me!u@h NOTICE Bob :our notice", "bob", "Bob", "our notice"},
		{":carol!c@h PRIVMSG me :a message", "carol", "carol", "a message"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			s, sink := newEnvelopeSession(t)
			ctx := context.Background()
			_ = s.store.SetDeviceNetwork(ctx, "phone", s.Network.ID, true)
			_ = s.store.SetDeviceNetwork(ctx, "pad", s.Network.ID, true)
			feed(s, tc.line)
			opens, openIdx, lineIdx := eventsAround(sink, tc.key, tc.text)
			if len(opens) != 2 || opens[0].Reason != wire.OpenMessage || opens[0].Buffer != tc.display {
				t.Fatalf("buffer_open events = %+v, want %s on each device", opens, tc.display)
			}
			for _, i := range openIdx {
				if lineIdx < 0 || i > lineIdx {
					t.Fatalf("buffer_open at %d, line at %d: buffer_open must come first", i, lineIdx)
				}
			}
			line := sink.events()[lineIdx].(wire.LineEvent)
			if len(line.Buffers) != 1 || line.Buffers[0].Key != tc.key || line.Buffers[0].ID <= 0 {
				t.Fatalf("line buffers = %+v, want the query %s with an id", line.Buffers, tc.key)
			}
			rows, err := s.store.ListOpenBuffers(ctx, "phone", s.Network.ID)
			if err != nil || len(rows) != 1 || rows[0].Target != tc.key || !rows[0].Open {
				t.Fatalf("phone rows = %+v (err %v), want %s open", rows, err, tc.key)
			}
		})
	}
}

func TestSeedDeviceOpensQueriesWithUnreadLines(t *testing.T) {
	s, sink := newEnvelopeSession(t) // "peer" query has an unread line
	ctx := context.Background()
	feed(s, ":old!o@h PRIVMSG me :read already")
	if _, _, err := s.store.SetReadMarkerIfNewer(ctx, s.Network.ID, "old", time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	// Devices that existed before these lines got them opened; a brand-new device seeds.
	seeded, err := s.SeedDevice("fresh", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(seeded) != 1 || seeded[0] != "peer" {
		t.Fatalf("seeded = %v, want [peer]", seeded)
	}
	if opens, _, _ := eventsAround(sink, "peer", "\x00"); len(opens) != 1 || opens[0].Reason != wire.OpenSeed || opens[0].ClientID != "fresh" {
		t.Fatalf("seed events = %+v", opens)
	}
	if again, _ := s.SeedDevice("fresh", false); len(again) != 0 {
		t.Fatalf("second seed opened %v", again)
	}
}

// A query whose unread lines are a person's plain notices is seeded as a PRIVMSG's is; one with
// only CTCP replies, a STATUSMSG or a $mask target is not.
func TestSeedSkipsStatusmsgMaskAndCTCPReplyTargets(t *testing.T) {
	s, _ := newEnvelopeSession(t)
	feed(s, ":op!o@h PRIVMSG @#a :ops only", ":oper!o@h PRIVMSG $*.example :global",
		":erin!e@h NOTICE me :\x01VERSION Foo 1.0\x01",
		":NickServ!s@services. NOTICE me :identify", ":Carol!c@h PRIVMSG me :hi")
	_ = s.store.SetBufferOpen(context.Background(), "fresh", s.Network.ID, "carol", "Carol", true, 0) // a row first
	seeded, err := s.SeedDevice("fresh", false)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, b := range seeded {
		got[b] = true
	}
	if !got["peer"] || !got["NickServ"] || got["op"] || got["oper"] || got["erin"] || len(seeded) != 3 {
		t.Fatalf("seeded = %v, want peer, NickServ and Carol only", seeded)
	}
}

// A real nick "Server" with an unread line is an ordinary query a new device seeds (keyed
// "server"); the Server buffer (keyed "*") is never seeded as a query.
func TestSeedOpensANickServerQueryButNotTheServerBuffer(t *testing.T) {
	s, _ := newEnvelopeSession(t)
	feed(s, ":srv.example NOTICE me :*** Notice -- snotice", ":oper!o@h NOTICE $*.example :global",
		":Server!s@h PRIVMSG me :hi from a nick")
	seeded, err := s.SeedDevice("fresh", false)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, b := range seeded {
		got[b] = true
	}
	if !got["peer"] || !got["Server"] || got[wire.ServerBufferKey] || len(seeded) != 2 {
		t.Fatalf("seeded = %v, want peer and the query Server", seeded)
	}
	rows, err := s.store.ListOpenBuffers(context.Background(), "fresh", s.Network.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Target == wire.ServerBufferKey || (r.Display == "Server" && r.Target != "server") {
			t.Fatalf("open row %+v: the query Server is keyed server and * is never a row", r)
		}
	}
}
