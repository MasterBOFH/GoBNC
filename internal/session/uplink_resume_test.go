package session

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/store"
)

// resumableSession is a registered session whose uplink negotiated resume
// (and, per resumable, holds a token): #c (topic "old", members @me bob
// carol) and #gone; user mode +i. It has one attached cap-notify client
// that has seen every cap it was offered.
func resumableSession(t *testing.T, resumable bool) (*Session, *fakeDL) {
	t.Helper()
	s := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	s.resumableHook = func() bool { return resumable }
	feedNoSeq(s,
		":srv CAP me ACK :away-notify cap-notify batch draft/resume-0.6",
		":srv 001 me :Welcome",
		":srv 005 me PREFIX=(ov)@+ CHANTYPES=# :are supported",
		":srv 376 me :End of MOTD",
		":me!u@h MODE me +i",
		":me!u@h JOIN #c",
		":srv 332 me #c :old",
		":srv 353 me = #c :@me bob carol",
		":srv 366 me #c :End of /NAMES list.",
		":me!u@h JOIN #gone",
		":srv 353 me = #gone :me",
		":srv 366 me #gone :End of /NAMES list.",
	)
	d := &fakeDL{id: "c1", caps: map[string]bool{"cap-notify": true, "away-notify": true}}
	if err := s.Attach(d); err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{"cap-notify", "message-tags", "server-time", "batch", "echo-message", "away-notify"} {
		d.MarkSeenCap(c)
	}
	d.clearSent()
	return s, d
}

func feedNoSeq(s *Session, lines ...string) {
	for _, l := range lines {
		s.HandleLine([]byte(l), 0)
	}
}

func lines(msgs []irc.Message) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		m.Tags = nil
		m.Raw = ""
		out = append(out, m.Wire())
	}
	return out
}

func hasLine(all []string, want string) bool {
	for _, l := range all {
		if l == want {
			return true
		}
	}
	return false
}

// TestResumeHoldsClientsAndRelaysOnlyChanges: a resumable drop keeps the
// client attached; the resumed session's replay is not relayed, only what
// changed during the gap is, followed by a notice. Caps the client has
// already seen are not announced again; a cap the new connection lacks is
// withdrawn.
func TestResumeHoldsClientsAndRelaysOnlyChanges(t *testing.T) {
	s, d := resumableSession(t, true)
	s.HandleDisconnect(errors.New("EOF"))
	got := d.snapshot()
	if len(got) != 1 || got[0].Command != "NOTICE" || !strings.Contains(got[0].Trailing(), "resuming") {
		t.Fatalf("on drop got %v, want one resuming NOTICE", lines(got))
	}
	if _, ok := s.downlinks["c1"]; !ok {
		t.Fatal("client detached on a resumable drop")
	}
	d.clearSent()

	feedNoSeq(s,
		":srv CAP me ACK :cap-notify batch draft/resume-0.6",
		":srv RESUME SUCCESS me",
		":srv BATCH +r draft/resume-0.6",
		"@batch=r :srv 001 me :Welcome back",
		"@batch=r :srv 005 me PREFIX=(ov)@+ CHANTYPES=# :are supported",
		"@batch=r :srv 376 me :End of MOTD",
		"@batch=r :me!u@h MODE me +iw",
		"@batch=r :me!u@h JOIN #c",
		"@batch=r :srv 332 me #c :new topic",
		"@batch=r :srv 353 me = #c :@me +carol dave",
		"@batch=r :srv 366 me #c :End of /NAMES list.",
		"@batch=r :me!u@h JOIN #new",
		"@batch=r :srv 353 me = #new :me eve",
		"@batch=r :srv 366 me #new :End of /NAMES list.",
	)
	if got := d.snapshot(); len(got) != 1 || got[0].Param(1) != "DEL" || got[0].Param(2) != "away-notify" {
		t.Fatalf("during the replay got %v, want only CAP DEL away-notify", lines(got))
	}
	d.clearSent()
	feedNoSeq(s, ":srv BATCH -r")
	all := lines(d.snapshot())
	// NAMES lists members in no particular order.
	for i, l := range all {
		if l == ":srv 353 me = #new :eve me" {
			all[i] = ":srv 353 me = #new :me eve"
		}
	}
	for _, want := range []string{
		":me!u@h MODE me :+w",
		":me!u@h PART #gone :Not in the channel after the uplink resumed",
		":srv TOPIC #c :new topic",
		":bob PART #c :Left while the uplink was resuming",
		":dave JOIN :#c",
		":srv MODE #c +v :carol",
		":me!u@h JOIN :#new",
		":srv 353 me = #new :me eve",
		":srv 366 me #new :End of /NAMES list.",
	} {
		if !hasLine(all, want) {
			t.Errorf("missing %q", want)
		}
	}
	for _, l := range all {
		if strings.Contains(l, " 001 ") || strings.HasPrefix(l, ":me!u@h JOIN :#c") ||
			strings.Contains(l, "BATCH") || strings.Contains(l, "CAP * NEW") {
			t.Errorf("replay or stale cap relayed: %q", l)
		}
	}
	if last := all[len(all)-1]; !strings.Contains(last, "Uplink session resumed") {
		t.Errorf("last line %q, want the resumed notice", last)
	}
	if len(all) != 10 {
		t.Errorf("got %d lines, want 10: %q", len(all), all)
	}

	// Settled: live traffic flows as usual again.
	d.clearSent()
	feedNoSeq(s, ":carol!c@h PRIVMSG #c :hi")
	if got := lines(d.snapshot()); len(got) != 1 || !strings.Contains(got[0], "PRIVMSG #c :hi") {
		t.Fatalf("after the replay got %v", got)
	}
}

// TestResumeFallbackRegistrationKicksHeldClients: the redial registered
// afresh (no RESUME SUCCESS): the held clients' view is stale, so they get
// ERROR and are detached.
func TestResumeFallbackRegistrationKicksHeldClients(t *testing.T) {
	s, d := resumableSession(t, true)
	s.HandleDisconnect(errors.New("EOF"))
	d.clearSent()
	feedNoSeq(s, ":srv 001 me :Welcome", ":srv 376 me :End of MOTD")
	got := d.snapshot()
	if len(got) == 0 || got[0].Command != "ERROR" {
		t.Fatalf("got %v, want ERROR first", lines(got))
	}
	if _, ok := s.downlinks["c1"]; ok {
		t.Fatal("held client still attached after a fresh registration")
	}
}

// TestResumeUnheldResumeDoesNotLeakIntoNextHold: a resume that happened
// while no client was held (none attached, or right after a brain restart)
// must not count for the next drop: a fresh registration then still sends
// the held clients away.
func TestResumeUnheldResumeDoesNotLeakIntoNextHold(t *testing.T) {
	s, d := resumableSession(t, true)
	s.Detach(d.ID())
	s.HandleDisconnect(errors.New("EOF"))
	feedNoSeq(s,
		":srv CAP me ACK :cap-notify batch draft/resume-0.6",
		":srv RESUME SUCCESS me",
		":srv BATCH +r draft/resume-0.6",
		"@batch=r :srv 001 me :Welcome back",
		"@batch=r :srv 376 me :End of MOTD",
		":srv BATCH -r",
	)

	d2 := &fakeDL{id: "c2", caps: map[string]bool{"cap-notify": true}}
	if err := s.Attach(d2); err != nil {
		t.Fatal(err)
	}
	s.HandleDisconnect(errors.New("EOF"))
	d2.clearSent()
	feedNoSeq(s, ":srv 001 me :Welcome", ":srv 376 me :End of MOTD")
	got := d2.snapshot()
	if len(got) == 0 || got[0].Command != "ERROR" {
		t.Fatalf("got %v, want ERROR first", lines(got))
	}
	if _, ok := s.downlinks["c2"]; ok {
		t.Fatal("held client still attached after a fresh registration")
	}
}

// TestResumeNotResumableKicksAsBefore: without a token the drop ends the
// clients' session as it always did.
func TestResumeNotResumableKicksAsBefore(t *testing.T) {
	s, d := resumableSession(t, false)
	s.HandleDisconnect(errors.New("EOF"))
	if got := d.snapshot(); len(got) != 1 || got[0].Command != "ERROR" {
		t.Fatalf("got %v, want ERROR", lines(got))
	}
}

// TestResumeUnbatchedReplay: a server that sends the replay without batch
// framing (the client did not get batch): the replay-shaped lines after
// registration are absorbed, and the first other line settles it.
func TestResumeUnbatchedReplay(t *testing.T) {
	s, d := resumableSession(t, true)
	s.HandleDisconnect(errors.New("EOF"))
	d.clearSent()
	feedNoSeq(s,
		":srv CAP me ACK :away-notify cap-notify draft/resume-0.6",
		":srv RESUME SUCCESS me",
		":srv 001 me :Welcome back",
		":srv 376 me :End of MOTD",
		":me!u@h MODE me +i",
		":me!u@h JOIN #c",
		":srv 332 me #c :old",
		":srv 353 me = #c :@me bob carol",
		":srv 366 me #c :End of /NAMES list.",
		":me!u@h JOIN #gone",
		":srv 353 me = #gone :me",
		":srv 366 me #gone :End of /NAMES list.",
	)
	if got := d.snapshot(); len(got) != 0 {
		t.Fatalf("replay relayed: %v", lines(got))
	}
	feedNoSeq(s, ":bob!b@h PRIVMSG #c :back?")
	all := lines(d.snapshot())
	if len(all) != 2 || !strings.Contains(all[0], "Uplink session resumed") || !strings.Contains(all[1], "PRIVMSG #c :back?") {
		t.Fatalf("got %q, want the resumed notice (nothing changed) then the message", all)
	}
}

// TestResumeReplayTimeoutSettles: a batch whose end never arrives is
// settled after resumeReplayTimeout.
func TestResumeReplayTimeoutSettles(t *testing.T) {
	old := resumeReplayTimeout
	resumeReplayTimeout = 50 * time.Millisecond
	t.Cleanup(func() { resumeReplayTimeout = old })
	s, d := resumableSession(t, true)
	s.HandleDisconnect(errors.New("EOF"))
	d.clearSent()
	feedNoSeq(s,
		":srv RESUME SUCCESS me",
		":srv BATCH +r draft/resume-0.6",
		"@batch=r :srv 001 me :Welcome back",
		"@batch=r :srv 376 me :End of MOTD",
	)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, l := range lines(d.snapshot()) {
			if strings.Contains(l, "Uplink session resumed") {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("not settled: %v", lines(d.snapshot()))
}

// TestResumeNoCapNewForSeenCaps: the resumed connection ACKs its caps anew;
// a held client is told only of a cap it has not been shown before (CAP
// NEW is per client), and a later DEL forgets it as seen so a NEW after
// that is announced again.
func TestResumeNoCapNewForSeenCaps(t *testing.T) {
	s, d := resumableSession(t, true)
	s.HandleDisconnect(errors.New("EOF"))
	d.clearSent()
	feedNoSeq(s,
		":srv CAP me ACK :away-notify chghost cap-notify batch draft/resume-0.6",
		":srv RESUME SUCCESS me",
		":srv BATCH +r draft/resume-0.6",
		"@batch=r :srv 001 me :Welcome back",
		"@batch=r :srv 376 me :End of MOTD",
	)
	var capLines []string
	for _, l := range lines(d.snapshot()) {
		if strings.Contains(l, " CAP ") {
			capLines = append(capLines, l)
		}
	}
	if len(capLines) != 1 || !strings.HasSuffix(capLines[0], "NEW :chghost") {
		t.Fatalf("CAP lines %q, want only NEW chghost", capLines)
	}
	d.clearSent()
	feedNoSeq(s, ":srv BATCH -r", ":srv CAP me DEL :chghost", ":srv CAP me NEW :chghost", ":srv CAP me ACK :chghost")
	news := 0
	for _, l := range lines(d.snapshot()) {
		if strings.HasSuffix(l, "NEW :chghost") {
			news++
		}
	}
	if news != 1 {
		t.Fatalf("chghost announced %d times after DEL and re-ACK, want once: %q", news, lines(d.snapshot()))
	}
}

// TestResumeCapSurvivesBrainRestart: the caps blob carries the uplink's
// real enabled set, so a brain resumed from it still knows the uplink
// negotiated resume (an uplink-only cap the client offer leaves out).
func TestResumeCapSurvivesBrainRestart(t *testing.T) {
	a, _ := resumableSession(t, true)
	b := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	b.SeedFromBlob([]keeper.BlobEntry{{Key: "caps", Values: [][]byte{a.blobCapsValue()}}})
	if !hasResumeCap(b.upCaps) {
		t.Fatalf("resume cap lost across the blob: %v", b.upCaps)
	}
}
