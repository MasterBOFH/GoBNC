package registration

import (
	"reflect"
	"strings"
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/irc"
)

// Synthetic, against the wire shapes of extensions/resume.md
// (draft/resume-0.6) and its first implementation, ircu3
// (undernet.org/resume). Live coverage is the ircu3 mesh run in
// docs/resume.md.

func hasActionKind(acts []Action, k ActionKind) bool {
	_, ok := findAction(acts, k)
	return ok
}

func findAction(acts []Action, k ActionKind) (Action, bool) {
	for _, a := range acts {
		if a.Kind == k {
			return a, true
		}
	}
	return Action{}, false
}

const oldTok = "A8KgnZPYDaRiGMzZWLu2frVvtN7lbCxO3hTwGLO"

func TestResumeCapRequestedEvenWithoutToken(t *testing.T) {
	for _, name := range ResumeCapNames {
		s := New("nick", "", false, SASLConfig{})
		_, acts := step(t, s, ":irc.example CAP nick LS :multi-prefix "+name)
		if req := lastSendLine(t, acts); !strings.HasPrefix(req, "CAP REQ") || !strings.Contains(req, name) {
			t.Fatalf("got %q, want a CAP REQ including %s", req, name)
		}
	}
}

// Both names offered: the draft name is preferred.
func TestResumeCapPrefersDraftName(t *testing.T) {
	s := New("nick", "", false, SASLConfig{})
	_, acts := step(t, s, ":irc.example CAP nick LS :undernet.org/resume draft/resume-0.6")
	req := lastSendLine(t, acts)
	if !strings.Contains(req, "draft/resume-0.6") || strings.Contains(req, "undernet.org/resume") {
		t.Fatalf("got %q, want only draft/resume-0.6 requested", req)
	}
}

func TestResumeTokenIssuedIsSurfacedNotSent(t *testing.T) {
	s := New("nick", "", false, SASLConfig{})
	s, _ = step(t, s, ":irc.example CAP nick LS :undernet.org/resume")
	s, acts := step(t, s, ":irc.example CAP nick ACK :undernet.org/resume")
	if got := lastSendLine(t, acts); got != "CAP END" {
		t.Fatalf("no token to present: got %q, want CAP END", got)
	}
	s, acts = step(t, s, ":irc.example RESUME TOKEN newtok")
	a, ok := findAction(acts, ActionResumeToken)
	if !ok || a.Token != "newtok" || s.IssuedToken != "newtok" {
		t.Fatalf("acts=%+v IssuedToken=%q, want ActionResumeToken newtok", acts, s.IssuedToken)
	}
	if len(sendLines(acts)) != 0 {
		t.Fatalf("RESUME TOKEN must not make the client send anything, got %v", sendLines(acts))
	}
}

// Without SASL: RESUME right after the ACK, nothing else; SUCCESS
// completes registration without CAP END; the replayed burst (in its
// batch) completes the machine with Resumed set.
func TestResumeHappyPath(t *testing.T) {
	s := New("nick", "", false, SASLConfig{})
	s.ResumeTokens = []string{oldTok}
	s, _ = step(t, s, ":irc.example CAP nick LS :batch draft/resume-0.6")
	s, acts := step(t, s, ":irc.example CAP nick ACK :batch draft/resume-0.6")
	if got := sendLines(acts); !reflect.DeepEqual(got, []string{"RESUME " + oldTok}) || s.Phase != PhaseResuming {
		t.Fatalf("ACK sent %v (phase %v), want exactly RESUME", got, s.Phase)
	}
	s, _ = step(t, s, ":irc.example RESUME TOKEN newtok")
	s, acts = step(t, s, ":irc.example RESUME SUCCESS dan")
	if len(acts) != 0 {
		t.Fatalf("RESUME SUCCESS must be silent (no CAP END), got %+v", acts)
	}
	if s.Phase != PhaseAwaitingWelcome || !s.Resumed || s.Nick != "dan" {
		t.Fatalf("after SUCCESS: phase=%v resumed=%v nick=%q", s.Phase, s.Resumed, s.Nick)
	}
	for _, l := range []string{
		":irc.example BATCH +rs1 draft/resume-0.6",
		"@batch=rs1 :irc.example 001 dan :Welcome back",
		"@batch=rs1 :irc.example 005 dan CHANTYPES=# :are supported",
	} {
		s, _ = step(t, s, l)
	}
	s, acts = step(t, s, "@batch=rs1 :irc.example 376 dan :End of MOTD")
	reg, ok := findAction(acts, ActionRegistered)
	if !ok || !reg.Resumed || s.Phase != PhaseComplete {
		t.Fatalf("acts=%+v phase=%v, want ActionRegistered with Resumed", acts, s.Phase)
	}
	if containsSendLine(acts, "CAP END") {
		t.Fatal("CAP END sent after a resume")
	}
}

// With SASL: authenticate first, then RESUME (the spec allows it; a
// server matching the token against the account requires it).
func TestResumeAfterSASL(t *testing.T) {
	s := New("nick", "", false, SASLConfig{Wanted: true, User: "alice", Pass: "pw"})
	s.ResumeTokens = []string{oldTok}
	s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6 sasl=PLAIN")
	s, acts := step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6 sasl")
	if got := lastSendLine(t, acts); got != "AUTHENTICATE PLAIN" {
		t.Fatalf("got %q, want SASL first", got)
	}
	s, _ = step(t, s, "AUTHENTICATE +")
	s, _ = step(t, s, ":irc.example 900 nick nick!u@h alice :You are now logged in as alice")
	s, acts = step(t, s, ":irc.example 903 nick :SASL authentication successful")
	if got := sendLines(acts); !reflect.DeepEqual(got, []string{"RESUME " + oldTok}) || s.Phase != PhaseResuming {
		t.Fatalf("after 903 sent %v (phase %v), want RESUME and no CAP END", got, s.Phase)
	}
}

// SASL_FIRST when SASL was not run (here: SASL failed, not required):
// there is nothing more to authenticate with, so register normally.
// And SASL_FIRST when SASL is configured but has not run yet (a server
// that ACKed sasl later than resume): authenticate, then RESUME again.
func TestResumeSASLFirst(t *testing.T) {
	t.Run("authenticate and retry", func(t *testing.T) {
		s := New("nick", "", false, SASLConfig{Wanted: true, User: "alice", Pass: "pw"})
		s.ResumeTokens = []string{oldTok}
		s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6 sasl=PLAIN")
		// sasl not in this ACK: no SASL yet, RESUME goes out at once.
		s, acts := step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6")
		if got := lastSendLine(t, acts); got != "RESUME "+oldTok {
			t.Fatalf("got %q", got)
		}
		s.Acked["sasl"] = true // the server ACKed it in another line meanwhile
		s, acts = step(t, s, ":irc.example FAIL RESUME SASL_FIRST :Cannot resume connection, authenticate with SASL first")
		if got := lastSendLine(t, acts); got != "AUTHENTICATE PLAIN" || s.Phase != PhaseAuthenticating {
			t.Fatalf("got %q phase %v, want AUTHENTICATE", got, s.Phase)
		}
		s, _ = step(t, s, "AUTHENTICATE +")
		s, acts = step(t, s, ":irc.example 903 nick :SASL authentication successful")
		if got := lastSendLine(t, acts); got != "RESUME "+oldTok {
			t.Fatalf("got %q, want the same token again after SASL", got)
		}
		s, _ = step(t, s, ":irc.example RESUME SUCCESS dan")
		if !s.Resumed {
			t.Fatal("not resumed")
		}
	})
	t.Run("nothing to authenticate with", func(t *testing.T) {
		s := New("nick", "", false, SASLConfig{})
		s.ResumeTokens = []string{oldTok}
		s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6 sasl")
		s, _ = step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6")
		s, acts := step(t, s, ":irc.example FAIL RESUME SASL_FIRST :authenticate first")
		if got := sendLines(acts); !reflect.DeepEqual(got, []string{"CAP END"}) || s.Phase != PhaseAwaitingWelcome {
			t.Fatalf("got %v phase %v, want CAP END", got, s.Phase)
		}
	})
}

// INVALID_TOKEN tries the next candidate; when none is left, register
// normally. Other codes give up at once.
func TestResumeFailCodes(t *testing.T) {
	s := New("nick", "", false, SASLConfig{})
	s.ResumeTokens = []string{"first", "second"}
	s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6")
	s, _ = step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6")
	s, acts := step(t, s, ":irc.example FAIL RESUME INVALID_TOKEN :Cannot resume connection, token is not valid")
	if got := lastSendLine(t, acts); got != "RESUME second" {
		t.Fatalf("got %q, want the second candidate", got)
	}
	s, acts = step(t, s, ":irc.example FAIL RESUME INVALID_TOKEN :Cannot resume connection, token is not valid")
	if got := sendLines(acts); !reflect.DeepEqual(got, []string{"CAP END"}) {
		t.Fatalf("got %v, want CAP END once the candidates are used up", got)
	}

	s = New("nick", "", false, SASLConfig{})
	s.ResumeTokens = []string{"first", "second"}
	s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6")
	s, _ = step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6")
	s, acts = step(t, s, ":irc.example FAIL RESUME CANNOT_RESUME :no")
	if got := sendLines(acts); !reflect.DeepEqual(got, []string{"CAP END"}) {
		t.Fatalf("got %v, want CAP END: CANNOT_RESUME is final", got)
	}
	if s.Resumed {
		t.Fatal("Resumed after a failure")
	}
}

// A FAIL RESUME with no RESUME outstanding, or a RESUME SUCCESS nobody
// asked for, changes nothing.
func TestResumeStrayRepliesIgnored(t *testing.T) {
	s := New("nick", "", false, SASLConfig{})
	s, _ = step(t, s, ":irc.example CAP nick LS :draft/resume-0.6")
	s, _ = step(t, s, ":irc.example CAP nick ACK :draft/resume-0.6")
	s, acts := step(t, s, ":irc.example RESUME SUCCESS dan")
	if len(acts) != 0 || s.Resumed || s.Nick != "nick" {
		t.Fatalf("stray SUCCESS acted on: %+v resumed=%v nick=%q", acts, s.Resumed, s.Nick)
	}
	_, acts = step(t, s, ":irc.example FAIL RESUME INVALID_TOKEN :x")
	if len(acts) != 0 {
		t.Fatalf("stray FAIL acted on: %+v", acts)
	}
}

// A standby registration negotiates resume (every connection gets its own
// token, which becomes the session's if the standby is promoted) but
// never sends RESUME: a connection registers by RESUME or by HYDRA
// ATTACH, never both.
func TestAttachNegotiatesResumeButNeverResumes(t *testing.T) {
	s := NewAttach(SASLConfig{User: "alice", Pass: "pw"}, HydraAttach{SessionID: "S1", Token: "0.tok"})
	s.ResumeTokens = []string{oldTok} // even if a caller set one
	s, acts := step(t, s, ":irc.example CAP * LS :message-tags echo-message sasl=PLAIN undernet.org/hydra undernet.org/resume")
	if req := lastSendLine(t, acts); !strings.Contains(req, "undernet.org/resume") {
		t.Fatalf("CAP REQ %q lacks the resume cap", req)
	}
	s, _ = step(t, s, ":irc.example CAP * ACK :message-tags echo-message sasl undernet.org/hydra undernet.org/resume")
	s, acts = step(t, s, ":irc.example RESUME TOKEN standbytok")
	if a, ok := findAction(acts, ActionResumeToken); !ok || a.Token != "standbytok" {
		t.Fatalf("standby token not surfaced: %+v", acts)
	}
	s, _ = step(t, s, "AUTHENTICATE +")
	_, acts = step(t, s, ":irc.example 903 * :SASL authentication successful")
	if got := sendLines(acts); !reflect.DeepEqual(got, []string{"HYDRA ATTACH S1 0.tok", "CAP END"}) {
		t.Fatalf("got %v, want HYDRA ATTACH and CAP END, no RESUME", got)
	}
}

// A resume attempt guarantees a 433 (the old session holds the nick).
// While a resume is possible the collision is deferred, not acted on —
// neither failing (recovery off) nor advancing the ladder (recovery on).
func TestResumeDefersNickCollision(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		s := New("dan", "dan2", recovery, SASLConfig{})
		s.ResumeTokens = []string{"tok"}
		s, acts := step(t, s, ":irc.example 433 * dan :Nickname is already in use")
		if len(acts) != 0 || s.Phase == PhaseFailed || s.Nick != "dan" {
			t.Fatalf("recovery=%v: 433 acted on during a resume: %+v phase=%v nick=%q", recovery, acts, s.Phase, s.Nick)
		}
		s, _ = step(t, s, ":irc.example CAP dan LS :draft/resume-0.6")
		s, acts = step(t, s, ":irc.example CAP dan ACK :draft/resume-0.6")
		if got := lastSendLine(t, acts); got != "RESUME tok" {
			t.Fatalf("got %q", got)
		}
		s, _ = step(t, s, ":irc.example RESUME SUCCESS dan")
		s, _ = step(t, s, ":irc.example 001 dan :Welcome back")
		if _, acts = step(t, s, ":irc.example 376 dan :End of MOTD"); !hasActionKind(acts, ActionRegistered) {
			t.Fatalf("recovery=%v: not registered: %+v", recovery, acts)
		}
	}
}

// Once the resume is ruled out, the deferred collision is real: with
// recovery off registration fails (with the nick error HandleDisconnect
// relays), with recovery on the ladder advances before CAP END.
func TestResumeRuledOutResolvesDeferredNick(t *testing.T) {
	cases := map[string][]string{
		"FAIL RESUME": {
			":irc.example CAP dan LS :draft/resume-0.6",
			":irc.example CAP dan ACK :draft/resume-0.6",
			":irc.example FAIL RESUME INVALID_TOKEN :Cannot resume connection, token is not valid",
		},
		"cap not offered": {":irc.example CAP dan LS :multi-prefix"},
		"cap NAK": {
			":irc.example CAP dan LS :draft/resume-0.6",
			":irc.example CAP dan NAK :draft/resume-0.6",
		},
	}
	for name, lines := range cases {
		t.Run(name, func(t *testing.T) {
			s := New("dan", "", false, SASLConfig{})
			s.ResumeTokens = []string{"tok"}
			s, _ = step(t, s, ":irc.example 433 * dan :Nickname is already in use")
			var acts []Action
			for _, l := range lines {
				s, acts = step(t, s, l)
			}
			f, ok := findAction(acts, ActionFailed)
			if !ok || f.Err == nil || !strings.HasPrefix(f.Err.Error(), "nick error: 433") {
				t.Fatalf("acts=%+v, want ActionFailed with the deferred nick error", acts)
			}
			if containsSendLine(acts, "CAP END") {
				t.Fatalf("kept registering after failing: %v", sendLines(acts))
			}

			s = New("dan", "dan2", true, SASLConfig{})
			s.ResumeTokens = []string{"tok"}
			s, _ = step(t, s, ":irc.example 433 * dan :Nickname is already in use")
			for _, l := range lines {
				s, acts = step(t, s, l)
			}
			if got := sendLines(acts); len(got) < 2 || got[0] != "NICK dan2" || got[len(got)-1] != "CAP END" {
				t.Fatalf("recovery on: got %v, want NICK dan2 then CAP END", got)
			}
		})
	}
}

// Step never branches on Input.Replay, for the resume sequences too.
func TestResumeReplayIdenticalToLive(t *testing.T) {
	sequences := map[string][]string{
		"success after sasl": {
			":irc.example CAP dan LS :draft/resume-0.6 sasl=PLAIN batch",
			":irc.example 433 * dan :Nickname is already in use",
			":irc.example CAP dan ACK :draft/resume-0.6 sasl batch",
			":irc.example RESUME TOKEN newtok",
			"AUTHENTICATE +",
			":irc.example 903 dan :SASL authentication successful",
			":irc.example RESUME SUCCESS dan",
			":irc.example BATCH +r draft/resume-0.6",
			"@batch=r :irc.example 001 dan :Welcome back",
			"@batch=r :irc.example 376 dan :End of MOTD",
		},
		"fail": {
			":irc.example CAP dan LS :draft/resume-0.6",
			":irc.example CAP dan ACK :draft/resume-0.6",
			":irc.example RESUME TOKEN newtok",
			":irc.example FAIL RESUME CANNOT_RESUME :nope",
			":irc.example 001 dan :Welcome",
			":irc.example 376 dan :End of MOTD",
		},
	}
	run := func(lines []string, replay bool) (State, []Action) {
		s := New("dan", "", true, SASLConfig{Wanted: true, User: "alice", Pass: "pw"})
		s.ResumeTokens = []string{"tok"}
		var all []Action
		for _, l := range lines {
			msg, err := irc.Parse(l)
			if err != nil {
				t.Fatalf("parse %q: %v", l, err)
			}
			var acts []Action
			s, acts = Step(s, Input{Msg: msg, Replay: replay})
			for _, a := range acts {
				if a.Replay != replay {
					t.Fatalf("action %+v carries Replay=%v, input was %v", a, a.Replay, replay)
				}
				a.Replay = false
				all = append(all, a)
			}
		}
		return s, all
	}
	for name, lines := range sequences {
		t.Run(name, func(t *testing.T) {
			live, liveActs := run(lines, false)
			rep, repActs := run(lines, true)
			if !reflect.DeepEqual(live, rep) || !reflect.DeepEqual(liveActs, repActs) {
				t.Fatalf("diverged:\nlive=%+v %+v\nreplay=%+v %+v", live, liveActs, rep, repActs)
			}
			if live.Phase != PhaseComplete {
				t.Fatalf("phase=%v, want complete", live.Phase)
			}
		})
	}
}
