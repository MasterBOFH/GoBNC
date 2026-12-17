package registration

import (
	"fmt"
	"strings"
)

// ResumeCapNames are the capability names under which a server may offer
// the IRCv3 resume extension (draft/resume-0.6, extensions/resume.md), in
// order of preference: the draft name, then Undernet's vendor name for the
// same protocol. The bouncer is the *client* here — it resumes its own
// uplink session after the connection the keeper held died (a dropped
// WebSocket behind a CDN, a network change, a keeper restart that said
// BRB).
//
// Sequence, all within registration:
//
//	S: CAP * LS :... draft/resume-0.6 sasl ...
//	C: CAP REQ :... draft/resume-0.6 sasl ...  (always, token or not)
//	S: CAP * ACK :... draft/resume-0.6 sasl ...
//	S: RESUME TOKEN <new>                       (ActionResumeToken)
//	   [SASL, when wanted: the spec allows it first, and a server may
//	    require it (SASL_FIRST)]
//	C: RESUME <old>                             (only with a token)
//	S: RESUME SUCCESS <oldnick>                 → registration complete;
//	   BATCH +x draft/resume-0.6 / 001 … 376 / own MODE / JOIN, 332, 353 …
//	   — or —
//	S: FAIL RESUME <code> :...                  → CAP END, register anew
//
// Registration completes server-side on RESUME SUCCESS: no CAP END is
// sent. The replayed welcome burst still drives this machine to
// PhaseComplete (ActionRegistered with Resumed set), like a fresh one.
var ResumeCapNames = []string{"draft/resume-0.6", "undernet.org/resume"}

// ResumeCap returns the resume capability name the server ACKed on this
// connection, or "" if none was.
func (s State) ResumeCap() string {
	for _, name := range ResumeCapNames {
		if s.Acked[name] {
			return name
		}
	}
	return ""
}

// IsResumeCap reports whether name is one of ResumeCapNames.
func IsResumeCap(name string) bool {
	for _, n := range ResumeCapNames {
		if strings.EqualFold(n, name) {
			return true
		}
	}
	return false
}

// resumeCapToRequest returns the preferred resume capability the server
// offered, or "" if it offered none.
func (s State) resumeCapToRequest() string {
	for _, name := range ResumeCapNames {
		if _, ok := s.Offered[name]; ok {
			return name
		}
	}
	return ""
}

// resumeMaxAttempts bounds RESUME commands per connection: one per
// candidate token, plus one retry after authenticating on SASL_FIRST.
const resumeMaxAttempts = 3

// resumePossible reports whether this connection might still resume: a
// token to present exists and nothing has ruled the attempt out yet.
// While true, a nick collision is deferred rather than acted on (see
// stepNickError) — a resume attempt *guarantees* a 433, because the old
// session still holds the nick, and RESUME SUCCESS hands it back.
func resumePossible(s State) bool {
	return s.Attach == nil && s.resumeIdx < len(s.ResumeTokens) && !s.resumeRuledOut
}

// finishNegotiation is where every path out of capability negotiation
// (and SASL) arrives: RESUME when this connection can resume, otherwise
// HYDRA ATTACH (for a standby) and CAP END.
func finishNegotiation(s State, in Input) (State, []Action) {
	if resumePossible(s) && s.ResumeCap() != "" && s.resumeAttempts < resumeMaxAttempts {
		s.resumeAttempts++
		s.Phase = PhaseResuming
		return s, []Action{{Kind: ActionSend, Line: "RESUME " + s.ResumeTokens[s.resumeIdx], Replay: in.Replay}}
	}
	var pre []Action
	var fatal bool
	if s, pre, fatal = ruleOutResume(s, in); fatal {
		return s, pre
	}
	s.Phase = PhaseAwaitingWelcome
	return s, append(pre, capEnd(s, in)...)
}

// ruleOutResume marks that no resume will happen on this connection and
// resolves a nick collision deferred while one was still possible
// (stepNickError). The deferred 433 is real now, so:
//
//   - if the nick ladder has room, advance it: the returned actions are a
//     NICK to the next rung, to go out before registration continues, and
//     fatal is false;
//   - if the ladder is exhausted (nick recovery off), it is the
//     registration failure it always was: an ActionFailed, fatal true;
//   - if nothing was deferred, no actions.
func ruleOutResume(s State, in Input) (State, []Action, bool) {
	if s.resumeRuledOut {
		return s, nil, false
	}
	s.resumeRuledOut = true
	if s.pendingNickErr == nil {
		return s, nil, false
	}
	pendErr := s.pendingNickErr
	s.pendingNickErr = nil
	next, ok := nextLadderNick(s, s.Nick)
	if !ok {
		s.Phase = PhaseFailed
		s.Err = pendErr
		return s, []Action{{Kind: ActionFailed, Err: s.Err, Replay: in.Replay}}, true
	}
	s.Nick = next
	return s, []Action{{Kind: ActionSend, Line: "NICK " + next, Replay: in.Replay}}, false
}

// stepResume handles the server→client RESUME message's two forms.
func stepResume(s State, in Input) (State, []Action) {
	msg := in.Msg
	switch strings.ToUpper(msg.Param(0)) {
	case "TOKEN":
		tok := msg.Param(1)
		if tok == "" {
			return s, nil
		}
		s.IssuedToken = tok
		return s, []Action{{Kind: ActionResumeToken, Token: tok, Replay: in.Replay}}

	case "SUCCESS":
		if s.Phase != PhaseResuming {
			return s, nil // nothing was requested
		}
		// The old session's nick is ours again, whatever the ladder did
		// meanwhile. Registration is complete server-side: no CAP END;
		// the replayed welcome burst follows (in a draft/resume-0.6
		// batch when batch was negotiated).
		if nick := msg.Param(1); nick != "" {
			s.Nick = nick
		}
		s.Resumed = true
		s.pendingNickErr = nil
		s.Phase = PhaseAwaitingWelcome
		return s, nil
	}
	return s, nil
}

// stepResumeFail handles FAIL RESUME while a RESUME is outstanding.
//
//   - SASL_FIRST: the server wants the client authenticated first. If
//     SASL is configured and has not run, authenticate and present the
//     same token again; otherwise give up.
//   - INVALID_TOKEN: try the next candidate token, if there is one (a
//     token issued to a connection that died mid-registration may be the
//     session's now; see the spec's note on uncertain tokens).
//   - anything else: give up and register normally.
func stepResumeFail(s State, in Input) (State, []Action) {
	code := strings.ToUpper(in.Msg.Param(1))
	switch code {
	case "SASL_FIRST":
		if s.SASL.Wanted && s.Acked["sasl"] && !s.LoggedIn && !s.saslTried {
			s.Phase = PhaseCAPNegotiation
			return startSASL(s, in)
		}
	case "INVALID_TOKEN":
		s.resumeIdx++
		return finishNegotiation(s, in)
	}
	s.resumeIdx = len(s.ResumeTokens)
	return finishNegotiation(s, in)
}

// resumeFailErr is the Err text a deferred nick exhaustion surfaces with:
// the same "nick error:" wording stepNickError uses, because
// Session.HandleDisconnect matches on it to relay the numeric downstream.
func resumeFailErr(cmd string, params []string) error {
	return fmt.Errorf("nick error: %s %v", cmd, params)
}
