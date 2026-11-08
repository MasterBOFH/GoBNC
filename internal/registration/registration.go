// Package registration is a pure state machine for IRC uplink registration:
// CAP negotiation through the end of MOTD, including SASL and the
// nick-collision ladder. It performs no I/O — no sockets, no timers, no
// writes. Step takes the current State and one parsed message, and returns
// the new State plus a list of Actions the caller should take. Side
// effects are data, not code: Step never sends a line, never marks a
// client registered, never runs a perform script — it only says "send this
// line" or "registration is complete," and the caller decides what that
// means and whether to act on it.
//
// This is deliberately a new package, not a reshaping of internal/uplink.
// The old, socket-coupled implementation in internal/uplink/uplink.go stays
// in place and working; this package is the same logic rebuilt so it can
// run against a sequenced line feed (live or replayed from a keeper
// transcript) instead of a blocking socket read. See
// registration_test.go's transcript-driven tests for the corpus this is
// verified against — real captures from ergo, a real Undernet connection,
// and six other real ircd implementations (testdata/registration/).
//
// SASL (sasl.go, ported from internal/uplink/sasl.go) and the
// nick-collision ladder (nick.go, ported from internal/uplink/nick.go) are
// both implemented. Neither is exercised by the real transcript corpus —
// none of the reachable real servers required SASL or produced a nick
// collision during capture — so both are covered by synthetic table tests
// instead (registration_sasl_test.go, registration_nick_test.go),
// hand-driven against the same numerics/AUTHENTICATE sequences
// internal/uplink's own SASL tests use as reference behavior. See docs/
// keeper-design.md for why "synthetic where a real capture isn't
// obtainable" is the accepted fallback, not a shortcut.
package registration

import (
	"fmt"
	"strings"

	"github.com/MasterBOFH/GoBNC/internal/irc"
)

// DesiredCaps mirrors uplink.DesiredCaps — the capabilities this state
// machine requests when the server offers them. Duplicated rather than
// imported: internal/uplink is the old implementation this package is
// meant to eventually replace, so depending on it here would tie the new,
// pure code to the thing being ported away from.
var DesiredCaps = []string{
	"cap-notify",
	"message-tags",
	"server-time",
	"batch",
	"labeled-response",
	"account-tag",
	"account-notify",
	"extended-join",
	"echo-message",
	"away-notify",
	"chghost",
	"invite-notify",
	"userhost-in-names",
	"sasl",
	"chathistory",
	"draft/chathistory",
}

// Phase is where the state machine currently is.
type Phase int

const (
	PhaseCAPNegotiation  Phase = iota
	PhaseAuthenticating        // CAP ACK'd sasl and we want it; mid AUTHENTICATE exchange
	PhaseResuming              // RESUME <token> sent, waiting for RESUME SUCCESS or FAIL RESUME (resume.go)
	PhaseAwaitingWelcome       // CAP END sent (or skipped), waiting for 001..376/422
	PhaseComplete
	PhaseFailed
)

func (p Phase) String() string {
	switch p {
	case PhaseCAPNegotiation:
		return "cap_negotiation"
	case PhaseAuthenticating:
		return "authenticating"
	case PhaseResuming:
		return "resuming"
	case PhaseAwaitingWelcome:
		return "awaiting_welcome"
	case PhaseComplete:
		return "complete"
	case PhaseFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// State is the machine's full state at a point in time. Step takes a State
// by value and returns a new one — callers hold the current State between
// Step calls, there is nothing else to manage.
//
// ISUPPORT and scramConv are held as pointers whose own methods mutate them
// in place (Parse005, scram's ClientConversation.Step) rather than
// returning new values — the same trade-off in both cases: Step's own
// control flow depends only on Input and State, never on anything outside
// them, so the same input sequence always produces the same mutations in
// the same order regardless of whether it's live or replayed. That's what
// TestReplayIdenticalToLive actually checks (via reflect.DeepEqual, which
// follows pointers), not an assumption papered over by the pointer.
type State struct {
	Phase Phase

	Nick         string
	PrimaryNick  string // original desired nick, for the ladder to return to if it ever frees up
	AltNick      string
	nickRecovery bool

	SASL SASLConfig

	// UserhostInNames requests userhost-in-names when offered: only for a module's member
	// metadata (the member_meta feature), which the caller sets after New.
	UserhostInNames bool

	saslMech  string
	scramConv scramConversation

	// saslAttempt is the mechanism of the most recent exchange this State
	// started, kept after saslMech is cleared (by an abort from either
	// side) so the outcome numeric can still be judged against it.
	// saslVerified is set once a SCRAM server-final's signature has
	// verified; saslAborted once GoBNC itself has sent AUTHENTICATE *.
	// saslSucceeded records the verdict on the last outcome numeric:
	// true only for a success numeric saslSuccessRefused accepted.
	// See saslSuccessRefused.
	saslAttempt   string
	saslVerified  bool
	saslAborted   bool
	saslSucceeded bool

	// Offered accumulates CAP LS tokens (name -> value, value may be
	// empty) across however many LS lines a 302 negotiation spans — a
	// multi-line LS is not a special case, just more tokens added to the
	// same map before the terminal (non-"*") line triggers CAP REQ.
	Offered map[string]string
	Acked   map[string]bool

	RPL002, RPL003, RPL004 []string
	ISUPPORT               *irc.ISUPPORT

	GotWelcome bool
	Err        error // set when Phase == PhaseFailed

	// LoggedIn is set once SASL succeeded (900/903): only a session logged
	// in by CAP END is made a hydra session, so the caller checks it.
	LoggedIn bool

	// Hydra asks for the hydra capability (see HydraCapNames) when the
	// server offers it. Set by the caller after New for a network with
	// hydra enabled; HydraCap reports what was actually ACKed.
	Hydra bool
	// Attach, when non-nil, makes this a standby registration (see
	// NewAttach): HYDRA ATTACH before CAP END, completion on HYDRA
	// STANDBY rather than end of MOTD, failure on FAIL HYDRA.
	Attach *HydraAttach
	// HydraGeneration and HydraAttachID are what HYDRA STANDBY reported
	// when a standby registration completed.
	HydraGeneration uint64
	HydraAttachID   string

	// ResumeTokens are the resume tokens to present with RESUME once the
	// server ACKs a resume capability (resume.go), best first: normally
	// one, the session's; a second is a token issued to a connection that
	// died before it registered, tried after INVALID_TOKEN. Set by the
	// caller after New; empty means never attempt a resume. A standby
	// registration (Attach) never resumes.
	ResumeTokens []string
	// IssuedToken is the token *this* connection was issued (RESUME
	// TOKEN), also surfaced as ActionResumeToken. Kept apart from
	// ResumeTokens: the server issues it before RESUME is sent.
	IssuedToken string
	// Resumed is true once the server accepted RESUME (RESUME SUCCESS):
	// the session being registered is the old one, not a new login.
	// Copied onto ActionRegistered.
	Resumed bool

	resumeIdx      int  // ResumeTokens[resumeIdx] is the next to present
	resumeAttempts int  // RESUME commands sent on this connection
	resumeRuledOut bool // no resume on this connection any more
	pendingNickErr error
	saslTried      bool
}

// New creates the starting State for a fresh registration attempt.
// primaryNick/altNick/nickRecovery mirror store.Network's Nick/AltNick/
// NickRecovery; sasl mirrors the SASL-relevant subset of store.Network —
// see SASLConfig's doc comment for why HasClientCert is resolved by the
// caller rather than by this package.
func New(primaryNick, altNick string, nickRecovery bool, sasl SASLConfig) State {
	return State{
		Phase:        PhaseCAPNegotiation,
		Nick:         primaryNick,
		PrimaryNick:  primaryNick,
		AltNick:      altNick,
		nickRecovery: nickRecovery,
		SASL:         sasl,
		Offered:      make(map[string]string),
		Acked:        make(map[string]bool),
		ISUPPORT:     irc.NewISUPPORT(),
	}
}

// Start returns the opening lines a client sends before the server has said
// anything at all: CAP LS 302, optionally PASS, then NICK and USER. Step
// never produces these itself — every Step transition is a reaction to a
// server-sent message, and nothing has arrived yet at connection start — so
// callers must call Start once, immediately after a fresh connection is
// established, before feeding it any server input. This mirrors
// internal/uplink/uplink.go's register method line-for-line; it doesn't
// take or return a State because none of these lines are conditioned on
// anything the server has said.
//
// replay must be true when this call is driving a replayed transcript into
// an already-established connection rather than a genuinely fresh one —
// Start is a live-only entry point (see docs/keeper-design.md's Part 3a
// section). Unlike every other action kind, Start's output isn't a
// reaction to an Input the caller already tagged with Replay, so that
// existing gating mechanism can't reach it on its own; replay=true is a
// hard no-op (nil, not just Replay-flagged actions) specifically so a
// caller can pass it unconditionally without needing to remember to skip
// calling Start at all during replay. Getting this wrong resends
// CAP LS/NICK/USER down a live socket on every replay — on this project,
// that means every code reload.
func Start(nick, pass, username, realname string, replay bool) []Action {
	if replay {
		return nil
	}
	if username == "" {
		username = "gobnc"
	}
	if realname == "" {
		realname = "GoBNC"
	}
	actions := []Action{{Kind: ActionSend, Line: "CAP LS 302"}}
	if pass != "" {
		actions = append(actions, Action{Kind: ActionSend, Line: "PASS " + pass})
	}
	actions = append(actions,
		Action{Kind: ActionSend, Line: "NICK " + nick},
		Action{Kind: ActionSend, Line: fmt.Sprintf("USER %s 0 * :%s", username, realname)},
	)
	return actions
}

// ActionKind identifies what an Action asks the caller to do.
type ActionKind int

const (
	// ActionSend: write Line to the uplink verbatim. The only kind of
	// action with a side effect that must happen regardless of Replay —
	// during replay there is no live uplink to write to, so callers must
	// suppress ActionSend during replay themselves (Step doesn't know
	// whether it's being driven by a real connection); every other action
	// kind carries Replay for the caller to gate on.
	ActionSend ActionKind = iota
	// ActionRegistered: registration completed successfully. This is the
	// action whose execution must be gated on Replay — auto-join,
	// on-connect perform, and "connected" notices to downstream clients
	// all key off this, and none of them should fire on a replayed
	// transcript (see the design brief's replay side-effect audit
	// requirement). Step itself does none of these; it only says
	// registration is done.
	ActionRegistered
	// ActionFailed: registration cannot complete (nick exhausted, server
	// ERROR, SASL required but failed). Err has the reason.
	ActionFailed
	// ActionResumeToken: the server issued this connection a resume token
	// (Token). It becomes the session's token once this connection is the
	// session's (registered, or promoted from standby); until then the
	// caller keeps it apart from the one it presents.
	ActionResumeToken
)

func (k ActionKind) String() string {
	switch k {
	case ActionSend:
		return "send"
	case ActionRegistered:
		return "registered"
	case ActionFailed:
		return "failed"
	case ActionResumeToken:
		return "resume_token"
	default:
		return "unknown"
	}
}

// Action is one thing Step wants the caller to do. Exactly the fields
// relevant to Kind are meaningful; the rest are zero.
type Action struct {
	Kind    ActionKind
	Line    string // ActionSend
	Err     error  // ActionFailed
	Token   string // ActionResumeToken
	Resumed bool   // ActionRegistered: the session was resumed (State.Resumed)
	Replay  bool   // copied from the triggering Input; see ActionKind docs
}

// Input is one message driving a Step call.
type Input struct {
	Msg irc.Message
	// Replay marks this message as replayed transcript rather than a line
	// just received live. Step's own logic does not branch on Replay at
	// all — the same code path produces the same State transitions and
	// the same Actions either way, which is the property that makes replay
	// provably identical to live. Replay exists solely to be copied onto
	// emitted Actions so the caller can gate execution of the side effects
	// those actions describe.
	Replay bool
}

// Step advances the state machine by one message. Once Phase is
// PhaseComplete or PhaseFailed, Step is a no-op (returns s unchanged, no
// actions) — the caller is expected to stop stepping, but a stray extra
// call (e.g. a line arriving just after completion) can't corrupt state.
func Step(s State, in Input) (State, []Action) {
	if s.Phase == PhaseComplete || s.Phase == PhaseFailed {
		return s, nil
	}

	msg := in.Msg
	switch msg.Command {
	case "CAP":
		return stepCAP(s, in)

	case "AUTHENTICATE":
		return stepAuthenticate(s, in)

	case "RESUME":
		return stepResume(s, in)
	case "FAIL":
		if strings.EqualFold(msg.Param(0), "RESUME") {
			if s.Phase != PhaseResuming {
				return s, nil
			}
			return stepResumeFail(s, in)
		}
		return stepHydra(s, in)
	case "HYDRA":
		return stepHydra(s, in)

	case "900":
		return stepLoggedIn(s, in)
	case "903", "904", "905", "906", "907": // SASL outcomes
		return stepSASLOutcome(s, in)

	case "001":
		s.GotWelcome = true
		if len(msg.Params) > 0 {
			s.Nick = msg.Params[0]
		}
		if s.Phase == PhaseCAPNegotiation || s.Phase == PhaseResuming {
			s.Phase = PhaseAwaitingWelcome
		}
		return s, nil

	case "002":
		s.RPL002 = welcomeTail(msg.Params)
		return s, nil
	case "003":
		s.RPL003 = welcomeTail(msg.Params)
		return s, nil
	case "004":
		s.RPL004 = welcomeTail(msg.Params)
		return s, nil
	case "005":
		// ISUPPORT is irreducible: the server sends it once and never
		// again reliably on a live connection, and it can span multiple
		// 005 lines. Parse005 accumulates — see irc.ISUPPORT.
		s.ISUPPORT.Parse005(msg.Params)
		return s, nil

	case "375", "372":
		return s, nil

	case "376", "422": // end of MOTD / no MOTD
		if !s.GotWelcome || s.Attach != nil {
			// Not actually registered yet; or a standby, which completes
			// on HYDRA STANDBY instead (the server sends it no MOTD).
			return s, nil
		}
		s.Phase = PhaseComplete
		return s, []Action{{Kind: ActionRegistered, Resumed: s.Resumed, Replay: in.Replay}}

	case "432", "433", "437": // erroneous/in-use/unavailable nick
		return stepNickError(s, in)

	case "ERROR":
		s.Phase = PhaseFailed
		s.Err = fmt.Errorf("server ERROR: %s", msg.Trailing())
		return s, []Action{{Kind: ActionFailed, Err: s.Err, Replay: in.Replay}}

	default:
		return s, nil
	}
}

func stepCAP(s State, in Input) (State, []Action) {
	msg := in.Msg
	if len(msg.Params) < 2 {
		return s, nil
	}
	sub := strings.ToUpper(msg.Params[1])
	trailing := msg.Trailing()

	switch sub {
	case "LS":
		for _, tok := range strings.Fields(trailing) {
			name, val, _ := strings.Cut(tok, "=")
			s.Offered[name] = val
		}
		// CAP 302 LS may span multiple lines; a "*" third param means more
		// are coming and this line is not the one to react to yet.
		if len(msg.Params) >= 3 && msg.Params[2] == "*" {
			return s, nil
		}
		var req []string
		for _, want := range DesiredCaps {
			if want == "sasl" && !s.SASL.Wanted {
				continue
			}
			if want == "userhost-in-names" && !s.UserhostInNames {
				continue
			}
			if _, ok := s.Offered[want]; ok {
				req = append(req, want)
			}
		}
		if s.Hydra || s.Attach != nil {
			if name := s.hydraCapToRequest(); name != "" {
				req = append(req, name)
			}
		}
		// Resume is requested whenever offered, also without a token to
		// present (and on a standby): negotiating it is what makes the
		// server issue the token this connection can be resumed with.
		var pre []Action
		if name := s.resumeCapToRequest(); name != "" {
			req = append(req, name)
		} else {
			// The full offer is known and has no resume: a nick
			// collision deferred for a resume (stepNickError) is real.
			var fatal bool
			if s, pre, fatal = ruleOutResume(s, in); fatal {
				return s, pre
			}
		}
		if s.Attach != nil {
			if err := attachCapsMissing(s); err != nil {
				return fail(s, in, err)
			}
		}
		if len(req) == 0 {
			s.Phase = PhaseAwaitingWelcome
			return s, append(pre, capEnd(s, in)...)
		}
		return s, append(pre, Action{Kind: ActionSend, Line: "CAP REQ :" + strings.Join(req, " "), Replay: in.Replay})

	case "ACK":
		acked := false
		for _, raw := range strings.Fields(trailing) {
			name, _, _ := strings.Cut(strings.TrimPrefix(raw, "-"), "=")
			s.Acked[name] = true
			if name == "sasl" {
				acked = true
			}
		}
		if s.Phase != PhaseCAPNegotiation {
			// A further ACK (a server answering a REQ in pieces) while
			// SASL or RESUME is under way changes nothing.
			return s, nil
		}
		if s.SASL.Wanted && acked {
			// SASL first, then RESUME: the spec allows it, and a server
			// that matches the token against the account requires it.
			return startSASL(s, in)
		}
		if s.Attach != nil {
			return fail(s, in, fmt.Errorf("hydra attach: server did not ACK sasl"))
		}
		return finishNegotiation(s, in)

	case "NAK":
		if s.Attach != nil {
			return fail(s, in, fmt.Errorf("hydra attach: server refused capabilities %q", trailing))
		}
		// Whatever was refused, there is no resume on this connection.
		var pre []Action
		var fatal bool
		if s, pre, fatal = ruleOutResume(s, in); fatal {
			return s, pre
		}
		s.Phase = PhaseAwaitingWelcome
		return s, append(pre, capEnd(s, in)...)

	default: // NEW, DEL, LIST — not registration-phase concerns
		return s, nil
	}
}

// attachCapsMissing reports why a standby registration cannot proceed with
// what the server offered: an attach needs the hydra capability,
// message-tags (deduplication across connections is by msgid),
// echo-message (a client confirms its own messages by their echo, to resend
// those a lost primary never delivered) and sasl.
func attachCapsMissing(s State) error {
	if s.hydraCapToRequest() == "" {
		return fmt.Errorf("hydra attach: server does not offer %s", strings.Join(HydraCapNames, " or "))
	}
	for _, c := range []string{"message-tags", "echo-message", "sasl"} {
		if _, ok := s.Offered[c]; !ok {
			return fmt.Errorf("hydra attach: server does not offer %s", c)
		}
	}
	return nil
}

// welcomeTail returns params after the target nick (params[0]), or nil if
// there's nothing beyond it — mirrors uplink.storeWelcomeTail.
func welcomeTail(params []string) []string {
	if len(params) <= 1 {
		return nil
	}
	return append([]string(nil), params[1:]...)
}
