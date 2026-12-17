package registration

import (
	"fmt"
	"strconv"
	"strings"
)

// HydraCapNames are the capability names under which a server may offer
// the IRCv3 hydra extension (multiple attachments of one session — see
// docs/hydra.md), in order of preference. The draft name is what the
// specification asks implementations to use; undernet.org/hydra is the
// first implementation's vendor name, which the draft says a client SHOULD
// accept until the draft name is adopted. The two are otherwise identical.
var HydraCapNames = []string{"draft/hydra", "undernet.org/hydra"}

// HydraAttach configures a standby registration: instead of registering a
// new client, the connection presents HYDRA ATTACH <SessionID> <Token>
// between SASL success and CAP END and becomes a passive mirror of an
// existing session.
type HydraAttach struct {
	SessionID string
	Token     string
}

// HydraFailError is the PhaseFailed reason for a standby registration the
// server refused with FAIL HYDRA <Code> (STALE_TOKEN, NOT_REACHABLE,
// RATE_LIMITED, …). The caller acts on Code — see the spec's Errors
// section — so it is kept apart from the human-readable description.
type HydraFailError struct {
	Code        string
	Description string
}

func (e *HydraFailError) Error() string {
	if e.Description == "" {
		return "hydra attach refused: " + e.Code
	}
	return fmt.Sprintf("hydra attach refused: %s (%s)", e.Code, e.Description)
}

// NewAttach creates the starting State for a hydra standby registration.
// SASL is mandatory for an attach (the server refuses one that is not
// logged in with ACCOUNT_REQUIRED), so Required is forced on: a standby
// that could not authenticate fails here instead of reaching the server's
// refusal.
func NewAttach(sasl SASLConfig, attach HydraAttach) State {
	sasl.Wanted = true
	sasl.Required = true
	s := New("", "", false, sasl)
	a := attach
	s.Attach = &a
	return s
}

// HydraCap returns the hydra capability name the server ACKed on this
// connection, or "" if none was.
func (s State) HydraCap() string {
	for _, name := range HydraCapNames {
		if s.Acked[name] {
			return name
		}
	}
	return ""
}

// hydraCapToRequest returns the preferred hydra capability the server
// offered, or "" if it offered none.
func (s State) hydraCapToRequest() string {
	for _, name := range HydraCapNames {
		if _, ok := s.Offered[name]; ok {
			return name
		}
	}
	return ""
}

// capEnd returns the actions that end capability negotiation: CAP END, and
// for a standby registration the HYDRA ATTACH that must precede it (the
// server processes the attach once negotiation has ended, with the
// account the connection is logged in to at that point).
func capEnd(s State, in Input) []Action {
	var out []Action
	if s.Attach != nil {
		out = append(out, Action{Kind: ActionSend, Line: "HYDRA ATTACH " + s.Attach.SessionID + " " + s.Attach.Token, Replay: in.Replay})
	}
	return append(out, Action{Kind: ActionSend, Line: "CAP END", Replay: in.Replay})
}

// fail moves s to PhaseFailed with err.
func fail(s State, in Input, err error) (State, []Action) {
	s.Phase = PhaseFailed
	s.Err = err
	return s, []Action{{Kind: ActionFailed, Err: err, Replay: in.Replay}}
}

// stepHydra handles HYDRA and FAIL HYDRA lines seen during registration.
// Only a standby registration acts on them: HYDRA STANDBY completes it,
// FAIL HYDRA fails it. A primary registration's HYDRA SESSION or FAIL
// HYDRA (the cap alone makes it a hydra session) arrive after 001 and are
// handled by the driver, not here.
func stepHydra(s State, in Input) (State, []Action) {
	if s.Attach == nil {
		return s, nil
	}
	msg := in.Msg
	if msg.Command == "FAIL" {
		if len(msg.Params) < 2 || !strings.EqualFold(msg.Params[0], "HYDRA") {
			return s, nil
		}
		desc := ""
		if len(msg.Params) >= 3 {
			desc = msg.Params[len(msg.Params)-1]
		}
		return fail(s, in, &HydraFailError{Code: msg.Params[1], Description: desc})
	}
	// HYDRA STANDBY <generation> <attach-id>
	if len(msg.Params) < 3 || !strings.EqualFold(msg.Params[0], "STANDBY") {
		return s, nil
	}
	gen, err := strconv.ParseUint(msg.Params[1], 10, 64)
	if err != nil {
		return s, nil
	}
	s.HydraGeneration = gen
	s.HydraAttachID = msg.Params[2]
	s.Phase = PhaseComplete
	return s, []Action{{Kind: ActionRegistered, Replay: in.Replay}}
}
