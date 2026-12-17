package registration

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func plainSASL() SASLConfig {
	return SASLConfig{Wanted: true, User: "alice", Pass: "secret"}
}

// TestHydraCapRequestedOnlyWhenEnabled: the primary asks for the hydra
// capability only for a network with hydra on, and prefers the draft name
// when both are offered.
func TestHydraCapRequestedOnlyWhenEnabled(t *testing.T) {
	ls := ":srv CAP * LS :message-tags echo-message sasl=PLAIN undernet.org/hydra draft/hydra"

	s := New("alice", "", false, plainSASL())
	_, acts := step(t, s, ls)
	if req := lastSendLine(t, acts); strings.Contains(req, "hydra") {
		t.Fatalf("hydra off: CAP REQ %q must not ask for hydra", req)
	}

	s = New("alice", "", false, plainSASL())
	s.Hydra = true
	_, acts = step(t, s, ls)
	req := lastSendLine(t, acts)
	if !strings.Contains(req, "draft/hydra") || strings.Contains(req, "undernet.org/hydra") {
		t.Fatalf("hydra on: CAP REQ %q, want draft/hydra only", req)
	}

	s = New("alice", "", false, plainSASL())
	s.Hydra = true
	s, acts = step(t, s, ":srv CAP * LS :message-tags echo-message sasl=PLAIN undernet.org/hydra")
	if req := lastSendLine(t, acts); !strings.Contains(req, "undernet.org/hydra") {
		t.Fatalf("vendor-only: CAP REQ %q, want undernet.org/hydra", req)
	}
	s, _ = step(t, s, ":srv CAP * ACK :message-tags echo-message sasl undernet.org/hydra")
	if got := s.HydraCap(); got != "undernet.org/hydra" {
		t.Fatalf("HydraCap = %q", got)
	}
}

// TestHydraPrimaryLoggedIn: LoggedIn records SASL success, which the
// caller checks (only a session logged in by CAP END is made a hydra
// session).
func TestHydraPrimaryLoggedIn(t *testing.T) {
	s := New("alice", "", false, plainSASL())
	s, _ = step(t, s, ":srv CAP * LS :sasl=PLAIN")
	s, _ = step(t, s, ":srv CAP * ACK :sasl")
	s, _ = step(t, s, "AUTHENTICATE +")
	if s.LoggedIn {
		t.Fatal("LoggedIn before any outcome")
	}
	s, _ = step(t, s, ":srv 903 * :SASL authentication successful")
	if !s.LoggedIn {
		t.Fatal("LoggedIn not set by 903")
	}
}

// TestHydraAttachHappyPath drives a standby registration end to end: the
// attach goes out after SASL and before CAP END, the MOTD-less welcome
// does not complete it, and HYDRA STANDBY does.
func TestHydraAttachHappyPath(t *testing.T) {
	s := NewAttach(SASLConfig{User: "alice", Pass: "secret"}, HydraAttach{SessionID: "sid1", Token: "0.tok"})
	s, acts := step(t, s, ":srv CAP * LS :message-tags echo-message server-time sasl=PLAIN draft/hydra")
	req := lastSendLine(t, acts)
	for _, c := range []string{"message-tags", "server-time", "sasl", "draft/hydra"} {
		if !slices.Contains(strings.Fields(strings.TrimPrefix(req, "CAP REQ :")), c) {
			t.Fatalf("CAP REQ %q lacks %s", req, c)
		}
	}
	s, acts = step(t, s, ":srv CAP * ACK :message-tags echo-message server-time sasl draft/hydra")
	if got := lastSendLine(t, acts); got != "AUTHENTICATE PLAIN" {
		t.Fatalf("after ACK sent %q", got)
	}
	s, _ = step(t, s, "AUTHENTICATE +")
	s, _ = step(t, s, ":srv 900 * alice!a@h alice :You are now logged in")
	s, acts = step(t, s, ":srv 903 * :SASL authentication successful")
	if got := sendLines(acts); !slices.Equal(got, []string{"HYDRA ATTACH sid1 0.tok", "CAP END"}) {
		t.Fatalf("after 903 sent %q, want HYDRA ATTACH then CAP END", got)
	}
	s, _ = step(t, s, ":srv 001 alice :Welcome")
	s, _ = step(t, s, ":srv 005 alice NICKLEN=15 :are supported")
	s, acts = step(t, s, ":srv 422 alice :MOTD File is missing")
	if s.Phase == PhaseComplete || len(acts) != 0 {
		t.Fatalf("standby completed on 422: phase %v acts %+v", s.Phase, acts)
	}
	s, _ = step(t, s, ":alice!a@h JOIN #chat")
	s, acts = step(t, s, ":srv HYDRA STANDBY 3 2:17/4")
	if s.Phase != PhaseComplete || len(acts) != 1 || acts[0].Kind != ActionRegistered {
		t.Fatalf("HYDRA STANDBY: phase %v acts %+v", s.Phase, acts)
	}
	if s.HydraGeneration != 3 || s.HydraAttachID != "2:17/4" || s.Nick != "alice" {
		t.Fatalf("gen %d attach %q nick %q", s.HydraGeneration, s.HydraAttachID, s.Nick)
	}
}

// TestHydraAttachFailHydra: a FAIL HYDRA fails the standby with the code
// available to the caller.
func TestHydraAttachFailHydra(t *testing.T) {
	s := NewAttach(SASLConfig{User: "alice", Pass: "secret"}, HydraAttach{SessionID: "sid1", Token: "0.tok"})
	s, _ = step(t, s, ":srv CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	s, _ = step(t, s, ":srv CAP * ACK :message-tags echo-message sasl draft/hydra")
	s, _ = step(t, s, "AUTHENTICATE +")
	s, _ = step(t, s, ":srv 903 * :SASL authentication successful")
	s, acts := step(t, s, ":srv FAIL HYDRA STALE_TOKEN :The attach token is of an earlier generation")
	if s.Phase != PhaseFailed || len(acts) != 1 || acts[0].Kind != ActionFailed {
		t.Fatalf("phase %v acts %+v", s.Phase, acts)
	}
	var he *HydraFailError
	if !errors.As(s.Err, &he) || he.Code != "STALE_TOKEN" {
		t.Fatalf("Err = %v, want HydraFailError STALE_TOKEN", s.Err)
	}
}

// TestHydraAttachNeedsServerSupport: an attach to a server that does not
// offer hydra, message-tags or sasl fails at CAP LS instead of sending a
// doomed HYDRA ATTACH.
func TestHydraAttachNeedsServerSupport(t *testing.T) {
	for _, ls := range []string{
		":srv CAP * LS :message-tags echo-message sasl=PLAIN",
		":srv CAP * LS :sasl=PLAIN draft/hydra",
		":srv CAP * LS :message-tags echo-message draft/hydra",
		":srv CAP * LS :message-tags sasl=PLAIN draft/hydra", // no echo-message
	} {
		s := NewAttach(SASLConfig{User: "alice", Pass: "secret"}, HydraAttach{SessionID: "s", Token: "t"})
		s, acts := step(t, s, ls)
		if s.Phase != PhaseFailed || containsSendLine(acts, "HYDRA") {
			t.Fatalf("%s: phase %v acts %+v", ls, s.Phase, acts)
		}
	}
}

// TestHydraAttachSASLFailureFails: SASL is mandatory for a standby even if
// the network does not require it for its primary.
func TestHydraAttachSASLFailureFails(t *testing.T) {
	s := NewAttach(SASLConfig{User: "alice", Pass: "secret"}, HydraAttach{SessionID: "s", Token: "t"})
	s, _ = step(t, s, ":srv CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	s, _ = step(t, s, ":srv CAP * ACK :message-tags echo-message sasl draft/hydra")
	s, _ = step(t, s, "AUTHENTICATE +")
	s, acts := step(t, s, ":srv 904 * :SASL authentication failed")
	if s.Phase != PhaseFailed || containsSendLine(acts, "HYDRA ATTACH") {
		t.Fatalf("phase %v acts %+v", s.Phase, acts)
	}
}

// TestHydraLinesIgnoredByPrimaryRegistration: HYDRA/FAIL traffic does not
// affect a non-standby registration.
func TestHydraLinesIgnoredByPrimaryRegistration(t *testing.T) {
	s := New("alice", "", false, SASLConfig{})
	s, _ = step(t, s, ":srv 001 alice :Welcome")
	s2, acts := step(t, s, ":srv HYDRA STANDBY 0 1:1/1")
	if s2.Phase != s.Phase || len(acts) != 0 {
		t.Fatalf("primary reacted to HYDRA STANDBY: %v %+v", s2.Phase, acts)
	}
	s2, acts = step(t, s, ":srv FAIL HYDRA UNAVAILABLE :nope")
	if s2.Phase != s.Phase || len(acts) != 0 {
		t.Fatalf("primary reacted to FAIL HYDRA: %v %+v", s2.Phase, acts)
	}
}
