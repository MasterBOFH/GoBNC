package session

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"encoding/json"

	"github.com/MasterBOFH/GoBNC/internal/caps"
	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	gobnclog "github.com/MasterBOFH/GoBNC/internal/log"
	"github.com/MasterBOFH/GoBNC/internal/registration"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
	"github.com/google/uuid"
)

// DesiredCaps requested when available, post-registration (CAP NEW). This
// is Session's own copy of internal/uplink.DesiredCaps' list — during
// registration itself, internal/registration.Step owns the identical
// decision independently (it has its own copy, for the same
// small-package-no-shared-dependency reason keeper.NetworkID and
// brain.ChannelJoin already do); Session only needs this for caps a server
// advertises *after* registration completes, which registration.Step never
// sees (Step is a deliberate no-op past a terminal Phase).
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

// HandleLine is the single entry point for every line the uplink says,
// delivered by internal/server's demux from brain.Driver.Lines() — before,
// during, and forever after registration (see Driver.Lines' doc comment).
// This replaces the old uplink.Handler split (OnRegistrationLine/
// OnRegistered/OnMessage, each invoked by internal/uplink.Uplink itself at
// the right moment): there's no Uplink instance left to decide "the right
// moment" on Session's behalf, so Session decides it here, from the raw
// line stream directly, the same way registration.Step does.
//
// seq is the keeper's own sequence number for raw (keeper.LineMsg.Seq) —
// stashed for maybeStoreHistory to key an idempotent insert on (see
// store.Message.KeeperSeq's doc comment), since a resumed brain replays a
// network's full retained backlog unconditionally on every reattach.
func (s *Session) HandleLine(raw []byte, seq uint64) {
	s.mu.Lock()
	s.lineSeq = seq
	s.uplinkLive = true
	reconnecting := s.uplinkDown
	s.mu.Unlock()
	if reconnecting {
		// First line from a new uplink connection.
		s.busMu.Lock()
		s.mu.Lock()
		s.uplinkDown = false
		s.mu.Unlock()
		s.busMu.Unlock()
		s.recordState(wire.NetConnecting, "")
	}
	msg, err := irc.Parse(string(raw))
	if err != nil {
		s.log.Warn("parse error", "line", gobnclog.RedactIRC(string(raw)), "err", err)
		return
	}
	// Belt-and-suspenders: uplink keepalive must never reach clients, and
	// the keeper answers PING autonomously — see internal/keeper's package
	// doc — so this is never itself an action Session needs to take.
	if msg.Command == "PING" || msg.Command == "PONG" {
		return
	}
	if !s.Registered() {
		// applyState is a pure state-cache updater with no fan-out of its
		// own (see state.go). Feeding it every registration line as it
		// arrives — rather than only snapshotting once at registration
		// completion, the way OnRegistered used to copy from
		// *uplink.Uplink's own incrementally-built fields — is what lets
		// HandleRegistered below not need a registration.State parameter
		// at all: by the time completeRegistration runs, s.isupport/
		// s.rpl002-4/s.ircd/s.self.UModes are already exactly right.
		s.noteResumeRegistrationLine(msg)
		s.busMu.Lock()
		s.applyState(msg)
		s.busMu.Unlock()
		s.HandleRegistrationLine(msg)
		return
	}
	if s.absorbResumeReplay(msg) {
		return
	}
	if s.consumeResyncNames(msg) {
		return
	}
	// Post-registration, HandleMessage applies state itself — and must be
	// the only thing that does: it stores history first, and QUIT/NICK
	// history is keyed by the channels the nick is in, which applyState
	// would already have removed it from.
	s.HandleMessage(msg)
}

// HandleRegistrationLine relays pre-registration traffic to clients
// that attached before uplink welcome completed, and detects registration
// completion directly from the wire (376/422 after 001) rather than
// waiting on a separate signal from Driver.Results() — see HandleLine's
// doc comment. Using the same 376/422-after-001 signal
// registration.Step itself uses (see registration.go's Step) means this
// can never race a companion "registration complete" notification arriving
// on a different channel in the wrong order, because there is no companion
// notification for the success path anymore; internal/server's demux only
// needs Driver.Results() for the *failure* path (deadline, nick ladder
// exhausted, SASL required — none of which are otherwise observable in the
// raw line stream), which HandleDisconnect already covers.
func (s *Session) HandleRegistrationLine(msg irc.Message) {
	switch msg.Command {
	case "CAP":
		s.handleCAPLine(msg, false)
		return
	case "AUTHENTICATE":
		return
	case "900", "901", "903", "904", "905", "906", "907", "908":
		s.applyAccountFromSASL(msg)
		if s.Network.SASL {
			// Flags only — the passthrough offer this outcome decides is
			// computed once, in completeRegistration.
			s.mu.Lock()
			s.noteBouncerSASLOutcomeLocked(msg.Command)
			s.mu.Unlock()
			s.broadcastBouncerSASLFailure(msg)
		}
		return
	case "432", "433", "437":
		// The Server buffer's module-only rows keep every one (the lite client's Server buffer
		// shows the nick in use and the next nick tried, as the uplink said them).
		s.keepServerRow(msg)
		// Not relayed here unconditionally: whether a given nick error is
		// the terminal one (ladder exhausted) or gets silently swallowed
		// (ladder tries the next candidate) is a registration.Step-owned
		// decision Session doesn't replicate — see nick.go's
		// nextLadderNick. Only the terminal one should ever reach a
		// client (matches internal/uplink's old behavior: emitRegistrationLine
		// only ran on the ladder-exhausted return path, never on a
		// swallowed continue). Stashed here and surfaced by
		// HandleDisconnect exactly when the failure it's reporting really
		// is this nick error — see its own doc comment.
		s.mu.Lock()
		s.lastNickErrorLine = msg
		s.hasLastNickErrorLine = true
		s.mu.Unlock()
		return
	}

	s.busMu.Lock() // 001 sets our nick
	s.mu.Lock()
	if msg.Command == "001" && len(msg.Params) > 0 {
		actual := msg.Params[0]
		s.ensureSelfLocked(actual)
		s.self.Nick = actual
		if src := strings.TrimSpace(msg.Source); src != "" {
			s.uplinkServer = src
		}
		s.gotWelcome = true
	}
	visible := isRegistrationVisible(msg.Command)
	if visible {
		s.regBuffer = append(s.regBuffer, msg)
	}
	// The burst's numerics, the server's notices before it (NOTICE AUTH :*** Looking up your
	// hostname) and an ERROR are the Server buffer's module-only rows (Rete A3131).
	storeRow := (visible && (isNumeric(msg.Command) || msg.Command == "NOTICE")) || msg.Command == "ERROR"
	type regTarget struct {
		d        Downlink
		nickFrom string // non-empty: self-NICK nickFrom → msg.Params[0] before this 001
	}
	var targets []regTarget
	if visible {
		targets = make([]regTarget, 0, len(s.awaitingUplink))
		for id := range s.awaitingUplink {
			d, ok := s.downlinks[id]
			if !ok {
				continue
			}
			t := regTarget{d: d}
			if msg.Command == "001" && len(msg.Params) > 0 {
				actual := msg.Params[0]
				told := s.awaitingNick[id]
				if told != "" && told != "*" && !s.isupport.CaseMapping.Equal(told, actual) {
					t.nickFrom = told
				}
				s.awaitingNick[id] = actual
			}
			targets = append(targets, t)
		}
	}
	gotWelcome := s.gotWelcome
	ident := s.networkIdent()
	s.mu.Unlock()
	s.busMu.Unlock()
	if storeRow {
		s.keepServerRow(msg)
	}

	if visible {
		for _, t := range targets {
			if t.nickFrom != "" {
				_ = t.d.Send(s.rewriteFor(t.d, irc.Message{
					Source:  t.nickFrom + "!" + ident + "@" + ServerName,
					Command: "NICK",
					Params:  []string{msg.Params[0]},
				}))
			}
			_ = t.d.Send(s.rewriteFor(t.d, msg))
		}
	}

	if (msg.Command == "376" || msg.Command == "422") && gotWelcome {
		s.completeRegistration()
		s.RefreshSilence()
	}
}

// isRegistrationVisible reports whether a command should be relayed to
// clients waiting on uplink registration. Mirrors internal/uplink.go's
// register() switch: NOTICE and MODE were always relayed via their own
// explicit case (never gated by the old isRegistrationVisible function at
// all — that function only ever guarded register()'s default branch, i.e.
// numerics with no case of their own), and 432/433/437 are deliberately
// excluded here even though they're 3-digit numerics — see
// HandleRegistrationLine's own case for why those need different handling
// entirely, not just a "relay or don't" decision made from the command
// name alone.
func isRegistrationVisible(cmd string) bool {
	switch strings.ToUpper(cmd) {
	case "NOTICE", "MODE":
		return true
	case "CAP", "AUTHENTICATE", "PING", "PONG", "ERROR",
		"432", "433", "437",
		"900", "901", "902", "903", "904", "905", "906", "907", "908":
		return false
	}
	if len(cmd) == 3 {
		for i := 0; i < 3; i++ {
			if cmd[i] < '0' || cmd[i] > '9' {
				return false
			}
		}
		return true
	}
	return false
}

// completeRegistration replaces OnRegistered's body — see HandleLine's doc
// comment for why it no longer takes a registration.State: every field the
// old snapshot copied is already current on Session by the time this runs,
// having been kept that way incrementally as each line arrived. Guarded so
// a stray extra 376/422 (or, in principle, a duplicate call from anywhere
// else) can't re-fire the completion side effects.
func (s *Session) completeRegistration() {
	s.busMu.Lock() // registered flips: the snapshot's state
	s.mu.Lock()
	if s.registered {
		s.mu.Unlock()
		s.busMu.Unlock()
		return
	}
	prevOffer := caps.Offered(nil) // a fresh registration always starts from an empty upCaps (see HandleDisconnect)
	s.registered = true
	if s.bouncerSASLPending {
		// sasl was ACK'd for the bouncer but no outcome ever came:
		// registration.startSASL found no mechanism it could use and
		// sent CAP END instead. The bouncer isn't going to authenticate —
		// hand sasl to clients (rule 4 in bouncerOwnsSASLLocked).
		s.bouncerSASLPending = false
		s.bouncerSASLFailed = true
	}
	nick := s.self.Nick
	// Clients that watched live registration are done awaiting.
	awaiting := make([]Downlink, 0, len(s.awaitingUplink))
	for id := range s.awaitingUplink {
		if d, ok := s.downlinks[id]; ok {
			awaiting = append(awaiting, d)
		}
	}
	s.awaitingUplink = make(map[ClientID]bool)
	s.awaitingNick = make(map[ClientID]string)
	s.regBuffer = nil
	loggedIn, haveLogin := s.rplLoggedInLocked()
	s.mu.Unlock()
	s.busMu.Unlock()

	_, nowSASL := s.refreshSASLOffer()
	s.mu.Lock()
	nowOffer := caps.Offered(s.upCaps)
	if nowSASL != "" {
		nowOffer = append(nowOffer, nowSASL)
	}
	// Clients held across a resume: those caps the resumed connection
	// lacks are withdrawn; a registration that did not resume sends them
	// away (uplink_resume.go).
	var heldDels []Downlink
	capDels := s.resumeCapDelsLocked(nowOffer)
	if len(capDels) > 0 {
		for id := range s.heldResume {
			if d, ok := s.downlinks[id]; ok && d.HasCap("cap-notify") {
				heldDels = append(heldDels, d)
			}
		}
	}
	kick := s.startResumeReplayLocked()
	s.mu.Unlock()

	if len(kick) > 0 {
		s.log.Info("uplink registered afresh; the held clients' session is gone", "clients", len(kick))
		errMsg := irc.Message{Command: "ERROR", Params: []string{errResumeFailed.Error()}}
		for _, d := range kick {
			_ = d.Send(errMsg)
			s.Detach(d.ID())
		}
	}
	for _, d := range heldDels {
		for _, n := range capDels {
			d.ClearCap(caps.CapName(n))
			d.ClearSeenCap(caps.CapName(n))
		}
		_ = d.Send(irc.Message{Source: ServerName, Command: "CAP", Params: []string{"*", "DEL", strings.Join(capDels, " ")}})
	}

	s.log.Info("uplink registered", "nick", nick)
	s.recordState(wire.NetRegistered, "")
	if added := caps.Diff(prevOffer, nowOffer); len(added) > 0 {
		s.broadcastCapNotify("NEW", added)
	}
	for _, d := range awaiting {
		if haveLogin {
			_ = d.Send(s.rewriteFor(d, loggedIn))
		}
		s.notifyAttachCaps(d)
	}
	s.flushHeldAfterRegister()
}

// handleCAPLine interprets one CAP line from the uplink and updates
// Session's own caps/SASL-availability bookkeeping — the merger of what
// internal/uplink.Uplink.handleCAP (raw CAP parsing) and
// session.Session.OnCapsChanged/OnSASLOffer (client-facing notification)
// used to split across two types, now that there's only Session left to do
// either. Called for every CAP line, pre- and post-registration:
// pre-registration, registration.Step already owns the CAP LS/REQ/END
// *protocol* (deciding what to request, when to end negotiation) — the
// only thing left for Session to do is track what got ACK'd, so it's
// accurate the moment registration completes. registered controls the
// client-facing side (broadcastCapNotify, OnCapNAK, SASL-offer-change,
// and — new in this cutover, since nothing else does it anymore now that
// Uplink itself is gone — auto-REQing newly desired caps advertised via a
// post-registration CAP NEW, which registration.Step can never see because
// Step no-ops past a terminal Phase).
func (s *Session) handleCAPLine(msg irc.Message, registered bool) {
	if len(msg.Params) < 2 {
		return
	}
	// CAP ACK/NEW/DEL change the caps a snapshot reports.
	s.busMu.Lock()
	defer s.busMu.Unlock()
	sub := strings.ToUpper(msg.Params[1])
	trailing := msg.Trailing()
	switch sub {
	case "LS":
		available := parseCapList(trailing)
		if v, ok := available["sasl"]; ok {
			s.mu.Lock()
			s.noteSASLOfferLocked(v)
			s.mu.Unlock()
		}
	case "ACK":
		s.mu.Lock()
		prevOffer := caps.Offered(s.upCaps)
		if s.saslOffer != "" {
			prevOffer = append(prevOffer, s.saslOffer)
		}
		var added []string
		for _, raw := range strings.Fields(trailing) {
			raw = strings.TrimPrefix(raw, "-")
			name, val, _ := strings.Cut(raw, "=")
			if name == "sasl" && val != "" {
				s.noteSASLOfferLocked(val)
			}
			if !s.upCaps[name] {
				added = append(added, name)
			}
			s.upCaps[name] = true
		}
		s.mu.Unlock()
		if len(added) > 0 {
			s.pushBlob("caps", keeper.BlobModeReplace, s.blobCapsValue())
		}
		for _, name := range added {
			if registration.IsResumeCap(name) {
				// The keeper's own shutdown says BRB, not QUIT, to a
				// network holding this key (keeper.BlobKeyResumable), so
				// the session survives for the next brain+keeper to
				// resume. Presence is the signal; the value is filler.
				s.pushBlob(keeper.BlobKeyResumable, keeper.BlobModeReplace, []byte("1"))
			}
		}
		// Bouncer-owned SASL: a CAP ACK granting sasl is exactly what
		// registration.startSASL waits for before sending AUTHENTICATE
		// (internal/registration/sasl.go) — the moment the bouncer is
		// about to authenticate, worth a NOTICE to this network's clients.
		// Client-driven passthrough SASL is deliberately excluded (that's
		// the client's own CAP REQ, not the bouncer's). Post-registration
		// the same holds: the only way sasl gets ACK'd then is the NEW
		// case's own re-REQ below, which brain.Driver answers with a
		// registration.StepPost AUTHENTICATE exchange.
		if s.Network.SASL {
			for _, name := range added {
				if name != "sasl" {
					continue
				}
				// Whose REQ was this? During registration, always the
				// bouncer's. After it, the bouncer's only if the NEW case
				// below marked one pending — otherwise it's a client's
				// passthrough REQ (only possible once the bouncer's own
				// attempt has failed), which is not ours to announce.
				s.mu.Lock()
				bouncer := !registered || s.bouncerSASLPending
				if bouncer {
					s.bouncerSASLPending = true
				}
				s.mu.Unlock()
				if bouncer {
					s.Broadcast("SASL authentication starting")
				}
				break
			}
		}
		if !registered {
			return
		}
		_, nowSASL := s.refreshSASLOffer()
		s.mu.Lock()
		nowOffer := caps.Offered(s.upCaps)
		if nowSASL != "" {
			nowOffer = append(nowOffer, nowSASL)
		}
		s.mu.Unlock()
		if gained := caps.Diff(prevOffer, nowOffer); len(gained) > 0 {
			s.broadcastCapNotify("NEW", gained)
		}
		for _, name := range added {
			if name == "sasl" {
				s.finishSASLWaiters(true)
				break
			}
		}
	case "NAK":
		if !registered {
			return
		}
		var names []string
		for _, raw := range strings.Fields(trailing) {
			raw = strings.TrimPrefix(raw, "-")
			name, _, _ := strings.Cut(raw, "=")
			names = append(names, name)
		}
		s.OnCapNAK(names)
	case "NEW":
		if !registered {
			return
		}
		available := parseCapList(trailing)
		// Bouncer-owned SASL: re-REQing sasl here is what starts a
		// post-registration re-auth (the ACK triggers
		// registration.StepPost via brain.Driver), which is wanted when
		// sasl wasn't available at connect time or we've since been
		// logged out (901) — and not when we're still logged in (900
		// seen, no 901 since: an ircd re-advertising sasl around a
		// services restart must not make an authenticated session start
		// over), nor while an exchange — ours, or a client's passthrough
		// one (rule 5 in bouncerOwnsSASLLocked) — is already in flight,
		// nor when the offered mechanisms are ones we can't use (then
		// clients get sasl instead, rule 4). While the bouncer is going
		// to try, clients get nothing (rule 2): the offer is withdrawn
		// and any client REQ waiting on the uplink is NAK'd.
		bouncerTry := false
		if v, ok := available["sasl"]; ok {
			s.mu.Lock()
			s.noteSASLOfferLocked(v)
			if s.Network.SASL && !s.loggedIn && !s.bouncerSASLPending && s.saslClient == "" && !s.upCaps["sasl"] {
				if s.bouncerSASLMechUsableLocked() {
					bouncerTry = true
					s.bouncerSASLPending = true
					s.bouncerSASLFailed = false
				} else {
					s.bouncerSASLFailed = true
				}
			}
			s.mu.Unlock()
			if bouncerTry {
				s.finishSASLWaiters(false)
			}
			s.syncSASLOffer()
		}
		req := s.capNewRequest(available, bouncerTry)
		if len(req) > 0 && s.driver != nil {
			_ = s.driver.WriteRaw(s.netID, "CAP REQ :"+strings.Join(req, " "))
		}
	case "DEL":
		if !registered {
			return
		}
		s.mu.Lock()
		prevOffer := caps.Offered(s.upCaps)
		if s.saslOffer != "" {
			prevOffer = append(prevOffer, s.saslOffer)
		}
		var removed []string
		for _, name := range strings.Fields(trailing) {
			name = strings.TrimPrefix(name, "-")
			name, _, _ = strings.Cut(name, "=")
			if s.upCaps[name] {
				delete(s.upCaps, name)
				removed = append(removed, name)
			}
			if name == "sasl" {
				s.upSASLAvailable = false
				s.upSASLMechs = nil
				// An exchange the ircd just pulled sasl out from under
				// isn't going to produce an outcome; let the next CAP NEW
				// start a fresh one.
				s.bouncerSASLPending = false
			}
		}
		s.mu.Unlock()
		if len(removed) > 0 {
			s.pushBlob("caps", keeper.BlobModeReplace, s.blobCapsValue())
		}
		for _, name := range removed {
			if registration.IsResumeCap(name) {
				s.pushBlob(keeper.BlobKeyResumable, keeper.BlobModeDelete, nil)
			}
		}
		// sasl's own DEL notice, if any, falls out of this diff naturally:
		// refreshSASLOffer recomputes saslOffer from the fields just
		// cleared above, so a lost sasl offer is already reflected in
		// nowOffer below, same as any other lost cap.
		_, nowSASL := s.refreshSASLOffer()
		s.mu.Lock()
		nowOffer := caps.Offered(s.upCaps)
		if nowSASL != "" {
			nowOffer = append(nowOffer, nowSASL)
		}
		s.mu.Unlock()
		if lost := caps.Diff(nowOffer, prevOffer); len(lost) > 0 {
			s.broadcastCapNotify("DEL", lost)
		}
		for _, name := range removed {
			if name == "sasl" {
				s.finishSASLWaiters(false)
				break
			}
		}
	}
}

// noteSASLOfferLocked records sasl availability/mechs from a CAP LS/NEW/ACK
// value — ported from internal/uplink.Uplink.noteSASLOffer's "present"
// branch (the "not present" branch is handleCAPLine's DEL case, which
// clears these fields directly instead). Caller must hold s.mu.
func (s *Session) noteSASLOfferLocked(val string) {
	s.upSASLAvailable = true
	if val == "" {
		return
	}
	var mechs []string
	for _, m := range strings.Split(val, ",") {
		m = strings.TrimSpace(m)
		if m != "" {
			mechs = append(mechs, m)
		}
	}
	if len(mechs) > 0 {
		s.upSASLMechs = mechs
	}
}

// capNewRequest is what a CAP NEW offering available makes us REQ: the DesiredCaps offered and
// not already enabled; sasl only when the bouncer will try it (bouncerTry), userhost-in-names
// only for a module's member metadata (StateMemberMeta) — IRC clients WHO for hosts.
func (s *Session) capNewRequest(available map[string]string, bouncerTry bool) []string {
	var req []string
	for _, want := range DesiredCaps {
		if want == "sasl" && !bouncerTry {
			continue
		}
		if want == "userhost-in-names" && !s.StateFeatures().Has(StateMemberMeta) {
			continue
		}
		if _, ok := available[want]; ok && !s.HasUpCap(want) {
			req = append(req, want)
		}
	}
	return req
}

// parseCapList parses a CAP 302 list into name → value (value may be
// empty) — ported verbatim from internal/uplink/uplink.go.
func parseCapList(s string) map[string]string {
	out := make(map[string]string)
	for _, p := range strings.Fields(s) {
		name, val, _ := strings.Cut(p, "=")
		out[name] = val
	}
	return out
}

// broadcastCapNotify sends CAP NEW/DEL to clients that negotiated cap-notify.
// NEW is per client: only caps this client hasn't already been shown (in
// its CAP LS reply or an earlier NEW) are announced — a client held across
// a resume, or attached across any re-registration, already has the caps
// the fresh uplink re-ACKs, and from its side nothing changed. DEL forgets
// the cap as seen so a later NEW for it is announced again.
func (s *Session) broadcastCapNotify(sub string, names []string) {
	if len(names) == 0 {
		return
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, d := range s.downlinks {
		if !d.HasCap("cap-notify") {
			continue
		}
		send := names
		switch sub {
		case "DEL":
			for _, n := range names {
				d.ClearCap(caps.CapName(n))
				d.ClearSeenCap(caps.CapName(n))
			}
		case "NEW":
			send = send[:0:0]
			for _, n := range names {
				if d.HasSeenCap(caps.CapName(n)) {
					continue
				}
				// Record as seen so a later attach-time sync
				// (notifyAttachCaps) does not re-announce it.
				d.MarkSeenCap(caps.CapName(n))
				send = append(send, n)
			}
			if len(send) == 0 {
				continue
			}
		}
		_ = d.Send(irc.Message{
			Source:  ServerName,
			Command: "CAP",
			Params:  []string{"*", sub, strings.Join(send, " ")},
		})
	}
}

// HandleDisconnect replaces OnDisconnect's body — see internal/server's
// demux for the two signals that call it: a NetworkEventMsg{Disconnected}
// for a connection that died (registered or not), and a Driver Result with
// Phase == PhaseFailed for a registration attempt that failed without ever
// losing the connection on its own (deadline, nick ladder exhausted, SASL
// required) — see brain.Driver.failRegistration's doc comment for why that
// case has no corresponding NetworkEvent to react to instead. The two can
// both fire for a single mid-registration server-initiated disconnect
// (failRegistration is what turns *that* case into a Result, but the
// disconnect itself also produces its own NetworkEvent); calling this
// twice in that narrow case is benign — the same ephemeral state gets
// reset twice, and attached-but-still-registering clients may see the
// "Retrying..." NOTICE twice — not treated as worth a dedup mechanism.
//
// If the uplink had finished registration, clients get ERROR and are closed so
// they reconnect with a clean attach burst. If registration never completed
// (including reconnect attempts while clients are already attached and waiting),
// keep downlinks open, clear ephemeral registration state, and NOTICE the
// failure so /bnc remains usable.
func (s *Session) HandleDisconnect(err error) {
	reason := disconnectReason(err)
	resumable := s.uplinkResumable()

	s.busMu.Lock() // every piece of snapshot state resets below
	s.mu.Lock()
	wasRegistered := s.registered
	// A resumable session: keep the clients, the redial resumes it
	// (uplink_resume.go).
	held := s.holdForResumeLocked(resumable)
	s.log.Info("uplink down", "err", err, "registered", wasRegistered, "resumable", resumable, "held", held)
	nickErrLine := s.lastNickErrorLine
	hadNickErr := s.hasLastNickErrorLine
	s.lastNickErrorLine = irc.Message{}
	s.hasLastNickErrorLine = false
	// Module virtual clients stay attached across a disconnect (the module decides when they
	// go); only IRC clients are told and dropped.
	clients := make([]Downlink, 0, len(s.downlinks))
	virtual := make(map[ClientID]Downlink)
	awaiting := make(map[ClientID]bool, len(s.downlinks))
	for id, d := range s.downlinks {
		if isVirtual(d) {
			virtual[id] = d
		} else {
			clients = append(clients, d)
			awaiting[id] = true
		}
	}
	if wasRegistered && !held {
		s.downlinks = virtual
		s.awaitingUplink = make(map[ClientID]bool)
		s.awaitingNick = make(map[ClientID]string)
	} else if held {
		// Held clients are not awaiting a registration they would be
		// shown: the session goes on for them. Clients that attached
		// during an earlier gap and were never shown a burst still are.
		awaiting := make(map[ClientID]bool)
		for id, d := range s.downlinks {
			if !s.heldResume[id] && !isVirtual(d) {
				awaiting[id] = true
			}
		}
		s.awaitingUplink = awaiting
	} else {
		// Stay attached and keep waiting for the next successful registration.
		s.awaitingUplink = awaiting
	}
	s.regBuffer = nil
	s.registered = false
	s.gotWelcome = false
	s.upCaps = make(map[string]bool)
	s.upSASLAvailable = false
	s.upSASLMechs = nil
	s.saslOffer = ""
	s.saslWaiters = nil
	s.saslReqPending = false
	s.saslClient = ""
	s.bouncerSASLPending = false
	s.bouncerSASLFailed = false
	s.loggedIn = false
	s.rpl002, s.rpl003, s.rpl004 = nil, nil, nil
	s.uplinkServer = ""
	s.ircd = ""
	s.channels = make(map[string]*ChannelState)
	s.lastWHO = nil // a new connection's channels are seeded again (PollWHO)
	s.lastPollWHO = time.Time{}
	s.whoNamed = nil
	s.pendingJoinKeys = make(map[string]string)
	s.selfEcho = nil
	s.selfEchoSeq = 0
	if wasRegistered && !held {
		s.heldUntilReg = nil
	}
	s.heldFlushCancel = nil
	s.heldFlushSent = nil
	nick := s.Network.Nick
	user := s.Network.Username
	s.self = &User{Nick: nick, User: user, UModes: make(map[byte]bool)}
	s.users = map[string]*User{
		irc.CaseRFC1459.Canonical(nick): s.self,
	}
	s.isupport = irc.NewISUPPORT()
	s.tracker = NewRequestTracker()
	s.uplinkDown = true
	s.uplinkLive = false
	s.mu.Unlock()
	s.busMu.Unlock()
	s.recordState(wire.NetDisconnected, reason)

	if held {
		for _, d := range clients {
			// Told once, when the session's connection is lost; a redial
			// that fails before it registers changes nothing for them.
			if !wasRegistered || !s.isHeldForResume(d.ID()) {
				continue
			}
			_ = d.Send(s.rewriteFor(d, irc.Message{
				Source:  ServerName,
				Command: "NOTICE",
				Params:  []string{nickOrStar(nick), "Uplink connection lost (" + reason + "); resuming the session..."},
			}))
		}
		return
	}
	if wasRegistered {
		errMsg := irc.Message{Command: "ERROR", Params: []string{reason}}
		for _, d := range clients {
			_ = d.Send(errMsg)
			_ = d.Close()
		}
		return
	}
	// Surface the triggering nick error itself, but only when this
	// disconnect genuinely IS that nick ladder exhausting — registration's
	// own Err text says so (see registration/nick.go's stepNickError,
	// the only producer of this exact wording). A stale hadNickErr from an
	// earlier, successfully-swallowed 433 (ladder moved on, then some
	// unrelated failure happened later) fails this check and is correctly
	// never surfaced — matches internal/uplink's old behavior, where the
	// numeric was relayed synchronously, only on the ladder-exhausted path.
	//
	// The line that produced the failure is published on Driver.Lines()
	// before the PhaseFailed Result, but demux select can still deliver
	// the Result first; if the stash is empty we synthesize from the Err.
	if strings.Contains(reason, "nick error:") {
		line := nickErrLine
		if !hadNickErr {
			line = nickErrorFallback(reason, nick)
		}
		for _, d := range clients {
			_ = d.Send(s.rewriteFor(d, line))
		}
	}
	for _, d := range clients {
		_ = d.Send(s.rewriteFor(d, irc.Message{
			Source:  ServerName,
			Command: "NOTICE",
			Params:  []string{nickOrStar(nick), "Uplink connection failed: " + reason + ". Retrying..."},
		}))
	}
}

// HandleDialFailure is a dial of the uplink that failed before a connection existed (DNS, a
// refused connect, a TLS handshake or certificate failure, a timeout): the keeper reports it
// only as a failed DialResult, never as a NetworkEvent, so without this the session stayed
// "connecting" and no client was told anything while the brain redialed in the background.
// It is a failed connection attempt like any other: HandleDisconnect tells IRC clients
// ("Uplink connection failed: ... Retrying..."), stores the Server buffer's State row with the
// reason and tells the state hook. A failure that arrives once a newer connection has sent a
// line (or registered) is a stale result for an attempt that connection superseded: ignored.
func (s *Session) HandleDialFailure(err error) {
	s.mu.RLock()
	stale := s.registered || s.uplinkLive
	s.mu.RUnlock()
	if stale {
		s.log.Debug("uplink dial failure ignored: a newer connection is up", "err", err)
		return
	}
	s.log.Warn("uplink dial failed", "err", err)
	s.HandleDisconnect(err)
}

func nickOrStar(nick string) string {
	if nick == "" {
		return "*"
	}
	return nick
}

func nickErrorFallback(reason, nick string) irc.Message {
	cmd, text := "433", "Nickname is already in use."
	target := "*"
	if nick == "" {
		nick = "*"
	}
	_, rest, found := strings.Cut(reason, "nick error: ")
	if !found {
		return irc.Message{Command: cmd, Params: []string{target, nick, text}}
	}
	cmdTok, after, hasAfter := strings.Cut(strings.TrimSpace(rest), " ")
	switch cmdTok {
	case "432":
		cmd, text = "432", "Erroneous Nickname"
	case "433":
		cmd, text = "433", "Nickname is already in use."
	case "437":
		cmd, text = "437", "Nick/channel is temporarily unavailable"
	}
	if !hasAfter {
		return irc.Message{Command: cmd, Params: []string{target, nick, text}}
	}
	after = strings.TrimSpace(after)
	if strings.HasPrefix(after, "[") && strings.HasSuffix(after, "]") {
		inner := strings.TrimSuffix(strings.TrimPrefix(after, "["), "]")
		parts := strings.SplitN(inner, " ", 3)
		if len(parts) >= 1 && parts[0] != "" {
			target = parts[0]
		}
		if len(parts) >= 2 && parts[1] != "" {
			nick = parts[1]
		}
		if len(parts) >= 3 && parts[2] != "" {
			text = parts[2]
		}
	}
	return irc.Message{Command: cmd, Params: []string{target, nick, text}}
}

func disconnectReason(err error) string {
	if err == nil {
		return "connection to the server was lost"
	}
	if errors.Is(err, context.Canceled) {
		return "connection to the server was lost"
	}
	msg := strings.TrimSpace(err.Error())
	if msg == "" {
		return "connection to the server was lost"
	}
	// Prefer the human text from "server ERROR: …".
	const prefix = "server ERROR: "
	if strings.HasPrefix(msg, prefix) {
		msg = strings.TrimSpace(msg[len(prefix):])
		if msg != "" {
			return msg
		}
	}
	return msg
}

// HandleMessage replaces OnMessage's body — update state, history, fan-out
// to downlinks, called from HandleLine once the uplink is registered. Also
// now folds in CAP interpretation and SASL-outcome logging, both of which
// internal/uplink.Uplink used to own internally (handleCAP,
// handleSASLOutcome) and hand Session only the already-decided result.
func (s *Session) HandleMessage(msg irc.Message) {
	// Belt-and-suspenders: uplink keepalive must never reach clients.
	// HandleLine already drops PING/PONG before ever calling HandleMessage
	// for traffic arriving the normal way (see its own doc comment), but
	// this method is also called directly by a couple of tests exercising
	// fan-out in isolation — kept here too, matching
	// internal/uplink.Uplink.OnMessage's own redundant guard, which this
	// replaces.
	if msg.Command == "PING" || msg.Command == "PONG" {
		return
	}
	if msg.Command == "CAP" {
		s.handleCAPLine(msg, true)
		return
	}
	if msg.Command == "AUTHENTICATE" ||
		msg.Command == "900" || msg.Command == "901" ||
		msg.Command == "903" || msg.Command == "904" ||
		msg.Command == "905" || msg.Command == "906" || msg.Command == "907" ||
		msg.Command == "908" {
		s.logSASLOutcome(msg)
		s.routeSASLTraffic(msg)
		return
	}
	msg = ensureMessageTime(msg)
	msg = ensureMessageID(msg)
	// busMu from storing through applyState to the module emit, released before the downlink
	// fan-out (see bus.go).
	s.busMu.Lock()
	pending, msg, selfEcho := s.consumeSelfEcho(msg)
	pre := s.routingBefore(msg)
	if selfEcho {
		ids := s.maybeStoreHistory(msg, s.currentLineSeq())
		s.applyState(msg)
		if !strings.EqualFold(msg.Command, "ACK") {
			s.emitUplinkLineLocked(msg, ids, pre, pending.Label)
		}
		s.busMu.Unlock()
		if strings.EqualFold(msg.Command, "ACK") {
			// Labeled ACK only goes to the originating client.
			s.mu.RLock()
			d, have := s.downlinks[pending.Client]
			s.mu.RUnlock()
			if have && ackDeliverable(d, pending.Label) {
				out := s.rewriteFor(d, msg)
				if out.Tags == nil {
					out.Tags = map[string]string{}
				}
				out.Tags["label"] = pending.Label
				_ = d.Send(out)
			}
			return
		}
		s.fanoutSelfEcho(msg, pending)
		return
	}
	if ctcp, ok := s.uplinkCTCPRequest(msg); ok {
		s.applyState(msg)
		if ctcp.mode == CTCPModeRelay {
			s.emitUplinkLineLocked(msg, nil, pre, "")
		}
		s.busMu.Unlock()
		s.actOnUplinkCTCP(msg, ctcp)
		return
	}
	ids := s.maybeStoreHistory(msg, s.currentLineSeq()) // before applyState so QUIT/NICK still see channel membership
	s.renameQueryLocked(msg)                            // after storing: the query's copy needs the old rows to exist
	s.applyState(msg)
	s.emitSilenceLocked() // ahead of the SILENCE line that changed it

	s.mu.RLock()
	cm := s.isupport.CaseMapping
	s.mu.RUnlock()
	dests := s.tracker.RouteAll(msg, cm)
	// A solicited reply goes to its requester only, and an unmatched WHOX/WHO end to nobody:
	// neither is a network event.
	// 354 (WHOX reply) and 315 (RPL_ENDOFWHO) only ever mean something correlated to a
	// client-issued WHO/WHOX; an unmatched one goes to nobody (below) and is no network event.
	unmatchedWho := msg.Command == "354" || msg.Command == "315"
	if len(dests) == 0 && !unmatchedWho {
		s.emitUplinkLineLocked(msg, ids, pre, "")
	}
	s.emitRosterDoneLocked()
	s.emitChannelMetaLocked()
	s.busMu.Unlock()
	s.flushTrackerWrites()
	if len(dests) > 0 {
		// Snapshot each downlink, then release s.mu before rewriteFor:
		// rewriteFor (via clientAccepts/isSelfNick) takes its own RLock,
		// and holding s.mu across that nested call is a real deadlock
		// hazard under concurrent writers (see sync.RWMutex's own docs on
		// recursive RLock) — found live, by hand, via a concurrency stress
		// test; not something this cutover introduced (the old
		// internal/uplink.Handler-driven OnMessage had the identical
		// shape), but worth closing now that it's been isolated.
		legacyHit := false
		for _, dest := range dests {
			s.mu.RLock()
			d, ok := s.downlinks[dest.Client]
			s.mu.RUnlock()
			if !ok {
				continue
			}
			if msg.Command == "ACK" && !ackDeliverable(d, dest.EchoLabel) {
				continue
			}
			out := s.rewriteFor(d, msg)
			if out.Command == "354" && len(out.Params) > 1 {
				// Copy params: coalesced dests share msg's backing array.
				out.Params = append([]string(nil), out.Params...)
				if dest.StripWHOX {
					// Remove injected querytype token (params[1]).
					out.Params = append([]string{out.Params[0]}, out.Params[2:]...)
					out.Raw = ""
				} else if dest.RestoreWHOX != "" {
					out.Params[1] = dest.RestoreWHOX
					out.Raw = ""
				}
			}
			if dest.EchoLabel != "" && d.HasCap("labeled-response") {
				if out.Tags == nil {
					out.Tags = map[string]string{}
				}
				out.Tags["label"] = dest.EchoLabel
			}
			_ = d.Send(out)
			if out.Command != "" && legacyPlaybackCommands(msg) && !hasChathistory(d) {
				legacyHit = true
			}
		}
		s.advanceLegacyPlaybackIfDelivered(msg, legacyHit)
		return
	}
	// Unsolicited RPL_UMODEIS (221): the answer to RefreshSelfUModes, or a
	// server that emits 221 without a client MODE nick query. Connecting
	// clients expect `:own-prefix MODE own-nick +modes` (Attach's burst,
	// the same form a live uplink sends during registration), not the
	// numeric — 221 is a query reply, and most clients ignore it outside
	// of one they issued. A client that itself queried MODE nick is the
	// dests>0 path above and still receives 221.
	if msg.Command == "221" {
		s.broadcastSelfUMode()
		return
	}
	// 354 (WHOX reply) and 315 (RPL_ENDOFWHO) only ever mean something
	// correlated to a client-issued WHO/WHOX; an unmatched one (e.g. the
	// requester disconnected before the reply arrived) is never broadcast.
	if unmatchedWho {
		return
	}
	// An ACK whose label matches no client request (expired, or one GoBNC
	// sent itself) answers nobody's command: never broadcast it.
	if msg.Command == "ACK" {
		return
	}
	s.mu.RLock()
	downlinks := make([]Downlink, 0, len(s.downlinks))
	for _, d := range s.downlinks {
		if !isVirtual(d) { // modules have it as an envelope
			downlinks = append(downlinks, d)
		}
	}
	s.mu.RUnlock()
	legacyHit := false
	for _, d := range downlinks {
		out := s.rewriteFor(d, msg)
		if out.Command == "" {
			continue
		}
		_ = d.Send(out)
		if legacyPlaybackCommands(msg) && !hasChathistory(d) {
			legacyHit = true
		}
	}
	s.advanceLegacyPlaybackIfDelivered(msg, legacyHit)
	s.maybeSendMarkReadOnSelfJOIN(msg)
	s.maybeJoinOnInvite(msg)
}

// emitUplinkLineLocked emits the module envelope for an uplink line. Caller holds busMu.
func (s *Session) emitUplinkLineLocked(msg irc.Message, ids map[string]int64, pre routingState, label string) {
	if !s.hasSinksLocked() {
		return
	}
	s.emitLineLocked(s.envelopeLocked(msg, ids, pre, label))
}

// blobCapsValue JSON-encodes the currently enabled cap set for the "caps"
// blob entry (BlobModeReplace — the resolved set, not the ACK/DEL
// transitions that produced it; see docs/keeper-design.md's CAP section
// for why storing the resolved value rather than the sequence of
// transitions is the deliberate exception to keeping raw wire bytes).
func (s *Session) blobCapsValue() []byte {
	// The uplink's actual enabled set, not caps.Offered (the client-facing
	// offer), which drops every uplink-only cap. Resume is one: encoded as
	// the offer, a brain resumed from this blob had no record of it,
	// judged the next drop not resumable, and sent its clients away.
	s.mu.RLock()
	names := make([]string, 0, len(s.upCaps))
	for name, on := range s.upCaps {
		if on {
			names = append(names, name)
		}
	}
	s.mu.RUnlock()
	sort.Strings(names)
	b, _ := json.Marshal(names) // []string; json.Marshal never errors on one
	return b
}

// logSASLOutcome replaces internal/uplink.Uplink.handleSASLOutcome's
// logging half — ported as observability only. The old version also
// disconnected the uplink outright when SASLRequired was set and a
// post-registration, client-initiated (passthrough) SASL attempt failed;
// Session has no way to ask the shared Driver to hang up over an
// application-level policy failure like that (only QuitNetwork exists, for
// a deliberate bouncer-initiated disconnect), so that enforcement is not
// reproduced here. Narrow gap, flagged rather than silently dropped: it
// only matters for a network with SASLRequired set that also runs
// passthrough (not bouncer-owned) SASL, an unusual combination.
func (s *Session) logSASLOutcome(msg irc.Message) {
	if !s.Registered() {
		return
	}
	switch msg.Command {
	case "900", "903":
		s.log.Info("SASL authentication successful")
	case "901":
		s.log.Info("logged out of services account")
	case "907":
		s.log.Debug("SASL already authenticated")
	case "904", "905", "906", "908":
		s.log.Info("SASL authentication failed", "numeric", msg.Command, "text", msg.Trailing())
	}
}

// maybeJoinOnInvite retries JOIN when we are invited to a channel that is still
// on the auto-join list but we are not currently in (e.g. invite-only failure
// after reconnect). Intentional PART removes the channel from the store, so
// invites after PART do not rejoin.
func (s *Session) maybeJoinOnInvite(msg irc.Message) {
	if msg.Command != "INVITE" {
		return
	}
	line := s.inviteAutoJoinLine(msg)
	if line == "" || s.driver == nil {
		return
	}
	_ = s.WriteMessage(irc.Message{Raw: line})
}

// inviteAutoJoinLine returns a JOIN line when INVITE targets us for a remembered
// but unjoined channel; otherwise "".
func (s *Session) inviteAutoJoinLine(msg irc.Message) string {
	if !s.isSelfNick(msg.Param(0)) {
		return ""
	}
	chName := msg.Param(1)
	if chName == "" || s.store == nil || s.Network.ID == 0 {
		return ""
	}

	s.mu.RLock()
	cm := s.isupport.CaseMapping
	_, joined := s.channels[cm.Canonical(chName)]
	s.mu.RUnlock()
	if joined {
		return ""
	}

	chs, err := s.store.ListChannels(context.Background(), s.Network.ID)
	if err != nil {
		return ""
	}
	for _, ch := range chs {
		if !cm.Equal(ch.Name, chName) {
			continue
		}
		if ch.Key != "" {
			return "JOIN " + ch.Name + " " + ch.Key
		}
		return "JOIN " + ch.Name
	}
	return ""
}

// ensureMessageTime adds @time= when the uplink did not provide server-time.
// Used for live fan-out and for history Raw stored in the DB.
// Keeps Raw so Wire() can reuse the uplink body (colonation, spacing) and only
// replace the tag prefix.
func ensureMessageTime(msg irc.Message) irc.Message {
	if _, ok := msg.Tag("time"); ok {
		return msg
	}
	msg.Tags = msg.CopyTags()
	if msg.Tags == nil {
		msg.Tags = map[string]string{}
	}
	msg.Tags["time"] = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	return msg
}

// ensureMessageID adds @msgid= when the uplink did not supply one.
// IDs are RFC 4122 UUIDs so they stay unique across restarts and never collide
// with typical ircd formats. Spec MAY attach on any event (SHOULD on PRIVMSG/
// NOTICE); we assign on all live traffic so history and clients stay consistent.
// See https://ircv3.net/specs/extensions/message-ids
// Keeps Raw so Wire() preserves the uplink body verbatim.
func ensureMessageID(msg irc.Message) irc.Message {
	if msg.Command == "" {
		return msg
	}
	if _, ok := msg.Tag("msgid"); ok {
		return msg
	}
	msg.Tags = msg.CopyTags()
	if msg.Tags == nil {
		msg.Tags = map[string]string{}
	}
	msg.Tags["msgid"] = uuid.NewString()
	return msg
}

// keeperSeq identifies the keeper line msg came from (0 if it didn't come
// from one at all, e.g. a locally-synthesized self-echo — see
// downstream.go's echoSelfLocally) — see store.Message.KeeperSeq's doc
// comment for why this, not msgid, is what makes a replayed line's
// storage idempotent. It returns the stored id per target, and applies the
// device rule (reopenQueryLocked) for each — so callers hold busMu.
func (s *Session) maybeStoreHistory(msg irc.Message, keeperSeq uint64) map[string]int64 {
	if s.hist == nil {
		return nil
	}
	targets := s.historyTargets(msg)
	if len(targets) == 0 {
		return nil
	}
	ts := time.Now().UTC()
	if t, ok := msg.Tag("time"); ok {
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			ts = parsed
		} else if parsed, err := time.Parse(time.RFC3339, t); err == nil {
			ts = parsed
		}
	}
	msgid, _ := msg.Tag("msgid")
	// Wire keeps the uplink body (from Raw) and applies our tags — verbatim relay.
	raw := msg.Wire()
	text := msg.Trailing()
	ids := make(map[string]int64, len(targets))
	for _, target := range targets {
		id, err := s.hist.Store(context.Background(), history.Record{
			NetworkID: s.Network.ID,
			Target:    target,
			Time:      ts,
			MsgID:     msgid,
			Command:   msg.Command,
			Source:    msg.Source,
			Raw:       raw,
			Text:      text,
			KeeperSeq: keeperSeq,
		})
		if err == nil {
			ids[target] = id
			s.reopenQueryLocked(msg, target, id)
		}
	}
	return ids
}

// historyTargets returns folded channel/query names this line should be stored under.
// Call before applyState so QUIT/NICK still see membership.
func (s *Session) historyTargets(msg irc.Message) []string {
	cm := s.isupport.CaseMapping
	switch msg.Command {
	case "PRIVMSG", "NOTICE", "TAGMSG":
		t := msg.Param(0)
		if t == "" {
			return nil
		}
		if s.inServerBuffer(msg) {
			// The envelope's Server buffer (a server notice to us, a $mask): stored under the
			// server's own name, not under "server", which is a real nick Server's query.
			if target := s.serverTargetOf(msg); target != "" {
				return []string{target}
			}
			return nil
		}
		if ch, ok := s.statusMsgChannel(t); ok {
			// @#chan / +#chan: the channel's line, stored under the channel's key, as the
			// envelope reports it.
			return []string{cm.Canonical(ch)}
		}
		s.mu.RLock()
		chantypes := s.isupport.Raw["CHANTYPES"]
		s.mu.RUnlock()
		if !isChannelName(t) && !isChannelTarget(t, chantypes) && !s.isSelfNick(msg.Nick()) {
			// Inbound private message: addressed to us, so Param(0) is our own nick, not the
			// other party. Key by the sender instead, so replies from a query partner land
			// under the same target as what we sent them (our own line, below, is keyed by
			// Param(0) == the peer). Decided by the source alone, as the envelope does: a line
			// from anyone but us is to us even when Param(0) is not the nick we know as ours
			// (not learned yet after a resume, or still the configured one).
			nick := msg.Nick()
			if nick == "" {
				return nil
			}
			return []string{cm.Canonical(nick)}
		}
		return []string{cm.Canonical(t)}
	case "JOIN":
		t := msg.Param(0)
		if t == "" {
			t = msg.Trailing()
		}
		if t == "" {
			return nil
		}
		return []string{cm.Canonical(t)}
	case "PART", "KICK", "TOPIC":
		t := msg.Param(0)
		if t == "" {
			return nil
		}
		return []string{cm.Canonical(t)}
	case "MODE":
		t := msg.Param(0)
		if t == "" || !isChannelName(t) {
			return nil // ignore user modes
		}
		return []string{cm.Canonical(t)}
	case "ERROR":
		// The uplink's ERROR: a Server-buffer module-only row (Rete A3131), no IRC target.
		return []string{store.ServerRowsTarget}
	case "QUIT", "NICK":
		nick := msg.Nick()
		folded := cm.Canonical(nick)
		var out []string
		s.mu.RLock()
		for key, ch := range s.channels {
			if _, ok := ch.Members[folded]; ok {
				out = append(out, key)
			}
		}
		s.mu.RUnlock()
		// A peer's nick change is also their query's line: stored under the new nick, the name
		// the query has from now on (renameQueryLocked), whether or not they share a channel; and
		// under the old nick too when a device keeps both queries (it held the new nick's). Only
		// with devices (the query rename is theirs); an IRC-only bouncer skips the queries.
		if msg.Command == "NICK" && msg.Param(0) != "" && !s.isSelfNick(nick) && s.hasDevices() && s.queryExists(folded) {
			newKey := cm.Canonical(msg.Param(0))
			out = append(out, newKey)
			if s.queryKeptOld(folded, newKey) {
				out = append(out, folded)
			}
		}
		return out
	default:
		return nil
	}
}

func isChannelName(s string) bool {
	return len(s) > 0 && (s[0] == '#' || s[0] == '&' || s[0] == '+' || s[0] == '!')
}

// ackDeliverable reports whether an uplink ACK may go to d: an ACK only ever
// answers a command the client itself labeled, so d must have negotiated
// labeled-response and its request must have carried a label (clientLabel).
// GoBNC labels uplink requests whenever the uplink has labeled-response, so
// an ACK can come back for a client that did neither.
func ackDeliverable(d Downlink, clientLabel string) bool {
	return clientLabel != "" && d.HasCap("labeled-response")
}

// rewriteFor adjusts an upstream message for a client's negotiated caps.
// Empty Command means the caller should not deliver the message to this client.
//
// Policy: the IRC body (prefix/command/params) is passed through via msg.Raw /
// Wire. Capability handling only replaces the tag prefix, except:
//   - extended-join: strip account/GECOS from JOIN (body edit → replace Raw)
//   - WHOX token fixups in HandleMessage (body edit → clear Raw)
func (s *Session) rewriteFor(d Downlink, msg irc.Message) irc.Message {
	out := msg
	out.Tags = msg.CopyTags()
	// A label on an uplink line is GoBNC's own (see toUplink): never a
	// client's. Callers that owe a client its label set it afterwards.
	delete(out.Tags, "label")
	if !s.clientAccepts(d, out) {
		out.Command = ""
		return out
	}
	// userhost-in-names: clients without the cap get the plain nick list.
	if out.Command == "353" && !d.HasCap("userhost-in-names") {
		out = stripNamesUserhost(out)
	}
	// extended-join: clients without the cap must not see account/GECOS params.
	if out.Command == "JOIN" && !d.HasCap("extended-join") && len(out.Params) > 1 {
		ch := out.Params[0]
		out.Params = []string{ch}
		// Body edit: set an explicit JOIN wire form (do not re-Encode the uplink line).
		if out.Source != "" {
			out.Raw = ":" + out.Source + " JOIN " + ch
		} else {
			out.Raw = "JOIN " + ch
		}
	}
	wantTime := d.HasCap("server-time")
	wantTags := d.HasCap("message-tags")
	if !d.HasCap("batch") && out.Tags != nil {
		delete(out.Tags, "batch")
	}
	if !wantTags && !wantTime {
		out.Tags = nil
		return out
	}
	if !wantTags {
		// server-time alone: only the time tag
		t, ok := out.Tag("time")
		if !ok {
			t = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
		}
		out.Tags = map[string]string{"time": t}
		return out
	}
	if wantTime {
		if _, ok := out.Tag("time"); !ok {
			if out.Tags == nil {
				out.Tags = map[string]string{}
			}
			out.Tags["time"] = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
		}
	} else if out.Tags != nil {
		delete(out.Tags, "time")
	}
	if out.Tags != nil && len(out.Tags) == 0 {
		out.Tags = nil
	}
	return out
}

// clientAccepts reports whether this downlink should receive msg given its caps.
func (s *Session) clientAccepts(d Downlink, msg irc.Message) bool {
	switch msg.Command {
	case "TAGMSG":
		if !d.HasCap("message-tags") {
			return false
		}
		if s.isSelfNick(msg.Nick()) {
			return d.HasCap("echo-message")
		}
		return true
	case "PRIVMSG", "NOTICE":
		if s.isSelfNick(msg.Nick()) {
			return d.HasCap("echo-message")
		}
		return true
	case "BATCH":
		return d.HasCap("batch")
	case "AWAY":
		// away-notify; never echo our own AWAY (use 305/306 instead).
		if !d.HasCap("away-notify") {
			return false
		}
		return !s.isSelfNick(msg.Nick())
	case "CHGHOST":
		return d.HasCap("chghost")
	case "ACCOUNT":
		return d.HasCap("account-notify")
	case "RESUME", "BRB":
		// The uplink session's resume protocol (RESUME TOKEN carries the
		// credential that takes over the whole session): the bouncer's,
		// never a client's to see.
		return false
	case "FAIL":
		if strings.EqualFold(msg.Param(0), "RESUME") || strings.EqualFold(msg.Param(0), "BRB") {
			return false
		}
		return true
	case "INVITE":
		// Traditional INVITE targets us; invite-notify also sends INVITEs for others.
		if s.isSelfNick(msg.Param(0)) {
			return true
		}
		return d.HasCap("invite-notify")
	default:
		return true
	}
}

func (s *Session) isSelfNick(nick string) bool {
	if nick == "" {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.self == nil {
		return false
	}
	return s.isupport.CaseMapping.Equal(nick, s.self.Nick)
}
