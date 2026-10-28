package session

import (
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/caps"
	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/registration"
)

// Uplink resume, client-facing half (the protocol is
// internal/registration/resume.go, the token internal/brain/resume.go).
//
// When a registered uplink that can be resumed drops, attached clients are
// held instead of being sent ERROR: for them the session goes on. The
// redial resumes it, and the server replays the session — the welcome
// burst, own user modes, and per channel the own JOIN, topic and NAMES —
// in a draft/resume-0.6 batch. That replay rebuilds Session's state but is
// not relayed to held clients, which have it all already; once it ends
// they are sent only what changed during the gap (nick, user modes,
// channels joined or left, members, their prefixes, topics), the way
// ResyncChannels does after a hydra takeover. Messages sent during the gap
// are not part of the replay (the spec leaves them to chathistory).
//
// If the redial registers afresh instead (the server no longer held the
// session), the held clients' view is stale: they get ERROR and reattach
// to the new session, as after any other lost connection.

// resumeReplayTimeout bounds how long a resumed registration's replay may
// take before what has arrived is settled anyway (a batch whose end was
// lost, or no batch at all: see absorbResumeReplay).
var resumeReplayTimeout = 10 * time.Second

// resumeUnbatchedQuiet settles a replay sent without batch framing once no
// replay-shaped line has arrived for this long.
var resumeUnbatchedQuiet = 2 * time.Second

// errResumeFailed is what clients held across a resume that did not happen
// are told.
var errResumeFailed = errors.New("the uplink session could not be resumed; please reconnect")

type memberSnap struct {
	nick  string
	modes string // prefix mode chars, sorted
}

type chanSnap struct {
	name    string
	topic   string
	members map[string]memberSnap // folded nick
}

// resumeSnapshot is what held clients were last shown.
type resumeSnapshot struct {
	nick     string
	prefix   string
	umodes   string
	offer    []string
	channels map[string]*chanSnap // canonical name
}

// uplinkResumable reports whether the uplink session can be resumed after a
// drop: the network negotiated resume and the driver holds a token for it.
func (s *Session) uplinkResumable() bool {
	if s.resumableHook != nil {
		return s.resumableHook()
	}
	return s.driver != nil && s.driver.ResumeToken(s.netID) != ""
}

func hasResumeCap(up map[string]bool) bool {
	for name, on := range up {
		if on && registration.IsResumeCap(name) {
			return true
		}
	}
	return false
}

func modeString(m map[byte]bool) string {
	b := make([]byte, 0, len(m))
	for c, on := range m {
		if on {
			b = append(b, c)
		}
	}
	sort.Slice(b, func(i, j int) bool { return b[i] < b[j] })
	return string(b)
}

// resumeSnapshotLocked captures what clients currently see, to diff the replay
// against. Caller holds s.mu.
func (s *Session) resumeSnapshotLocked() *resumeSnapshot {
	snap := &resumeSnapshot{channels: make(map[string]*chanSnap, len(s.channels))}
	if s.self != nil {
		snap.nick = s.self.Nick
		snap.prefix = s.self.Prefix()
		snap.umodes = modeString(s.self.UModes)
	}
	snap.offer = caps.Offered(s.upCaps)
	if s.saslOffer != "" {
		snap.offer = append(snap.offer, "sasl")
	}
	for key, ch := range s.channels {
		cs := &chanSnap{name: ch.Name, topic: ch.Topic, members: make(map[string]memberSnap, len(ch.Members))}
		for folded := range ch.Members {
			nick := folded
			if u := s.users[folded]; u != nil {
				nick = u.Nick
			}
			var modes string
			if ch.Modes != nil {
				modes = modeString(ch.Modes.Nicks[folded])
			}
			cs.members[folded] = memberSnap{nick: nick, modes: modes}
		}
		snap.channels[key] = cs
	}
	return snap
}

// holdForResumeLocked decides, on an uplink drop, whether attached clients
// are held for a resume, and if so records what they have seen. Caller
// holds s.mu; resumable is uplinkResumable(), read before taking it.
func (s *Session) holdForResumeLocked(resumable bool) bool {
	if !resumable || len(s.downlinks) == 0 {
		s.clearResumeLocked()
		return false
	}
	if s.resuming {
		// Lost again before the replay settled: the held clients still
		// have the view of the first snapshot; keep it, and add any
		// client that attached meanwhile only if it was shown a burst.
		for id := range s.downlinks {
			if !s.awaitingUplink[id] {
				s.heldResume[id] = true
			}
		}
		s.replaying = false
		s.resumedThisReg = false
		s.resumeBatch = ""
		s.stopReplayTimerLocked()
		return true
	}
	if !s.registered || !hasResumeCap(s.upCaps) {
		return false
	}
	s.resuming = true
	s.resumedThisReg = false
	s.resumeBatch = ""
	s.heldResume = make(map[ClientID]bool, len(s.downlinks))
	for id := range s.downlinks {
		s.heldResume[id] = true
	}
	s.resumeSnap = s.resumeSnapshotLocked()
	return true
}

func (s *Session) clearResumeLocked() {
	s.resuming = false
	s.heldResume = nil
	s.resumeSnap = nil
	s.resumedThisReg = false
	s.replaying = false
	s.resumeBatch = ""
	s.stopReplayTimerLocked()
}

func (s *Session) stopReplayTimerLocked() {
	if s.replayTimer != nil {
		s.replayTimer.Stop()
		s.replayTimer = nil
	}
}

func isResumeBatchType(t string) bool {
	return strings.EqualFold(t, "draft/resume-0.6") || registration.IsResumeCap(t)
}

// noteResumeRegistrationLine watches a registering uplink for RESUME
// SUCCESS and the opening of the resume batch.
// noteResumeRegistrationLine records, while clients are held, that the
// registration under way resumed and its replay batch. Outside a hold it
// records nothing: a resume nobody was held for (no client attached, or
// right after a brain restart) must not count for the next hold.
func (s *Session) noteResumeRegistrationLine(msg irc.Message) {
	switch strings.ToUpper(msg.Command) {
	case "RESUME":
		if strings.EqualFold(msg.Param(0), "SUCCESS") {
			s.mu.Lock()
			if s.resuming {
				s.resumedThisReg = true
			}
			s.mu.Unlock()
		}
	case "BATCH":
		ref := msg.Param(0)
		if strings.HasPrefix(ref, "+") && isResumeBatchType(msg.Param(1)) {
			s.mu.Lock()
			if s.resuming {
				s.resumeBatch = ref[1:]
			}
			s.mu.Unlock()
		}
	}
}

// startResumeReplayLocked is completeRegistration's half for a held
// resume. It returns the clients to send ERROR to when the registration
// did not resume the session. Caller holds s.mu.
func (s *Session) startResumeReplayLocked() (kick []Downlink) {
	if !s.resuming {
		return nil
	}
	if !s.resumedThisReg {
		for id := range s.heldResume {
			if d, ok := s.downlinks[id]; ok {
				kick = append(kick, d)
			}
		}
		s.clearResumeLocked()
		return kick
	}
	s.replaying = true
	wait := resumeReplayTimeout
	if s.resumeBatch == "" {
		wait = resumeUnbatchedQuiet
	}
	s.stopReplayTimerLocked()
	s.replayTimer = time.AfterFunc(wait, s.finishResumeReplay)
	return nil
}

// isReplayShaped reports whether msg is something a resume replay sent
// without batch framing consists of.
func (s *Session) isReplayShapedLocked(msg irc.Message) bool {
	switch msg.Command {
	case "332", "333", "353", "366", "221", "324", "329":
		return true
	case "JOIN", "MODE":
		return s.self != nil && s.isupport.CaseMapping.Equal(msg.Nick(), s.self.Nick)
	}
	return false
}

// absorbResumeReplay handles a registered line while a resumed
// registration's replay is under way: replay lines update state without
// reaching held clients, and the end of the replay settles it. Reports
// whether msg was consumed.
func (s *Session) absorbResumeReplay(msg irc.Message) bool {
	s.mu.Lock()
	if !s.replaying {
		s.mu.Unlock()
		return false
	}
	ref := s.resumeBatch
	if msg.Command == "BATCH" {
		p := msg.Param(0)
		if strings.HasPrefix(p, "+") && isResumeBatchType(msg.Param(1)) {
			s.resumeBatch = p[1:]
			s.mu.Unlock()
			return true
		}
		if ref != "" && p == "-"+ref {
			s.mu.Unlock()
			s.finishResumeReplay()
			return true
		}
		s.mu.Unlock()
		return false
	}
	if ref != "" {
		if msg.Tags["batch"] != ref {
			// Live traffic between replay lines (servers may pause the
			// batch): handled as usual.
			s.mu.Unlock()
			return false
		}
	} else if !s.isReplayShapedLocked(msg) {
		s.mu.Unlock()
		s.finishResumeReplay()
		return false
	} else {
		s.stopReplayTimerLocked()
		s.replayTimer = time.AfterFunc(resumeUnbatchedQuiet, s.finishResumeReplay)
	}
	var others []Downlink
	for id, d := range s.downlinks {
		if !s.heldResume[id] {
			others = append(others, d)
		}
	}
	s.mu.Unlock()
	s.applyState(msg)
	// A client that attached during the gap was not held: it gets the
	// replay as the server sent it, without the batch it never saw open.
	if len(others) > 0 {
		out := msg
		if out.Tags != nil {
			tags := make(map[string]string, len(out.Tags))
			for k, v := range out.Tags {
				if k != "batch" {
					tags[k] = v
				}
			}
			out.Tags = tags
			out.Raw = ""
		}
		for _, d := range others {
			if o := s.rewriteFor(d, out); o.Command != "" {
				_ = d.Send(o)
			}
		}
	}
	return true
}

// finishResumeReplay settles a resumed registration's replay: held clients
// are sent what changed and released.
func (s *Session) finishResumeReplay() {
	s.mu.Lock()
	if !s.replaying {
		s.mu.Unlock()
		return
	}
	snap := s.resumeSnap
	var held []Downlink
	for id := range s.heldResume {
		if d, ok := s.downlinks[id]; ok {
			held = append(held, d)
		}
	}
	var out []irc.Message
	if snap != nil {
		out = s.resumeDiffLocked(snap)
	}
	nick := ""
	if s.self != nil {
		nick = s.self.Nick
	}
	s.clearResumeLocked()
	s.mu.Unlock()

	s.log.Info("uplink session resumed", "held_clients", len(held), "changes", len(out))
	for _, d := range held {
		for _, m := range out {
			if o := s.rewriteFor(d, m); o.Command != "" {
				_ = d.Send(o)
			}
		}
		_ = d.Send(s.rewriteFor(d, irc.Message{
			Source: ServerName, Command: "NOTICE",
			Params: []string{nickOrStar(nick), "Uplink session resumed."},
		}))
	}
}

// resumeDiffLocked returns the messages that bring a client that saw snap
// to the current state. Caller holds s.mu.
func (s *Session) resumeDiffLocked(snap *resumeSnapshot) []irc.Message {
	var out []irc.Message
	cm := s.isupport.CaseMapping
	src := s.uplinkServer
	if src == "" {
		src = ServerName
	}
	self := s.self
	if self == nil {
		return nil
	}
	selfFolded := cm.Canonical(self.Nick)
	if snap.nick != "" && !cm.Equal(snap.nick, self.Nick) {
		out = append(out, irc.Message{Source: snap.prefix, Command: "NICK", Params: []string{self.Nick}})
	}
	prefix := self.Prefix()
	if now := modeString(self.UModes); now != snap.umodes {
		if ch := modeChange(snap.umodes, now); ch != "" {
			out = append(out, irc.Message{Source: prefix, Command: "MODE", Params: []string{self.Nick, ch}})
		}
	}

	// Channels left during the gap.
	var gone []string
	for key := range snap.channels {
		if _, ok := s.channels[key]; !ok {
			gone = append(gone, key)
		}
	}
	sort.Strings(gone)
	for _, key := range gone {
		out = append(out, irc.Message{Source: prefix, Command: "PART", Params: []string{snap.channels[key].name, "Not in the channel after the uplink resumed"}})
	}

	var keys []string
	for key := range s.channels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		ch := s.channels[key]
		old := snap.channels[key]
		if old == nil {
			// Joined during the gap: the client needs the whole channel.
			out = append(out, irc.Message{Source: prefix, Command: "JOIN", Params: []string{ch.Name}})
			if ch.Topic != "" {
				out = append(out, irc.Message{Source: src, Command: "332", Params: []string{self.Nick, ch.Name, ch.Topic}})
			}
			if names := s.namesListLocked(ch); len(names) > 0 {
				out = append(out, irc.Message{Source: src, Command: "353", Params: []string{self.Nick, "=", ch.Name, strings.Join(names, " ")}})
			}
			out = append(out, irc.Message{Source: src, Command: "366", Params: []string{self.Nick, ch.Name, "End of /NAMES list."}})
			continue
		}
		if ch.Topic != old.topic {
			out = append(out, irc.Message{Source: src, Command: "TOPIC", Params: []string{ch.Name, ch.Topic}})
		}
		if !ch.RosterKnown {
			continue
		}
		var joined, left []string
		for folded := range ch.Members {
			if _, had := old.members[folded]; !had && folded != selfFolded {
				joined = append(joined, folded)
			}
		}
		for folded := range old.members {
			if _, still := ch.Members[folded]; !still && folded != selfFolded && !cm.Equal(folded, snap.nick) {
				left = append(left, folded)
			}
		}
		sort.Strings(joined)
		sort.Strings(left)
		for _, folded := range left {
			out = append(out, irc.Message{Source: old.members[folded].nick, Command: "PART", Params: []string{ch.Name, "Left while the uplink was resuming"}})
		}
		for _, folded := range joined {
			src := folded
			if u := s.users[folded]; u != nil {
				src = u.Prefix()
			}
			out = append(out, irc.Message{Source: src, Command: "JOIN", Params: []string{ch.Name}})
		}
		// Prefix modes (op, voice, …), for everyone the client now has.
		var members []string
		for folded := range ch.Members {
			members = append(members, folded)
		}
		sort.Strings(members)
		for _, folded := range members {
			now := ""
			if ch.Modes != nil {
				now = modeString(ch.Modes.Nicks[folded])
			}
			was := ""
			if m, had := old.members[folded]; had {
				was = m.modes
			} else if folded == selfFolded {
				if m, had := old.members[cm.Canonical(snap.nick)]; had {
					was = m.modes
				}
			}
			if now == was {
				continue
			}
			nick := folded
			if u := s.users[folded]; u != nil {
				nick = u.Nick
			}
			out = append(out, prefixModeChanges(src, ch.Name, nick, was, now)...)
		}
	}
	return out
}

// modeChange renders the change from mode set was to now ("iw" → "ix")
// as "+x-w"; "" when equal.
func modeChange(was, now string) string {
	var plus, minus []byte
	for i := 0; i < len(now); i++ {
		if !strings.ContainsRune(was, rune(now[i])) {
			plus = append(plus, now[i])
		}
	}
	for i := 0; i < len(was); i++ {
		if !strings.ContainsRune(now, rune(was[i])) {
			minus = append(minus, was[i])
		}
	}
	out := ""
	if len(plus) > 0 {
		out += "+" + string(plus)
	}
	if len(minus) > 0 {
		out += "-" + string(minus)
	}
	return out
}

// prefixModeChanges is one MODE line per prefix mode of nick on channel
// that differs between was and now.
func prefixModeChanges(src, channel, nick, was, now string) []irc.Message {
	var out []irc.Message
	for i := 0; i < len(now); i++ {
		if !strings.ContainsRune(was, rune(now[i])) {
			out = append(out, irc.Message{Source: src, Command: "MODE", Params: []string{channel, "+" + string(now[i]), nick}})
		}
	}
	for i := 0; i < len(was); i++ {
		if !strings.ContainsRune(now, rune(was[i])) {
			out = append(out, irc.Message{Source: src, Command: "MODE", Params: []string{channel, "-" + string(was[i]), nick}})
		}
	}
	return out
}

// resumeCapDelsLocked returns the caps held clients were offered before
// the drop that the resumed connection no longer provides. Caller holds
// s.mu.
func (s *Session) resumeCapDelsLocked(nowOffer []string) []string {
	if !s.resuming || !s.resumedThisReg || s.resumeSnap == nil {
		return nil
	}
	return caps.Diff(nowOffer, s.resumeSnap.offer)
}

func (s *Session) isHeldForResume(id ClientID) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.heldResume[id]
}
