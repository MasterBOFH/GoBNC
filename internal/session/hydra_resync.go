package session

import (
	"strings"

	"github.com/MasterBOFH/GoBNC/internal/irc"
)

// namesResync is one channel's roster check after a hydra takeover: the
// members Session believed in when it started, and those the new primary
// reports.
type namesResync struct {
	old map[string]string // folded nick -> nick, as Session had it
	got map[string]string
}

// ResyncChannels re-reads every channel's roster through the uplink after
// a hydra takeover (internal/brain/hydra.go) and tells attached clients
// what changed.
//
// Two things can leave the roster wrong across a takeover. A primary cut
// off from the mesh reports everyone on the far side as split away
// (QUIT *.net *.split) before the server isolates it — seen against
// ircu3 — while on the side that promotes the standby they never left,
// so no JOIN ever brings them back. And state changes (JOIN, PART, QUIT,
// MODE) carry no msgid, so those that only a standby saw during the
// takeover window are not delivered (the spec's "apply such lines from
// the primary only").
//
// The NAMES replies are consumed here, not relayed: clients get only the
// difference, as JOIN for members that reappeared and PART for those that
// are gone.
func (s *Session) ResyncChannels() {
	s.mu.Lock()
	var names []string
	if s.namesResync == nil {
		s.namesResync = make(map[string]*namesResync)
	}
	for key, ch := range s.channels {
		r := &namesResync{old: make(map[string]string, len(ch.Members)), got: make(map[string]string)}
		for folded := range ch.Members {
			nick := folded
			if u := s.users[folded]; u != nil {
				nick = u.Nick
			}
			r.old[folded] = nick
		}
		s.namesResync[key] = r
		names = append(names, ch.Name)
	}
	s.mu.Unlock()
	for _, name := range names {
		_ = s.WriteMessage(irc.Message{Command: "NAMES", Params: []string{name}})
	}
}

// consumeResyncNames handles a NAMES reply that answers ResyncChannels,
// reporting whether it did (the caller then neither applies nor relays
// it again).
func (s *Session) consumeResyncNames(msg irc.Message) bool {
	var chName string
	switch msg.Command {
	case "353":
		chName = msg.Param(2)
	case "366", "403":
		chName = msg.Param(1)
	default:
		return false
	}
	s.mu.Lock()
	if len(s.namesResync) == 0 {
		s.mu.Unlock()
		return false
	}
	cm := s.isupport.CaseMapping
	key := cm.Canonical(chName)
	r := s.namesResync[key]
	if r == nil {
		s.mu.Unlock()
		return false
	}
	ms := s.isupport.Modes
	switch msg.Command {
	case "353":
		for _, ent := range strings.Fields(msg.Trailing()) {
			nick := ent
			for len(nick) > 0 && ms != nil && ms.PrefixBySymbol[nick[0]] != 0 {
				nick = nick[1:]
			}
			if nick != "" {
				r.got[cm.Canonical(nick)] = nick
			}
		}
		s.state353Locked(msg)
		s.mu.Unlock()
		return true
	case "403":
		delete(s.namesResync, key)
		s.mu.Unlock()
		return true
	}
	// 366: the roster is complete; apply removals and report both ways.
	delete(s.namesResync, key)
	ch := s.channels[key]
	if ch == nil {
		s.mu.Unlock()
		return true
	}
	selfFolded := ""
	if s.self != nil {
		selfFolded = cm.Canonical(s.self.Nick)
	}
	var out []irc.Message
	for folded, nick := range r.got {
		if _, had := r.old[folded]; had || folded == selfFolded {
			continue
		}
		src := nick
		if u := s.users[folded]; u != nil {
			src = u.Prefix()
		}
		out = append(out, irc.Message{Source: src, Command: "JOIN", Params: []string{ch.Name}})
	}
	for folded, nick := range r.old {
		if _, still := r.got[folded]; still || folded == selfFolded {
			continue
		}
		src := nick
		if u := s.users[folded]; u != nil {
			src = u.Prefix()
		}
		delete(ch.Members, folded)
		if ch.Modes != nil && ch.Modes.Nicks != nil {
			delete(ch.Modes.Nicks, folded)
		}
		out = append(out, irc.Message{Source: src, Command: "PART", Params: []string{ch.Name, "Hydra takeover resync"}})
	}
	s.state366Locked(msg)
	s.mu.Unlock()
	for _, m := range out {
		s.broadcastToDownlinks(m)
	}
	return true
}
