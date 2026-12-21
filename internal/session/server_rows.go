package session

import (
	"context"
	"encoding/json"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// The Server buffer's module-only rows (Rete A3131). A lite client that was away while the
// uplink dropped and came back resyncs the Server buffer from history, and found nothing there:
// the registration burst is consumed by registration, and a drop or a reconnect left no line.
// So every line before registration completes that the Server buffer shows (the server's
// notices, the burst's numerics, nick errors the nick ladder answered, the uplink's ERROR) and a
// State row for each drop, failed attempt, connect and registration are stored under
// store.ServerRowsTarget ("*"): module pages of the Server buffer serve them, modules get the
// lines live as lines of the Server buffer (keepServerRow), IRC clients never see the rows (they
// get the registration lines live, and their own ERROR), and none of them is unread (the unread
// scan counts PRIVMSG and NOTICE only, and history.activity no server-sourced notice in Server).

// keepServerRow stores msg, a line the uplink sent before registration completed (a server
// notice, a burst numeric, a nick error, its ERROR), in the Server buffer's module-only rows and
// emits it to modules as a line of the Server buffer, carrying the row's id: a client following
// the network sees the connection come up line by line, in the uplink's order and with each
// line's own time, and a page of the Server buffer serves the same rows later. Before
// registration nothing else emits a line (HandleRegistrationLine relays to IRC clients only).
func (s *Session) keepServerRow(msg irc.Message) {
	msg = ensureMessageID(ensureMessageTime(msg))
	s.mu.RLock()
	seq := s.lineSeq
	s.mu.RUnlock()
	id := s.storeServerRow(msg, seq)
	s.busMu.Lock()
	defer s.busMu.Unlock()
	if !s.hasSinksLocked() {
		return
	}
	ev := wire.LineEvent{
		Network: s.Network.ID,
		Kind:    lineKind(msg),
		Raw:     msg.Wire(),
		Source:  msg.Source,
		Nick:    msg.Nick(),
		Buffers: []wire.LineBuffer{{Name: wire.ServerBuffer, Key: wire.ServerBufferKey, ID: id}},
	}
	ev.MsgID, _ = msg.Tag("msgid")
	ev.Time, _ = msg.Tag("time")
	s.emitLineLocked(ev)
}

// stateRow is a stored State row's Text: the base protocol's State payload.
type stateRow struct {
	Connected  bool   `json:"connected"`
	Registered bool   `json:"registered"`
	Message    string `json:"message,omitempty"`
	Timestamp  string `json:"timestamp"`
}

// storeServerRow stores msg (a burst numeric or the uplink's ERROR) in the Server buffer's
// module-only rows and returns its id (0 when not stored). seq is its keeper line, so a resumed
// brain's replay stores it once.
func (s *Session) storeServerRow(msg irc.Message, seq uint64) int64 {
	if s.hist == nil || s.Network.ID == 0 {
		return 0
	}
	msg = ensureMessageTime(msg)
	msg = ensureMessageID(msg)
	ts := time.Now().UTC()
	if t, ok := msg.Tag("time"); ok {
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			ts = parsed
		}
	}
	msgid, _ := msg.Tag("msgid")
	id, err := s.hist.Store(context.Background(), history.Record{
		NetworkID: s.Network.ID,
		Target:    store.ServerRowsTarget,
		Time:      ts,
		MsgID:     msgid,
		Command:   msg.Command,
		Source:    msg.Source,
		Raw:       msg.Wire(),
		Text:      msg.Trailing(),
		KeeperSeq: seq,
	})
	if err != nil {
		s.log.Warn("store server row", "command", msg.Command, "err", err)
		return 0
	}
	return id
}

// recordState stores the Server buffer's State row for a change to state (with message, the
// reason, for a drop or a failed attempt) and then tells the state hook. A drop is stored once
// per outage: after a connect or registration row, or when this brain has stored no State row
// for the network yet (a network that has never connected, its first dial failing: without that
// row the Server buffer said nothing at all). Further failed attempts of the same outage store
// nothing, so a server that stays unreachable does not fill the history with one row a retry.
func (s *Session) recordState(state, message string) {
	connected := state == wire.NetConnecting || state == wire.NetRegistered
	registered := state == wire.NetRegistered
	s.mu.Lock()
	keep := s.hist != nil && s.Network.ID != 0 && (connected || s.stateRowUp || s.stateRowState == "")
	if keep {
		s.stateRowUp = connected
	}
	s.stateMsgState, s.stateMsg = state, message
	s.mu.Unlock()
	if keep {
		at := time.Now().UTC()
		row := stateRow{Connected: connected, Registered: registered, Message: message,
			Timestamp: at.Format(time.RFC3339Nano)}
		text, _ := json.Marshal(row)
		if _, err := s.hist.Store(context.Background(), history.Record{
			NetworkID: s.Network.ID,
			Target:    store.ServerRowsTarget,
			Time:      at,
			Command:   wire.HistoryStateCommand,
			Text:      string(text),
		}); err != nil {
			s.log.Warn("store state row", "state", state, "err", err)
		} else {
			s.mu.Lock()
			s.stateRowState, s.stateRowTime = state, row.Timestamp
			s.mu.Unlock()
		}
	}
	s.notifyState(state)
}

// StateRowTime is the time of the State row stored for the network's latest change to state,
// or "" when that change stored none: the live state frame names the row's instant.
func (s *Session) StateRowTime(state string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stateRowState != state {
		return ""
	}
	return s.stateRowTime
}

// StateMessage is the reason given with the network's latest change to state (why the uplink
// went down or an attempt failed), or "" when there was none or the latest change was to
// another state: the live state frame carries the same reason as the State row.
func (s *Session) StateMessage(state string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.stateMsgState != state {
		return ""
	}
	return s.stateMsg
}
