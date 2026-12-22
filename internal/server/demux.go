package server

import (
	"context"
	"fmt"

	"github.com/MasterBOFH/GoBNC/internal/brain"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/registration"
	"github.com/MasterBOFH/GoBNC/internal/session"
)

// runDemux is the one goroutine that reads the shared *brain.Driver's
// event stream and routes each event to the right *session.Session by the
// keeper.NetworkID every event carries — see docs/keeper-design.md's
// "one Driver per process, not one per network" note. Driver has no
// fan-out of its own (only one goroutine may read it, matching
// AttachClient's own single-reader contract) — this is that one goroutine
// for the whole server.
//
// Exits when ctx is done or Driver's channels close (Driver.Run returned,
// which closes every channel together — see Driver.Run's own defers), and
// treats the first closed channel it observes as authoritative rather than
// busy-looping on the others (a closed channel is always select-ready).
//
// Lines are preferred over Results/NetworkEvents when more than one is
// ready. Driver publishes each line before the PhaseFailed Result it may
// produce (see brain.Driver.handleLine); a fair select can still deliver
// the Result first, and Session.HandleDisconnect would then miss the
// stashed 433. Draining Lines first shrinks that window; HandleDisconnect
// still synthesizes from the Err if the stash is empty.
func (s *Server) runDemux(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case line, ok := <-s.driver.Lines():
			if !ok {
				return
			}
			s.dispatchLine(line)
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return
		case line, ok := <-s.driver.Lines():
			if !ok {
				return
			}
			s.dispatchLine(line)
		case res, ok := <-s.driver.Results():
			if !ok {
				return
			}
			// Registration *success* is detected by Session itself,
			// directly from the raw line stream (see
			// session.Session.HandleLine's doc comment for why: it avoids
			// a real cross-channel ordering race this demux would
			// otherwise have to solve). Only the failure case — deadline
			// exceeded, nick ladder exhausted, SASL required but failed —
			// has no other observable signal, since Driver.failRegistration
			// closes the connection deliberately (no NetworkEvent follows).
			if res.State.Phase == registration.PhaseFailed {
				if sess := s.sessionByNetwork(res.Network); sess != nil {
					sess.HandleDisconnect(res.State.Err)
				}
			}
		case ev, ok := <-s.driver.NetworkEvents():
			if !ok {
				return
			}
			if ev.Kind == keeper.EventDisconnected {
				if sess := s.sessionByNetwork(ev.Network); sess != nil {
					sess.HandleDisconnect(networkEventErr(ev))
				}
			}
		case ev, ok := <-s.driver.HydraEvents():
			if !ok {
				return
			}
			s.handleHydraEvent(ev)
		case dr, ok := <-s.driver.DialResults():
			if !ok {
				return
			}
			if dr.OK {
				if err := s.driver.StartRegistration(dr.Network); err != nil {
					s.log.Warn("StartRegistration", "network", dr.Network, "err", err)
				}
			} else if err := brain.DialFailure(dr); err != nil {
				// The Driver has armed the redial; tell the session's clients why this
				// attempt failed (it has no NetworkEvent of its own).
				if sess := s.sessionByNetwork(dr.Network); sess != nil {
					sess.HandleDialFailure(err)
				}
			}
		}
	}
}

func (s *Server) dispatchLine(line keeper.LineMsg) {
	if sess := s.sessionByNetwork(line.Network); sess != nil {
		// A standby's HYDRA PRIMARY that promoted it: put the session's
		// state on the new primary connection, and only then acknowledge
		// the line — a brain that dies first gets it again from the keeper
		// and the resumed brain completes the takeover (brain.RestoreHydra).
		if brain.IsHydraPromotion(line.Raw) {
			s.completeHydraPromotion(line.Network, sess)
			if err := s.driver.AckSeq(line.Network, line.Seq); err != nil {
				s.log.Warn("AckSeq", "network", line.Network, "seq", line.Seq, "err", err)
			}
			return
		}
		// A line without content is one Driver only needs acknowledged:
		// hydra standby traffic, or a duplicate of a message already
		// delivered from another connection (see internal/brain/hydra.go).
		if len(line.Raw) > 0 {
			sess.HandleLine(line.Raw, line.Seq)
		}
		// Ack only after HandleLine has fully returned — including
		// any blob push its processing triggered, since
		// Driver.PushBlob blocks for its own confirmation before
		// returning to whatever Session code called it. This one
		// goroutine, this ordering, is what satisfies
		// docs/keeper-design.md's blob-store ordering requirement
		// without any locking between the two: a brain crash
		// between HandleLine returning and this line running never
		// happens (same goroutine, back-to-back), and a crash
		// before HandleLine returns means this line's ack is never
		// sent, so the next attach receives it again.
		if err := s.driver.AckSeq(line.Network, line.Seq); err != nil {
			s.log.Warn("AckSeq", "network", line.Network, "seq", line.Seq, "err", err)
		}
	}
}

// handleHydraEvent persists hydra state to the keeper and tells the
// network's clients about takeovers. Runs on the demux goroutine, like
// every other blob push that follows from uplink traffic.
func (s *Server) handleHydraEvent(ev brain.HydraEvent) {
	switch ev.Kind {
	case brain.HydraStateChanged:
		// A standby attached (its blob starts empty) or the roster or token
		// changed: every live connection carries the session's state, so a
		// brain resumed after the primary was lost can resume from a standby.
		if err := s.driver.RepublishBlob(ev.Network); err != nil {
			s.log.Warn("hydra: republish blob", "network", ev.Network, "err", err)
		}
		if err := s.driver.PersistHydra(ev.Network); err != nil {
			s.log.Warn("hydra: persist", "network", ev.Network, "err", err)
		}
		return
	}
	if ev.Text != "" {
		if sess := s.sessionByNetwork(ev.Network); sess != nil {
			sess.Broadcast("hydra: " + ev.Text)
		}
	}
}

// completeHydraPromotion runs on the demux goroutine, in line order, for
// the HYDRA PRIMARY that promoted a standby (see dispatchLine).
func (s *Server) completeHydraPromotion(id keeper.NetworkID, sess *session.Session) {
	if err := s.driver.RepublishBlob(id); err != nil {
		s.log.Warn("hydra: republish blob", "network", id, "err", err)
	}
	if err := s.driver.PersistHydra(id); err != nil {
		s.log.Warn("hydra: persist", "network", id, "err", err)
	}
	// The roster may be wrong across a takeover (split QUITs from the
	// cut-off primary, state changes only a standby saw): re-read it.
	sess.ResyncChannels()
}

func networkEventErr(ev keeper.NetworkEventMsg) error {
	if ev.Error == "" {
		return nil
	}
	return fmt.Errorf("%s", ev.Error)
}

// sessionByNetwork looks up the session tracking keeper.NetworkID id.
func (s *Server) sessionByNetwork(id keeper.NetworkID) *session.Session {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessByNetID[id]
}
