package brain

import (
	"strings"

	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/registration"
)

// Uplink resume (IRCv3 draft/resume-0.6; protocol in
// internal/registration/resume.go). Driver keeps each logical network's
// resume token — the token of the connection that currently is the
// session — and presents it on every redial, so a dropped uplink (a
// WebSocket behind a CDN above all) comes back as the same session
// instead of a new one.
//
// Every connection that negotiates resume is issued its own token. A
// token issued during registration becomes the session's only once that
// connection is the session: when it registers (afresh or by resuming),
// or, for a hydra standby, when it is promoted (hydra.go). Until then it
// is kept as a second candidate: a connection that dies after the server
// processed its RESUME but before we saw RESUME SUCCESS leaves a held
// session whose token is the new one (the spec's uncertain-token case).
//
// The token outlives this process through the ResumeStore callback
// (internal/server writes it to SQLite): the keeper's blob store is
// cleared by the very disconnect the token is for.

// ResumeState is what a network needs to resume its uplink session after
// a restart: the session's resume token. A resumed hydra session needs
// nothing more: its server says HYDRA SESSION right after the resume
// batch.
type ResumeState struct {
	Token string
}

// WithResumeStore sets where Driver reports a network's ResumeState each
// time it changes. Called from Driver's own goroutines, never under its
// locks.
func WithResumeStore(fn func(n keeper.NetworkID, st ResumeState)) DriverOption {
	return func(d *Driver) { d.resumeStore = fn }
}

// resumeCandidates is what a fresh registration of n presents with
// RESUME, best first.
func (d *Driver) resumeCandidates(n keeper.NetworkID) []string {
	d.resumeMu.Lock()
	defer d.resumeMu.Unlock()
	var out []string
	if t := d.resumeTok[n]; t != "" {
		out = append(out, t)
	}
	if p := d.resumePend[n]; p != "" && p != d.resumeTok[n] {
		out = append(out, p)
	}
	return out
}

// seedResume installs the persisted ResumeState of n (NetworkConfig) unless
// this process already tracks newer state for it.
func (d *Driver) seedResume(n keeper.NetworkID, cfg NetworkConfig) {
	d.resumeMu.Lock()
	if _, ok := d.resumeTok[n]; !ok && cfg.ResumeToken != "" {
		d.resumeTok[n] = cfg.ResumeToken
	}
	d.resumeMu.Unlock()
}

// ResumeToken returns n's current session resume token ("" when none).
func (d *Driver) ResumeToken(n keeper.NetworkID) string {
	d.resumeMu.Lock()
	defer d.resumeMu.Unlock()
	return d.resumeTok[n]
}

// ClearResume forgets n's resume token, for a session deliberately ended
// (QUIT): presenting its token again could only fail, and a session that
// is somehow still held must not be taken over by a reconnect meant to
// start afresh.
func (d *Driver) ClearResume(n keeper.NetworkID) {
	d.resumeMu.Lock()
	changed := d.resumeTok[n] != "" || d.resumePend[n] != ""
	delete(d.resumeTok, n)
	delete(d.resumePend, n)
	d.resumeMu.Unlock()
	if changed {
		d.publishResume(n)
	}
}

// setResumeToken makes tok n's session token.
func (d *Driver) setResumeToken(n keeper.NetworkID, tok string) {
	d.resumeMu.Lock()
	changed := d.resumeTok[n] != tok
	d.resumeTok[n] = tok
	d.resumeMu.Unlock()
	if changed {
		d.publishResume(n)
	}
}

// publishResume reports n's ResumeState to the ResumeStore callback.
func (d *Driver) publishResume(n keeper.NetworkID) {
	if d.resumeStore == nil {
		return
	}
	st := ResumeState{Token: d.ResumeToken(n)}
	d.resumeStore(n, st)
}

// resumeAction handles registration's ActionResumeToken and
// ActionRegistered for the primary connection of n.
func (d *Driver) resumeAction(n keeper.NetworkID, a registration.Action) {
	switch a.Kind {
	case registration.ActionResumeToken:
		d.resumeMu.Lock()
		d.resumePend[n] = a.Token
		d.resumeMu.Unlock()
	case registration.ActionRegistered:
		// This connection is the session now, resumed or new: its own
		// token (or none, if it was issued none) is the session's.
		d.resumeMu.Lock()
		tok := d.resumePend[n]
		delete(d.resumePend, n)
		d.resumeMu.Unlock()
		d.setResumeToken(n, tok)
	}
}

// resumeLine tracks the resume token of n's registered primary connection
// from lines registration no longer sees: a RESUME TOKEN issued after
// registration (the cap enabled later), and the cap's withdrawal.
func (d *Driver) resumeLine(n keeper.NetworkID, msg irc.Message) {
	switch strings.ToUpper(msg.Command) {
	case "RESUME":
		if strings.EqualFold(msg.Param(0), "TOKEN") && msg.Param(1) != "" {
			d.setResumeToken(n, msg.Param(1))
		}
	case "CAP":
		sub := strings.ToUpper(msg.Param(1))
		if sub != "DEL" && sub != "ACK" {
			return
		}
		for _, name := range strings.Fields(msg.Trailing()) {
			if sub == "ACK" {
				if !strings.HasPrefix(name, "-") {
					continue
				}
				name = name[1:]
			}
			if registration.IsResumeCap(name) {
				d.setResumeToken(n, "")
			}
		}
	}
}
