package brain

// IRCv3 hydra (draft/hydra; see docs/hydra.md and the specification in the
// ircv3-specifications repository): one IRC session attached through several
// uplink connections at once — a primary that may send, and passive
// standbys that mirror everything the primary receives. If the primary's
// connection or server fails, the network promotes a standby and the
// session continues without any QUIT/JOIN visible to anyone.
//
// The keeper is not hydra-aware and does not need to be: every hydra
// connection is an ordinary keeper network of its own, a *slot*, with a
// synthetic keeper.NetworkID derived from the logical network's ID (see
// HydraSlotID). Slot 0 is the logical network's own ID — exactly the
// connection a network without hydra uses. Driver maps every slot back onto
// the one logical network the rest of the brain (Session, demux, the store)
// knows about:
//
//   - Outbound, every keeper call Driver makes for a logical network goes to
//     its current primary slot (wire).
//   - Inbound, the primary slot's lines, results and events are relabelled
//     with the logical ID. A line's Seq is namespaced with its slot number
//     (encodeSlotSeq) so per-slot seq spaces never collide — history's
//     (network, target, keeper_seq) idempotency key stays unique — and
//     AckSeq decodes it back to the right slot's watermark.
//   - Standby slots are Driver-internal: their registration (HYDRA ATTACH)
//     is driven here, and of their traffic only messages carrying a msgid
//     not already seen on another connection reach Session. Everything else
//     a standby says is acknowledged without being delivered (a nil-Raw
//     LineMsg; demux only acks those), as is every duplicate.
//
// The keeper clears a network's blob when that network's socket dies. The
// logical network's derived state therefore has to live on its current
// primary slot: Driver mirrors every PushBlob per logical network, and after
// a promotion the demux re-pushes the mirror to the new primary slot
// (RepublishBlob, prompted by a HydraPromoted event). Hydra's own state —
// session id, generation, attach token, which slot is primary and which are
// standbys — is the "hydra" blob key, pushed the same way (PersistHydra).
// A resumed brain finds the primary slot by that key (HydraBlobPrimary) and
// restores from it (RestoreHydra).

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	gobnclog "github.com/MasterBOFH/GoBNC/internal/log"
	"github.com/MasterBOFH/GoBNC/internal/registration"
)

const (
	// hydraSlotsPerNetwork bounds slot numbers: slot k of network n is
	// keeper network -(n*hydraSlotsPerNetwork + k) for k >= 1.
	hydraSlotsPerNetwork = 16
	// seqSlotShift is where a line's slot number goes in a namespaced seq.
	// A keeper seq would need 2^56 lines on one connection to reach it;
	// slot 15 << 56 still fits an SQLite INTEGER (keeper_seq).
	seqSlotShift = 56
	seqMask      = uint64(1)<<seqSlotShift - 1

	// HydraMaxStandbys caps a network's configured standby count; the first
	// implementation allows 3 per session.
	HydraMaxStandbys = 3

	hydraBlobKey = "hydra"
	// hydraSeenSize: the spec asks clients to remember "at least the most
	// recent several thousand" msgids.
	hydraSeenSize = 8192
	// HydraSeenSize is how many msgids SeedHydraSeen can use.
	HydraSeenSize   = hydraSeenSize
	hydraQueueLimit = 100
)

// Tunables, variables so tests can shorten them.
var (
	// hydraTakeoverTimeout bounds how long a lost primary waits for a
	// standby to be promoted before the session is treated as lost. The
	// first implementation measured takeover at 4-5 s.
	hydraTakeoverTimeout = 30 * time.Second
	// hydraAttachTimeout bounds one standby registration.
	hydraAttachTimeout = 60 * time.Second
	hydraMinBackoff    = 1 * time.Second
	hydraMaxBackoff    = 30 * time.Second
)

// HydraSlotID returns the keeper network ID of hydra slot k of logical
// network n. Slot 0 is n itself.
func HydraSlotID(n keeper.NetworkID, k int) keeper.NetworkID {
	if k == 0 {
		return n
	}
	return -(n*hydraSlotsPerNetwork + keeper.NetworkID(k))
}

// LogicalNetwork maps a keeper network ID back to its logical network and
// slot number. Every ordinary (positive) ID is its own logical network at
// slot 0.
func LogicalNetwork(id keeper.NetworkID) (keeper.NetworkID, int) {
	if id >= 0 {
		return id, 0
	}
	x := -id
	return x / hydraSlotsPerNetwork, int(x % hydraSlotsPerNetwork)
}

func encodeSlotSeq(k int, seq uint64) uint64 { return uint64(k)<<seqSlotShift | seq&seqMask }
func decodeSlotSeq(seq uint64) (int, uint64) { return int(seq >> seqSlotShift), seq & seqMask }

// HydraEventKind classifies a HydraEvent.
type HydraEventKind int

const (
	// HydraStateChanged: session id, token, generation or the slot roster
	// changed; the demux should PersistHydra.
	HydraStateChanged HydraEventKind = iota
	// HydraPromoted: a standby became the primary. The demux must
	// RepublishBlob and PersistHydra, then tell the user.
	HydraPromoted
	// HydraNotice: something the user should be told (Text).
	HydraNotice
)

// HydraEvent is published on Driver.HydraEvents for internal/server's demux.
type HydraEvent struct {
	Network keeper.NetworkID // logical network
	Kind    HydraEventKind
	Text    string
}

type slotRole int

const (
	slotDialing slotRole = iota
	slotRegistering
	slotStandby
	slotPrimary
)

func (r slotRole) String() string {
	switch r {
	case slotDialing:
		return "dialing"
	case slotRegistering:
		return "attaching"
	case slotStandby:
		return "standby"
	case slotPrimary:
		return "primary"
	}
	return "unknown"
}

type hydraSlot struct {
	k        int
	server   string // host:port it was dialed to; "" for the configured server
	role     slotRole
	reg      registration.State // standby registration while slotRegistering
	epoch    uint64
	attachID string
	deadline *time.Timer
	// resumeToken is this connection's own resume token, for a standby:
	// it becomes the session's if the standby is promoted (the primary's
	// is Driver's session token; see resume.go).
	resumeToken string
}

type serverBackoff struct {
	wait time.Duration
	next time.Time
}

// hydraNet is one logical network's hydra state. Guarded by Driver.hydraMu.
type hydraNet struct {
	n      keeper.NetworkID
	target int // configured standby count; 0 = hydra off

	// requested: this registration's hydra session is settled or awaited
	// (the cap asked for it); nothing more to decide until the next one.
	requested  bool
	enabled    bool // HYDRA SESSION received (or restored)
	sessionID  string
	attachID   string
	generation uint64
	token      string
	rekeyedFor string // token a REKEY was already sent for
	advice     []string
	noCapNoted bool

	primary int
	slots   map[int]*hydraSlot

	awaiting    bool
	awaitTimer  *time.Timer
	pendingDisc *keeper.NetworkEventMsg
	queue       []string

	stopped bool

	seen      map[string]struct{}
	seenOrder []string
	seenNext  int

	backoff     map[string]*serverBackoff
	refillTimer *time.Timer

	blob blobMirror

	unacked []unackedMsg // PRIVMSG/NOTICE awaiting their echo; see hydraNoteSent
	// flushing: a standby was promoted and writes are still held until the
	// unconfirmed messages have been resent ahead of them (hydraFlushAfterPromotion).
	flushing bool

	nextSlot int // round-robin position for freeSlot

	// awaitOnLive: restored while waiting for a takeover; the wait starts
	// after LiveReady (HydraAfterLiveReady).
	awaitOnLive bool

	// fallback: the advice in force when the last session ended — servers
	// that were reachable from the primary's side then. When the session
	// is lost, reconnects rotate through the configured server and these
	// (hydraReconnectConfig) instead of retrying a dead server alone.
	fallback    []string
	fallbackIdx int

	// override: configured standby servers replacing the advice (the spec
	// lets a client override it, e.g. to stay within one region).
	override []string

	// resumedPrimary: the primary connection registered by resuming a
	// session, and whether it was a hydra session is not decided yet. The
	// server says HYDRA SESSION as the first line after the resume
	// batch's end for a hydra session, and nothing for an ordinary one:
	// resumeBatch is that batch's reference, resumeBatchEnded set once it
	// ended, and the next line decides (hydraResumeDecideLocked).
	resumedPrimary   bool
	resumeBatch      string
	resumeBatchEnded bool
}

// candidates are the servers standbys are attached to: the configured
// override when set, else the network's advice, in order.
func (hn *hydraNet) candidates() []string {
	if len(hn.override) > 0 {
		return hn.override
	}
	return hn.advice
}

func newHydraNet(n keeper.NetworkID) *hydraNet {
	return &hydraNet{
		n:       n,
		slots:   map[int]*hydraSlot{0: {k: 0, role: slotPrimary}},
		seen:    make(map[string]struct{}),
		backoff: make(map[string]*serverBackoff),
		blob:    newBlobMirror(),
	}
}

func (hn *hydraNet) seenBefore(id string) bool {
	if _, ok := hn.seen[id]; ok {
		return true
	}
	if len(hn.seenOrder) < hydraSeenSize {
		hn.seenOrder = append(hn.seenOrder, id)
	} else {
		delete(hn.seen, hn.seenOrder[hn.seenNext])
		hn.seenOrder[hn.seenNext] = id
		hn.seenNext = (hn.seenNext + 1) % hydraSeenSize
	}
	hn.seen[id] = struct{}{}
	return false
}

func (hn *hydraNet) liveStandbys() int {
	c := 0
	for _, s := range hn.slots {
		if s.k != hn.primary {
			c++
		}
	}
	return c
}

func (hn *hydraNet) hasStandby() bool {
	for _, s := range hn.slots {
		if s.k != hn.primary && s.role == slotStandby {
			return true
		}
	}
	return false
}

// endSession forgets the hydra session (the primary is gone for good, or
// the network is being stopped or reconnected) and returns the keeper IDs
// of every slot other than keep that must be closed.
func (hn *hydraNet) endSession(keep int) []keeper.NetworkID {
	var closeIDs []keeper.NetworkID
	for k, s := range hn.slots {
		if k == keep {
			continue
		}
		if s.deadline != nil {
			s.deadline.Stop()
		}
		closeIDs = append(closeIDs, HydraSlotID(hn.n, k))
		delete(hn.slots, k)
	}
	if hn.awaitTimer != nil {
		hn.awaitTimer.Stop()
		hn.awaitTimer = nil
	}
	if hn.refillTimer != nil {
		hn.refillTimer.Stop()
		hn.refillTimer = nil
	}
	hn.awaiting = false
	hn.pendingDisc = nil
	hn.queue = nil
	hn.requested, hn.enabled = false, false
	hn.resumedPrimary = false
	hn.resumeBatch, hn.resumeBatchEnded = "", false
	hn.sessionID, hn.attachID, hn.token, hn.rekeyedFor = "", "", "", ""
	hn.generation = 0
	if c := hn.candidates(); len(c) > 0 {
		hn.fallback = append([]string(nil), c...)
	}
	hn.advice = nil
	hn.unacked = nil
	hn.flushing = false
	return closeIDs
}

// ----- configuration -----

// hydraConfigure installs or updates n's standby target. A target of 0
// leaves an existing hydraNet in place (its session may still be live)
// but stops refilling.
func (d *Driver) hydraConfigure(n keeper.NetworkID, target int, servers []string) {
	if d.hydraSetTarget(n, target, servers) {
		d.hydraRefill(n)
	}
}

// hydraSetTarget is hydraConfigure without refilling — for a resumed
// network, which may not write to the keeper before LiveReady (see
// HydraAfterLiveReady). Reports whether n has hydra state.
func (d *Driver) hydraSetTarget(n keeper.NetworkID, target int, servers []string) bool {
	if target > HydraMaxStandbys {
		target = HydraMaxStandbys
	}
	if target < 0 {
		target = 0
	}
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil {
		if target == 0 {
			return false
		}
		hn = newHydraNet(n)
		d.hydra[n] = hn
	}
	hn.target = target
	hn.override = append([]string(nil), servers...)
	return true
}

// wire returns the keeper network that outbound traffic for logical network
// n currently goes to: its primary slot.
func (d *Driver) wire(n keeper.NetworkID) keeper.NetworkID {
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	if hn := d.hydra[n]; hn != nil {
		return HydraSlotID(n, hn.primary)
	}
	return n
}

// hydraQueue holds line while n is waiting for a standby promotion and
// reports whether it did. Bounded: beyond hydraQueueLimit lines are
// dropped, as the server would drop commands it holds.
func (d *Driver) hydraQueue(n keeper.NetworkID, line string) bool {
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil || (!hn.awaiting && !hn.flushing) {
		return false
	}
	if len(hn.queue) < hydraQueueLimit {
		hn.queue = append(hn.queue, line)
	}
	return true
}

// publishHydra is safe from timer goroutines: like publishNetworkEvent, it
// never sends on hydraEvents once Run has closed it.
func (d *Driver) publishHydra(ev HydraEvent) {
	d.hydraEvMu.Lock()
	defer d.hydraEvMu.Unlock()
	if d.hydraEvClosed {
		return
	}
	select {
	case d.hydraEvents <- ev:
	default:
		if d.log != nil {
			d.log.Warn("hydra event dropped", "network", d.peerLabel(ev.Network), "kind", ev.Kind)
		}
	}
}

func (d *Driver) closeHydraEvents() {
	d.hydraEvMu.Lock()
	defer d.hydraEvMu.Unlock()
	if !d.hydraEvClosed {
		d.hydraEvClosed = true
		close(d.hydraEvents)
	}
}

func (d *Driver) notice(n keeper.NetworkID, format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	if d.log != nil {
		d.log.Info("hydra: "+text, "network", d.peerLabel(n))
	}
	d.publishHydra(HydraEvent{Network: n, Kind: HydraNotice, Text: text})
}

// ackOnly publishes a line that must be acknowledged but not delivered.
func (d *Driver) ackOnly(n keeper.NetworkID, k int, line keeper.LineMsg) {
	trySendLine(d.lines, keeper.LineMsg{Network: n, Seq: encodeSlotSeq(k, line.Seq), Epoch: line.Epoch, Time: line.Time})
}

func isHydraLine(msg irc.Message) bool {
	if msg.Command == "HYDRA" {
		return true
	}
	return msg.Command == "FAIL" && len(msg.Params) > 0 && strings.EqualFold(msg.Params[0], "HYDRA")
}

// dedupMsgID returns the msgid a line is deduplicated by, or "" if it is
// not subject to deduplication. Lines inside a batch exist on one
// connection only (a chathistory reply carries the msgids of messages that
// were also delivered live) and are never deduplicated.
func dedupMsgID(msg irc.Message) string {
	if _, ok := msg.Tags["batch"]; ok {
		return ""
	}
	return msg.Tags["msgid"]
}

// ----- inbound routing (Driver.Run's goroutine) -----

// hydraLine routes one inbound line. It returns false only for a line Run
// should hand to handleLine unchanged (a network without hydra state).
func (d *Driver) hydraLine(line keeper.LineMsg) bool {
	n, k := LogicalNetwork(line.Network)
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		if k != 0 {
			// A slot this brain does not know (left over from before a
			// restart and not restored): acknowledge, deliver nothing.
			_ = d.client.SendSeqAck(line.Network, line.Seq)
			return true
		}
		return false
	}
	msg, perr := irc.Parse(string(line.Raw))
	relabeled := line
	relabeled.Network = n
	relabeled.Seq = encodeSlotSeq(k, line.Seq)

	if slot := hn.slots[k]; slot != nil && slot.role == slotPrimary && k == hn.primary {
		if perr == nil && !hn.enabled {
			if note := hn.hydraResumeDecideLocked(msg); note != "" {
				// Published without the lock; the line is routed below
				// as usual (it is not a hydra line).
				d.hydraMu.Unlock()
				d.notice(n, "%s", note)
				d.hydraMu.Lock()
				if d.hydra[n] != hn {
					d.hydraMu.Unlock()
					return false
				}
			}
		}
		if perr == nil && isHydraLine(msg) {
			fx := d.hydraPrimaryControlLocked(hn, msg)
			d.hydraMu.Unlock()
			gobnclog.IRC(d.log, d.peerLabel(n), "<<", string(line.Raw))
			fx.run(d)
			d.ackOnly(n, k, line)
			return true
		}
		if perr == nil {
			d.hydraNoteEchoLocked(hn, msg)
			if id := dedupMsgID(msg); id != "" && hn.seenBefore(id) {
				d.hydraMu.Unlock()
				d.ackOnly(n, k, line)
				return true
			}
		}
		d.hydraMu.Unlock()
		d.handleLine(relabeled)
		return true
	}

	slot := hn.slots[k]
	// A slot number is reused as soon as it is free, so lines still in
	// flight from the connection a slot previously held (seen against
	// ircu3: the ERROR after HYDRA DETACHED) can arrive after the slot was
	// redialed to another server. They belong to no current attachment:
	// only lines of the slot's own connection (its epoch, known from its
	// DialResult) are acted on.
	if slot == nil || perr != nil || slot.role == slotDialing || line.Epoch != slot.epoch {
		d.hydraMu.Unlock()
		d.ackOnly(n, k, line)
		return true
	}
	var fx hydraEffects
	deliver := false
	switch slot.role {
	case slotRegistering, slotDialing:
		fx = d.hydraStepAttachLocked(hn, slot, msg)
	case slotStandby, slotPrimary: // slotPrimary here: a demoted primary not yet relabelled
		if strings.EqualFold(msg.Command, "RESUME") {
			if strings.EqualFold(msg.Param(0), "TOKEN") && msg.Param(1) != "" {
				slot.resumeToken = msg.Param(1) // a cap enabled later
			}
			break
		}
		if !isHydraLine(msg) {
			d.hydraNoteEchoLocked(hn, msg)
		}
		if isHydraLine(msg) {
			fx = d.hydraStandbyControlLocked(hn, slot, msg)
		} else if id := dedupMsgID(msg); id != "" && !hn.seenBefore(id) {
			deliver = true
		}
	}
	d.hydraMu.Unlock()
	gobnclog.IRC(d.log, d.slotLabel(n, k), "<<", string(line.Raw))
	promoted := fx.promoted != nil
	fx.run(d)
	if deliver || promoted {
		// A promoting HYDRA PRIMARY goes to the demux in line order (see
		// IsHydraPromotion): it is acknowledged only once the session's
		// state is on the new primary, so a brain that dies before then
		// gets it again from the keeper.
		trySendLine(d.lines, relabeled)
	} else {
		d.ackOnly(n, k, line)
	}
	return true
}

func (d *Driver) slotLabel(n keeper.NetworkID, k int) string {
	return fmt.Sprintf("%s/hydra%d", d.peerLabel(n), k)
}

// hydraEffects is what a handler decided while holding hydraMu, executed
// after it is released (sends and channel publishes never happen under it).
type hydraEffects struct {
	n         keeper.NetworkID
	sends     []slotSend
	closes    []keeper.NetworkID
	dials     []slotDial
	events    []HydraEvent
	refill    bool
	promoted  *promotion
	lost      *keeper.NetworkEventMsg // publish as the logical network's disconnect
	stopAlive bool                    // stop keepalive + nick recovery for n
	// sessionToken: a promotion made this the session's resume token.
	sessionToken *string
}

type slotSend struct {
	id   keeper.NetworkID
	k    int
	line string
}

type slotDial struct {
	id  keeper.NetworkID
	cfg keeper.DialConfig
}

type promotion struct {
	k     int
	epoch uint64
	gen   uint64
}

func (fx *hydraEffects) send(n keeper.NetworkID, k int, line string) {
	fx.sends = append(fx.sends, slotSend{id: HydraSlotID(n, k), k: k, line: line})
}

func (fx *hydraEffects) event(n keeper.NetworkID, kind HydraEventKind, text string) {
	fx.events = append(fx.events, HydraEvent{Network: n, Kind: kind, Text: text})
}

func (fx hydraEffects) run(d *Driver) {
	for _, s := range fx.sends {
		n, _ := LogicalNetwork(s.id)
		label := d.slotLabel(n, s.k)
		if s.k == 0 {
			label = d.peerLabel(n)
		}
		gobnclog.IRC(d.log, label, ">>", s.line) // RedactIRC masks HYDRA ATTACH's token
		_ = d.client.SendWrite(s.id, s.line)
	}
	for _, id := range fx.closes {
		_ = d.client.SendClose(id)
	}
	for _, dl := range fx.dials {
		_ = d.client.SendDial(dl.id, dl.cfg, 0)
	}
	if fx.stopAlive {
		d.stopKeepalive(fx.n)
		d.stopNickRecovery(fx.n)
	}
	if p := fx.promoted; p != nil {
		d.setEpoch(fx.n, p.epoch)
		d.stopKeepalive(fx.n)
		d.noteRX(fx.n)
		d.startKeepaliveIfNeeded(fx.n)
		d.startNickRecoveryIfNeeded(fx.n)
		n, at, gen := fx.n, time.Now(), p.gen
		time.AfterFunc(hydraResendGrace, func() { d.hydraFlushAfterPromotion(n, at, gen) })
	}
	if fx.lost != nil {
		// The logical network's next dial starts a new epoch count: reset
		// it before the event arms the redial, which is armed for the
		// epoch it sees and dropped if that has changed by the time it
		// fires (armReconnectForEpoch).
		d.setEpoch(fx.n, 0)
		d.handleNetworkEvent(*fx.lost)
		d.publishNetworkEvent(*fx.lost)
	}
	for _, ev := range fx.events {
		if ev.Kind == HydraNotice && d.log != nil {
			d.log.Info("hydra: "+ev.Text, "network", d.peerLabel(ev.Network))
		}
		d.publishHydra(ev)
	}
	if fx.sessionToken != nil {
		d.setResumeToken(fx.n, *fx.sessionToken)
	}
	if fx.refill {
		d.hydraRefill(fx.n)
	}
}

// setEpoch overwrites n's known epoch: a slot's epochs are its own
// counter, so switching slots must not keep the old slot's (possibly
// higher) value — recordEpoch's take-the-max would otherwise make every
// event of the new slot look stale.
func (d *Driver) setEpoch(n keeper.NetworkID, epoch uint64) {
	d.mu.Lock()
	d.epochs[n] = epoch
	d.mu.Unlock()
}

// hydraPrimaryControlLocked handles a HYDRA or FAIL HYDRA line from the
// primary connection.
func (d *Driver) hydraPrimaryControlLocked(hn *hydraNet, msg irc.Message) hydraEffects {
	fx := hydraEffects{n: hn.n}
	if msg.Command == "FAIL" {
		code := ""
		if len(msg.Params) > 1 {
			code = msg.Params[1]
		}
		if !hn.enabled && !hn.resumedPrimary {
			// The server did not make this registration a hydra session
			// (it says so right after 001, possibly before
			// hydraRegistered ran): an ordinary session until the next
			// registration.
			hn.requested = true
			fx.event(hn.n, HydraNotice, "the server refused a hydra session ("+code+"); running without standbys")
		}
		return fx
	}
	if len(msg.Params) == 0 {
		return fx
	}
	p := msg.Params
	switch strings.ToUpper(p[0]) {
	case "SESSION": // SESSION <session-id> <generation> <attach-id>
		if len(p) < 4 {
			return fx
		}
		hn.enabled, hn.requested = true, true
		hn.sessionID = p[1]
		hn.generation, _ = strconv.ParseUint(p[2], 10, 64)
		hn.attachID = p[3]
		fx.event(hn.n, HydraNotice, fmt.Sprintf("session enabled (generation %d)", hn.generation))
		fx.event(hn.n, HydraStateChanged, "")
	case "TOKEN": // TOKEN <generation> <token>
		if len(p) < 3 {
			return fx
		}
		if g, err := strconv.ParseUint(p[1], 10, 64); err == nil && g >= hn.generation {
			hn.generation = g
		}
		hn.token = p[2]
		fx.event(hn.n, HydraStateChanged, "")
		fx.refill = true
	case "SERVERS":
		hn.advice = append([]string(nil), p[1:]...)
		for srv := range hn.backoff {
			if !containsString(hn.candidates(), srv) {
				delete(hn.backoff, srv) // not retried once the advice drops it
			}
		}
		fx.refill = true
	case "PRIMARY":
		g, err := strconv.ParseUint(p[len(p)-1], 10, 64)
		if len(p) < 2 || err != nil {
			return fx
		}
		if g > hn.generation {
			hn.generation = g
		}
	case "STANDBY": // our primary handed off: STANDBY <generation> <attach-id>
		slot := hn.slots[hn.primary]
		slot.role = slotStandby
		if len(p) > 2 {
			slot.attachID = p[2]
		}
		d.hydraAwaitLocked(hn, &fx, keeper.NetworkEventMsg{
			Network: hn.n, Kind: keeper.EventDisconnected, Error: "hydra handoff did not complete",
		})
	case "DETACHED":
		reason := ""
		if len(p) > 1 {
			reason = p[1]
		}
		fx.event(hn.n, HydraNotice, "primary connection detached: "+reason)
		// The server closes a detached connection right away (ISOLATED,
		// REPLACED, …), usually after an ERROR. With a standby to take
		// over, that connection is already dead to the session: wait for
		// the promotion now, and let nothing more it says (the ERROR
		// above all, which clients take as a disconnect) reach Session —
		// demoting the slot routes its remaining lines like a standby's.
		if hn.enabled && hn.hasStandby() && !hn.stopped && !hn.awaiting {
			hn.slots[hn.primary].role = slotStandby
			d.mu.Lock()
			epoch := d.epochs[hn.n]
			d.mu.Unlock()
			d.hydraAwaitLocked(hn, &fx, keeper.NetworkEventMsg{
				Network: hn.n, Kind: keeper.EventDisconnected, Epoch: epoch,
				Error: "hydra primary detached: " + reason,
			})
		}
	}
	return fx
}

// hydraStandbyControlLocked handles a HYDRA line from a registered standby
// (or a demoted primary).
func (d *Driver) hydraStandbyControlLocked(hn *hydraNet, slot *hydraSlot, msg irc.Message) hydraEffects {
	fx := hydraEffects{n: hn.n}
	if msg.Command != "HYDRA" || len(msg.Params) == 0 {
		return fx
	}
	p := msg.Params
	switch strings.ToUpper(p[0]) {
	case "PRIMARY": // PRIMARY <generation>
		if len(p) < 2 || hn.stopped {
			return fx
		}
		gen, err := strconv.ParseUint(p[1], 10, 64)
		if err != nil || (gen <= hn.generation && !hn.awaiting) {
			return fx
		}
		old := hn.slots[hn.primary]
		if old != nil && old.k != slot.k && old.role == slotPrimary {
			old.role = slotStandby
			old.resumeToken = d.ResumeToken(hn.n) // resumeMu nests inside hydraMu
		}
		// The promoted connection's own resume token is the session's now
		// (hydra spec, Interaction with resume).
		tok := slot.resumeToken
		slot.resumeToken = ""
		fx.sessionToken = &tok
		hn.primary = slot.k
		slot.role = slotPrimary
		hn.generation = gen
		hn.token = ""
		hn.advice = nil
		if hn.awaitTimer != nil {
			hn.awaitTimer.Stop()
			hn.awaitTimer = nil
		}
		hn.awaiting = false
		hn.pendingDisc = nil
		fx.promoted = &promotion{k: slot.k, epoch: slot.epoch, gen: gen}
		hn.flushing = true // hn.queue stays held until the resend is out
		where := slot.server
		if where == "" {
			where = "the configured server"
		}
		fx.event(hn.n, HydraPromoted, fmt.Sprintf("standby on %s promoted to primary (generation %d)", where, gen))
	case "DETACHED":
		reason := ""
		if len(p) > 1 {
			reason = p[1]
		}
		if slot.deadline != nil {
			slot.deadline.Stop()
		}
		delete(hn.slots, slot.k)
		fx.closes = append(fx.closes, HydraSlotID(hn.n, slot.k))
		if slot.server != "" && reason != "SESSION_ENDED" {
			hn.noteFailure(slot.server, hydraMinBackoff)
		}
		fx.event(hn.n, HydraStateChanged, "")
		fx.refill = true
		d.hydraLastStandbyGoneLocked(hn, &fx)
	}
	return fx
}

// hydraStepAttachLocked feeds one line to a standby's registration.
func (d *Driver) hydraStepAttachLocked(hn *hydraNet, slot *hydraSlot, msg irc.Message) hydraEffects {
	fx := hydraEffects{n: hn.n}
	var acts []registration.Action
	slot.reg, acts = registration.Step(slot.reg, registration.Input{Msg: msg})
	for _, a := range acts {
		switch a.Kind {
		case registration.ActionSend:
			fx.send(hn.n, slot.k, a.Line)
		case registration.ActionResumeToken:
			slot.resumeToken = a.Token
		case registration.ActionRegistered:
			if slot.deadline != nil {
				slot.deadline.Stop()
				slot.deadline = nil
			}
			slot.role = slotStandby
			slot.attachID = slot.reg.HydraAttachID
			delete(hn.backoff, slot.server)
			fx.event(hn.n, HydraNotice, fmt.Sprintf("standby attached on %s", slot.server))
			fx.event(hn.n, HydraStateChanged, "")
			fx.refill = true // the target may need more than one
		case registration.ActionFailed:
			d.hydraSlotFailedLocked(hn, slot, a.Err, &fx)
		}
	}
	return fx
}

// hydraSlotFailedLocked drops a standby that failed to attach, closes it,
// and backs its server off according to the failure.
func (d *Driver) hydraSlotFailedLocked(hn *hydraNet, slot *hydraSlot, err error, fx *hydraEffects) {
	if slot.deadline != nil {
		slot.deadline.Stop()
	}
	delete(hn.slots, slot.k)
	fx.closes = append(fx.closes, HydraSlotID(hn.n, slot.k))
	floor := hydraMinBackoff
	var he *registration.HydraFailError
	if asHydraFail(err, &he) {
		switch he.Code {
		case "STALE_TOKEN", "INVALID_TOKEN":
			// Our token is older than the session's: ask the primary for
			// a fresh one (once per token), then retry.
			if hn.token != "" && hn.rekeyedFor != hn.token && !hn.awaiting {
				hn.rekeyedFor = hn.token
				fx.send(hn.n, hn.primary, "HYDRA REKEY")
			}
		case "ALREADY_ATTACHED", "PRIMARY_SERVER", "TOO_MANY_STANDBYS", "IP_MISMATCH", "TLS_REQUIRED", "ACCOUNT_MISMATCH":
			floor = hydraMaxBackoff
		}
	}
	hn.noteFailure(slot.server, floor)
	if d.log != nil {
		d.log.Info("hydra: standby attach failed", "network", d.peerLabel(hn.n), "server", slot.server, "err", err)
	}
	fx.refill = true
}

func asHydraFail(err error, target **registration.HydraFailError) bool {
	he, ok := err.(*registration.HydraFailError)
	if ok {
		*target = he
	}
	return ok
}

func (hn *hydraNet) noteFailure(server string, floor time.Duration) {
	if server == "" {
		return
	}
	b := hn.backoff[server]
	if b == nil {
		b = &serverBackoff{}
		hn.backoff[server] = b
	}
	b.wait *= 2
	if b.wait < floor {
		b.wait = floor
	}
	if b.wait > hydraMaxBackoff {
		b.wait = hydraMaxBackoff
	}
	jitter := time.Duration(rand.Int64N(int64(b.wait)/4 + 1))
	b.next = time.Now().Add(b.wait + jitter)
}

// hydraAwaitLocked puts hn into the wait for a standby promotion after its
// primary was lost or demoted; disc is what the logical network reports if
// no promotion comes in time.
func (d *Driver) hydraAwaitLocked(hn *hydraNet, fx *hydraEffects, disc keeper.NetworkEventMsg) {
	hn.awaiting = true
	disc.Network = hn.n
	hn.pendingDisc = &disc
	if hn.awaitTimer != nil {
		hn.awaitTimer.Stop()
	}
	n := hn.n
	hn.awaitTimer = time.AfterFunc(hydraTakeoverTimeout, func() { d.hydraAwaitExpired(n) })
	fx.stopAlive = true
	fx.event(hn.n, HydraNotice, "primary connection lost; waiting for a standby to take over")
}

func (d *Driver) hydraAwaitExpired(n keeper.NetworkID) {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil || !hn.awaiting {
		d.hydraMu.Unlock()
		return
	}
	fx := hydraEffects{n: n}
	d.hydraAbandonLocked(hn, &fx, "no standby took over; reconnecting")
	d.hydraMu.Unlock()
	fx.run(d)
}

// hydraAbandonLocked gives up waiting for a takeover: the session is lost,
// so every slot is closed, the logical network reports the disconnect it
// was holding back, and the reconnect starts afresh on slot 0.
func (d *Driver) hydraAbandonLocked(hn *hydraNet, fx *hydraEffects, why string) {
	disc := *hn.pendingDisc
	fx.lost = &disc
	fx.closes = append(fx.closes, hn.endSession(-1)...)
	hn.primary = 0
	hn.slots[0] = &hydraSlot{k: 0, role: slotPrimary}
	hn.blob = newBlobMirror()
	fx.refill = false
	fx.event(hn.n, HydraNotice, why)
}

// hydraLastStandbyGoneLocked abandons the wait for a takeover once no
// standby is left that could still be promoted — seen against ircu3: a
// primary lost while its only standby was still pending ends the session,
// and the standby is detached within seconds; waiting out the full
// takeover timeout after that only delays the reconnect.
func (d *Driver) hydraLastStandbyGoneLocked(hn *hydraNet, fx *hydraEffects) {
	if !hn.awaiting || hn.hasStandby() {
		return
	}
	d.hydraAbandonLocked(hn, fx, "no standby left to take over; reconnecting")
}

// hydraNetworkEvent routes a keeper network event for a hydra slot. It
// returns the event to process as the logical network's (relabelled), or
// ok=false when the event was consumed here.
func (d *Driver) hydraNetworkEvent(ev keeper.NetworkEventMsg) (keeper.NetworkEventMsg, bool) {
	n, k := LogicalNetwork(ev.Network)
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return ev, k == 0
	}
	slot := hn.slots[k]
	rel := ev
	rel.Network = n
	if k == hn.primary && slot != nil && slot.role == slotPrimary {
		if ev.Kind != keeper.EventDisconnected {
			d.hydraMu.Unlock()
			return rel, true
		}
		d.mu.Lock()
		stale := ev.Epoch < d.epochs[n]
		d.mu.Unlock()
		if stale {
			d.hydraMu.Unlock()
			return rel, true // handleNetworkEvent discards it
		}
		fx := hydraEffects{n: n}
		if hn.enabled && hn.hasStandby() && !hn.stopped {
			delete(hn.slots, k)
			d.hydraAwaitLocked(hn, &fx, rel)
			d.hydraMu.Unlock()
			fx.run(d)
			return rel, false
		}
		// No standby can take over: the session is gone. Back to slot 0
		// for the reconnect.
		fx.closes = hn.endSession(k)
		fx.lost = &rel
		if k != 0 {
			delete(hn.slots, k)
			hn.primary = 0
			hn.slots[0] = &hydraSlot{k: 0, role: slotPrimary}
		}
		hn.blob = newBlobMirror()
		d.hydraMu.Unlock()
		fx.run(d)
		return rel, false
	}
	// A standby (or demoted primary) slot.
	fx := hydraEffects{n: n}
	if slot != nil && ev.Kind == keeper.EventDisconnected && ev.Epoch >= slot.epoch {
		if slot.deadline != nil {
			slot.deadline.Stop()
		}
		delete(hn.slots, k)
		hn.noteFailure(slot.server, hydraMinBackoff)
		fx.event(n, HydraStateChanged, "")
		fx.refill = true
		d.hydraLastStandbyGoneLocked(hn, &fx)
	}
	d.hydraMu.Unlock()
	fx.run(d)
	return rel, false
}

// hydraDialResult routes a DialResult for a hydra slot; ok=false when
// consumed here.
func (d *Driver) hydraDialResult(res keeper.DialResultMsg) (keeper.DialResultMsg, bool) {
	n, k := LogicalNetwork(res.Network)
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return res, k == 0
	}
	rel := res
	rel.Network = n
	if k == hn.primary {
		if s := hn.slots[k]; s != nil && res.OK {
			s.epoch = res.Epoch
		}
		d.hydraMu.Unlock()
		return rel, true
	}
	slot := hn.slots[k]
	fx := hydraEffects{n: n}
	if slot == nil || slot.role != slotDialing {
		if res.OK {
			fx.closes = append(fx.closes, res.Network) // no longer wanted
		}
		d.hydraMu.Unlock()
		fx.run(d)
		return rel, false
	}
	if !res.OK {
		delete(hn.slots, k)
		hn.noteFailure(slot.server, hydraMinBackoff)
		if d.log != nil {
			d.log.Info("hydra: standby dial failed", "network", d.peerLabel(n), "server", slot.server, "err", res.Error)
		}
		fx.refill = true
		d.hydraMu.Unlock()
		fx.run(d)
		return rel, false
	}
	slot.epoch = res.Epoch
	slot.role = slotRegistering
	d.mu.Lock()
	cfg := d.configs[n]
	d.mu.Unlock()
	slot.reg = registration.NewAttach(cfg.SASL, registration.HydraAttach{SessionID: hn.sessionID, Token: hn.token})
	for _, a := range registration.Start(cfg.PrimaryNick, cfg.Pass, cfg.Username, cfg.Realname, false) {
		fx.send(n, k, a.Line)
	}
	slot.deadline = time.AfterFunc(hydraAttachTimeout, func() { d.hydraAttachTimeout(n, k, res.Epoch) })
	d.hydraMu.Unlock()
	fx.run(d)
	return rel, false
}

func (d *Driver) hydraAttachTimeout(n keeper.NetworkID, k int, epoch uint64) {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return
	}
	slot := hn.slots[k]
	if slot == nil || slot.epoch != epoch || slot.role != slotRegistering {
		d.hydraMu.Unlock()
		return
	}
	fx := hydraEffects{n: n}
	d.hydraSlotFailedLocked(hn, slot, fmt.Errorf("attach timed out after %s", hydraAttachTimeout), &fx)
	d.hydraMu.Unlock()
	fx.run(d)
}

// hydraRelabel maps a result frame's keeper network to the logical network
// if it belongs to the primary slot; ok=false for a standby slot's frame,
// which is consumed silently.
func (d *Driver) hydraRelabel(id keeper.NetworkID) (keeper.NetworkID, bool) {
	n, k := LogicalNetwork(id)
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil {
		return id, k == 0
	}
	return n, k == hn.primary
}

// ----- registration hooks -----

// hydraRegistered is called when the logical network's primary finishes
// registering. A registration that negotiated the hydra cap and logged in
// with SASL by CAP END is made a hydra session by the server itself, which
// says so with HYDRA SESSION (or FAIL HYDRA) right after 001; this waits
// for that, or, for a resumed hydra session, for its HYDRA PRIMARY.
func (d *Driver) hydraRegistered(n keeper.NetworkID, st registration.State) {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn != nil {
		hn.fallbackIdx = 0 // registered: the next lost session starts with the configured server
	}
	if hn == nil || hn.target == 0 || hn.enabled || hn.requested {
		d.hydraMu.Unlock()
		return
	}
	if st.Resumed {
		// Resumed a session: a hydra session's server says HYDRA SESSION
		// (then PRIMARY and TOKEN) as the first line after the resume
		// batch ends; anything else there means an ordinary session,
		// which stays one (a resume has no CAP END).
		hn.resumedPrimary = true
		hn.requested = true
		d.hydraMu.Unlock()
		return
	}
	if st.HydraCap() == "" {
		note := !hn.noCapNoted
		hn.noCapNoted = true
		d.hydraMu.Unlock()
		if note {
			d.notice(n, "server does not offer %s; running without standbys", strings.Join(registration.HydraCapNames, " or "))
		}
		return
	}
	// message-tags: deduplication is by msgid. echo-message: messages are
	// confirmed by their echo, to resend those a lost primary never
	// delivered (see hydraNoteSent); hydra requires both. The server
	// checks the same and answers FAIL HYDRA; this notice names them.
	if !st.LoggedIn || !st.Acked["message-tags"] || !st.Acked["echo-message"] {
		hn.requested = true
		d.hydraMu.Unlock()
		d.notice(n, "hydra needs a SASL login, message-tags and echo-message; running without standbys")
		return
	}
	// The cap alone makes this registration a hydra session; the server
	// always answers with HYDRA SESSION or FAIL HYDRA. Nothing to send.
	hn.requested = true
	d.hydraMu.Unlock()
}

// hydraReset forgets n's hydra session and closes every standby, keeping
// the primary slot as it is — for a fresh Dial, a forced Reconnect, or a
// stop. stopped stops refilling until the next Dial/Reconnect.
func (d *Driver) hydraReset(n keeper.NetworkID, stopped bool) {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return
	}
	fx := hydraEffects{n: n}
	fx.closes = hn.endSession(hn.primary)
	if hn.slots[hn.primary] == nil {
		hn.slots[hn.primary] = &hydraSlot{k: hn.primary, role: slotPrimary}
	}
	hn.slots[hn.primary].role = slotPrimary
	// The next dial of the primary slot uses the network's own dial
	// configuration, not the advised server a promotion brought it from.
	hn.slots[hn.primary].server = ""
	hn.stopped = stopped
	hn.blob = newBlobMirror()
	d.hydraMu.Unlock()
	fx.run(d)
}

// ----- refilling standbys -----

// hydraRefill dials standbys until n has its target count, following the
// server advice in order and skipping servers in backoff; or closes
// surplus standbys if the target went down.
func (d *Driver) hydraRefill(n keeper.NetworkID) {
	d.mu.Lock()
	base, haveDial := d.dialConfigs[n]
	d.mu.Unlock()

	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return
	}
	fx := hydraEffects{n: n}
	if hn.liveStandbys() > hn.target {
		for k, s := range hn.slots {
			if hn.liveStandbys() <= hn.target {
				break
			}
			if k != hn.primary {
				if s.deadline != nil {
					s.deadline.Stop()
				}
				delete(hn.slots, k)
				fx.closes = append(fx.closes, HydraSlotID(n, k))
			}
		}
		fx.event(n, HydraStateChanged, "")
	}
	if !haveDial || !hn.enabled || hn.token == "" || hn.stopped || hn.awaiting {
		d.hydraMu.Unlock()
		fx.run(d)
		return
	}
	now := time.Now()
	var retryAt time.Time
	used := map[string]bool{}
	for _, s := range hn.slots {
		used[s.server] = true
	}
	for _, srv := range hn.candidates() {
		if hn.liveStandbys() >= hn.target {
			break
		}
		if used[srv] {
			continue
		}
		if b := hn.backoff[srv]; b != nil && b.next.After(now) {
			if retryAt.IsZero() || b.next.Before(retryAt) {
				retryAt = b.next
			}
			continue
		}
		k := hn.freeSlot()
		if k < 0 {
			break
		}
		cfg, err := standbyDialConfig(base, srv)
		if err != nil {
			hn.noteFailure(srv, hydraMaxBackoff)
			continue
		}
		hn.slots[k] = &hydraSlot{k: k, server: srv, role: slotDialing}
		used[srv] = true
		fx.dials = append(fx.dials, slotDial{id: HydraSlotID(n, k), cfg: cfg})
	}
	if !retryAt.IsZero() && hn.liveStandbys() < hn.target {
		if hn.refillTimer != nil {
			hn.refillTimer.Stop()
		}
		hn.refillTimer = time.AfterFunc(time.Until(retryAt), func() { d.hydraRefill(n) })
	}
	d.hydraMu.Unlock()
	fx.run(d)
}

// freeSlot allocates slot numbers round-robin, so a slot just closed is
// not redialed at once: the keeper runs Close and Dial requests
// concurrently, and a Dial racing the Close of the same keeper network can
// fail (or be closed) — the same race Driver.Reconnect waits out. A number
// comes back only after every other one was used; lines a reused slot's
// previous connection still had in flight are dropped by epoch (hydraLine).
func (hn *hydraNet) freeSlot() int {
	for i := 0; i < hydraSlotsPerNetwork-1; i++ {
		k := 1 + (hn.nextSlot+i)%(hydraSlotsPerNetwork-1)
		if _, used := hn.slots[k]; !used && k != hn.primary {
			hn.nextSlot = k % (hydraSlotsPerNetwork - 1)
			return k
		}
	}
	return -1
}

// standbyDialConfig is the network's own dial configuration pointed at an
// advised server (host:port; IPv6 bracketed). TLS, client certificate and
// bind address carry over: a standby must use TLS when the primary does
// (TLS_REQUIRED), and SASL EXTERNAL needs the same certificate. The
// transport does not: an advised address is a server's ordinary client
// port, so a network whose primary uses WebSocket (for example through a
// CDN that terminates it) still dials its standbys as plain TLS.
//
// A configured server (NetworkConfig.HydraServers) may instead be a
// wss://host[:port][/path] URL, for a server whose clients reach it
// through a WebSocket endpoint of its own; the port defaults to 443.
func standbyDialConfig(base keeper.DialConfig, server string) (keeper.DialConfig, error) {
	if ws, ok, err := wssServer(server); ok {
		if err != nil {
			return base, err
		}
		cfg := base
		cfg.Host, cfg.Port, cfg.WSPath = ws.Host, ws.Port, ws.WSPath
		cfg.TLS, cfg.WebSocket = true, true
		cfg.ServerName = ""
		return cfg, nil
	}
	host, portStr, err := net.SplitHostPort(server)
	if err != nil {
		return base, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 || host == "" {
		return base, fmt.Errorf("bad server advice %q", server)
	}
	cfg := base
	cfg.Host = host
	cfg.Port = port
	cfg.ServerName = ""
	cfg.WebSocket, cfg.WSPath = false, ""
	return cfg, nil
}

// wssStandby is a wss:// standby server: host, port (443 when not given)
// and upgrade path.
type wssStandby struct {
	Host   string
	Port   int
	WSPath string
}

// wssServer parses server as a wss:// URL. ok is false when server has no
// URL scheme; a scheme other than wss (hydra requires TLS) is an error.
func wssServer(server string) (wssStandby, bool, error) {
	scheme, _, found := strings.Cut(server, "://")
	if !found {
		return wssStandby{}, false, nil
	}
	if !strings.EqualFold(scheme, "wss") {
		return wssStandby{}, true, fmt.Errorf("standby server %q: only wss:// URLs are allowed (hydra requires TLS)", server)
	}
	u, err := url.Parse(server)
	if err != nil || u.Hostname() == "" {
		return wssStandby{}, true, fmt.Errorf("standby server %q: not a wss:// URL", server)
	}
	ws := wssStandby{Host: u.Hostname(), Port: 443}
	if p := u.Port(); p != "" {
		ws.Port, err = strconv.Atoi(p)
		if err != nil || ws.Port <= 0 || ws.Port > 65535 {
			return wssStandby{}, true, fmt.Errorf("standby server %q: bad port", server)
		}
	}
	if u.Path != "" && u.Path != "/" {
		ws.WSPath = u.Path
	}
	return ws, true, nil
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// ----- blob mirror, persistence and restore -----

// blobMirror resolves a logical network's blob pushes the way the keeper's
// blob store does, so they can be re-pushed to a new primary slot.
type blobMirror struct {
	entries map[string][][]byte
	order   []string
	deleted map[string]bool
}

func newBlobMirror() blobMirror {
	return blobMirror{entries: make(map[string][][]byte), deleted: make(map[string]bool)}
}

func (b *blobMirror) apply(key string, mode keeper.BlobMode, value []byte) {
	switch mode {
	case keeper.BlobModeAppend, keeper.BlobModeReplace:
		if _, ok := b.entries[key]; !ok {
			b.order = append(b.order, key)
		}
		delete(b.deleted, key)
		v := append([]byte(nil), value...)
		if mode == keeper.BlobModeAppend {
			b.entries[key] = append(b.entries[key], v)
		} else {
			b.entries[key] = [][]byte{v}
		}
	case keeper.BlobModeDelete:
		if _, ok := b.entries[key]; ok {
			delete(b.entries, key)
			for i, k := range b.order {
				if k == key {
					b.order = append(b.order[:i], b.order[i+1:]...)
					break
				}
			}
		}
		b.deleted[key] = true
	}
}

// hydraMirrorBlob records a successful PushBlob for n, if n has hydra state.
func (d *Driver) hydraMirrorBlob(n keeper.NetworkID, key string, mode keeper.BlobMode, value []byte) {
	d.hydraMu.Lock()
	if hn := d.hydra[n]; hn != nil {
		hn.blob.apply(key, mode, value)
	}
	d.hydraMu.Unlock()
}

type blobPush struct {
	key   string
	mode  keeper.BlobMode
	value []byte
}

// hydraBlobTargets returns the keeper networks a blob push for logical
// network n goes to: n's primary slot, and with hydra every standby too.
func (d *Driver) hydraBlobTargets(n keeper.NetworkID) []keeper.NetworkID {
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil {
		return []keeper.NetworkID{n}
	}
	var out []keeper.NetworkID
	if s := hn.slots[hn.primary]; s != nil {
		out = append(out, HydraSlotID(n, hn.primary))
	}
	for k, s := range hn.slots {
		if k != hn.primary && s.role == slotStandby {
			out = append(out, HydraSlotID(n, k))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] > out[j] })
	return out
}

// RepublishBlob re-pushes logical network n's resolved blob to every live
// connection of its session (see hydraBlobTargets): after a promotion,
// whose new primary connection's blob may be stale, and after a standby
// attaches, whose blob starts empty. Blocks like PushBlob; call it from the
// demux goroutine.
func (d *Driver) RepublishBlob(n keeper.NetworkID) error {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return nil
	}
	var pushes []blobPush
	for key := range hn.blob.deleted {
		pushes = append(pushes, blobPush{key: key, mode: keeper.BlobModeDelete})
	}
	sort.Slice(pushes, func(i, j int) bool { return pushes[i].key < pushes[j].key })
	for _, key := range hn.blob.order {
		for i, v := range hn.blob.entries[key] {
			mode := keeper.BlobModeAppend
			if i == 0 {
				mode = keeper.BlobModeReplace
			}
			pushes = append(pushes, blobPush{key: key, mode: mode, value: v})
		}
	}
	d.hydraMu.Unlock()
	for _, p := range pushes {
		if err := d.pushBlobWire(n, p.key, p.mode, p.value); err != nil {
			return err
		}
	}
	return nil
}

// hydraBlob is the persisted form of a logical network's hydra state.
type hydraBlob struct {
	SessionID  string          `json:"session_id"`
	AttachID   string          `json:"attach_id,omitempty"`
	Generation uint64          `json:"generation"`
	Token      string          `json:"token,omitempty"`
	Primary    int             `json:"primary"`
	Standbys   []hydraBlobSlot `json:"standbys,omitempty"`
}

type hydraBlobSlot struct {
	Slot     int    `json:"slot"`
	Server   string `json:"server"`
	AttachID string `json:"attach_id,omitempty"`
	// ResumeToken is the standby connection's own resume token (see
	// hydraSlot.resumeToken). Kept in the keeper with the attach token.
	ResumeToken string `json:"resume_token,omitempty"`
}

// PersistHydra pushes n's hydra state to its primary slot's blob ("hydra"
// key) so a resumed brain can restore it — on HydraStateChanged and after
// HydraPromoted. Blocks like PushBlob; call it from the demux goroutine.
func (d *Driver) PersistHydra(n keeper.NetworkID) error {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		d.hydraMu.Unlock()
		return nil
	}
	var value []byte
	mode := keeper.BlobModeDelete
	if hn.enabled {
		b := hydraBlob{SessionID: hn.sessionID, AttachID: hn.attachID, Generation: hn.generation, Token: hn.token, Primary: hn.primary}
		for k, s := range hn.slots {
			if k != hn.primary && s.role == slotStandby {
				b.Standbys = append(b.Standbys, hydraBlobSlot{Slot: k, Server: s.server, AttachID: s.attachID, ResumeToken: s.resumeToken})
			}
		}
		sort.Slice(b.Standbys, func(i, j int) bool { return b.Standbys[i].Slot < b.Standbys[j].Slot })
		value, _ = json.Marshal(b)
		mode = keeper.BlobModeReplace
	}
	d.hydraMu.Unlock()
	return d.PushBlob(n, hydraBlobKey, mode, value)
}

// HydraBlobPrimary reports the hydra state found in one keeper network's
// blob: the slot number it names as primary, and its generation. ok is
// false when the blob has no hydra state.
func HydraBlobPrimary(entries []keeper.BlobEntry) (slot int, generation uint64, ok bool) {
	b, ok := decodeHydraBlob(entries)
	if !ok {
		return 0, 0, false
	}
	return b.Primary, b.Generation, true
}

func decodeHydraBlob(entries []keeper.BlobEntry) (hydraBlob, bool) {
	for _, e := range entries {
		if e.Key != hydraBlobKey || len(e.Values) == 0 {
			continue
		}
		var b hydraBlob
		if json.Unmarshal(e.Values[len(e.Values)-1], &b) == nil && b.SessionID != "" {
			return b, true
		}
	}
	return hydraBlob{}, false
}

// ResumedPrimary picks, among the keeper networks a resumed brain found
// connected, the one holding logical network n's live primary: the
// connected slot whose blob names itself primary with the highest
// generation, or n itself (slot 0) when no slot carries hydra state.
// statuses is the attach-time roster (keeper.AttachClient.Networks).
func ResumedPrimary(n keeper.NetworkID, statuses []keeper.NetworkStatus) (keeper.NetworkStatus, bool) {
	var best keeper.NetworkStatus
	var bestGen uint64
	found := false
	for _, st := range statuses {
		ln, k := LogicalNetwork(st.ID)
		if ln != n || st.State != keeper.Connected {
			continue
		}
		p, gen, ok := HydraBlobPrimary(st.Blob)
		if !ok || p != k {
			continue
		}
		if !found || gen > bestGen {
			best, bestGen, found = st, gen, true
		}
	}
	if found {
		return best, true
	}
	// No connected slot holds the primary: it was lost while no brain was
	// attached (or before the previous brain re-pushed the state after a
	// takeover). Resume from the connected slot with the newest hydra state,
	// a standby: RestoreHydra waits for its promotion.
	for _, st := range statuses {
		ln, _ := LogicalNetwork(st.ID)
		if ln != n || st.State != keeper.Connected {
			continue
		}
		if _, gen, ok := HydraBlobPrimary(st.Blob); ok && (!found || gen > bestGen) {
			best, bestGen, found = st, gen, true
		}
	}
	if found {
		return best, true
	}
	for _, st := range statuses {
		if st.ID == n {
			return st, st.State == keeper.Connected
		}
	}
	return keeper.NetworkStatus{ID: n}, false
}

// RestoreHydra rebuilds logical network n's hydra state on a resumed brain
// from its primary slot's status (see ResumedPrimary) and the rest of the
// attach-time roster: the primary slot, the session and token, and every
// recorded standby slot the keeper still holds connected. Call it before
// RegisterResumedNetwork. Connected slots of n it does not restore are
// closed by HydraAfterLiveReady.
func (d *Driver) RestoreHydra(n keeper.NetworkID, primary keeper.NetworkStatus, statuses []keeper.NetworkStatus) {
	connected := map[keeper.NetworkID]keeper.NetworkStatus{}
	for _, st := range statuses {
		if ln, _ := LogicalNetwork(st.ID); ln == n && st.State == keeper.Connected {
			connected[st.ID] = st
		}
	}
	b, ok := decodeHydraBlob(primary.Blob)
	_, pk := LogicalNetwork(primary.ID)

	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil {
		hn = newHydraNet(n)
		d.hydra[n] = hn
	}
	hn.slots = map[int]*hydraSlot{}
	hn.primary = pk
	hn.slots[pk] = &hydraSlot{k: pk, role: slotPrimary, epoch: primary.Epoch}
	hn.blob = newBlobMirror()
	for _, e := range primary.Blob {
		for i, v := range e.Values {
			mode := keeper.BlobModeAppend
			if i == 0 {
				mode = keeper.BlobModeReplace
			}
			hn.blob.apply(e.Key, mode, v)
		}
	}
	awaiting := false
	if ok && b.Primary != pk {
		// Resuming from a standby: the primary was lost while no brain was
		// attached. Its promotion (HYDRA PRIMARY, still unacknowledged on
		// this or another standby) is redelivered once live; until then the
		// session waits for a takeover, like after any primary loss.
		awaiting = true
		hn.primary = b.Primary
		hn.slots = map[int]*hydraSlot{}
	}
	if ok {
		hn.enabled, hn.requested = true, true
		hn.sessionID, hn.attachID, hn.generation, hn.token = b.SessionID, b.AttachID, b.Generation, b.Token
		for _, s := range b.Standbys {
			st, live := connected[HydraSlotID(n, s.Slot)]
			if !live || s.Slot == hn.primary {
				continue
			}
			hn.slots[s.Slot] = &hydraSlot{k: s.Slot, server: s.Server, role: slotStandby, epoch: st.Epoch, attachID: s.AttachID, resumeToken: s.ResumeToken}
		}
		if awaiting && hn.slots[pk] == nil {
			hn.slots[pk] = &hydraSlot{k: pk, role: slotStandby, epoch: primary.Epoch}
		}
	}
	if awaiting {
		hn.awaiting = true
		hn.awaitOnLive = true
		hn.pendingDisc = &keeper.NetworkEventMsg{Network: n, Kind: keeper.EventDisconnected, Error: "hydra primary lost while the brain was down"}
	}
	d.hydraOrphans[n] = nil
	for id := range connected {
		if _, k := LogicalNetwork(id); hn.slots[k] == nil {
			d.hydraOrphans[n] = append(d.hydraOrphans[n], id)
		}
	}
	d.hydraMu.Unlock()
	if awaiting {
		d.setEpoch(n, 0)
	} else {
		d.setEpoch(n, primary.Epoch)
	}
}

// HydraAfterLiveReady closes slots of n a resumed brain did not restore and
// resumes refilling standbys. Writes are only allowed after LiveReady, so
// the caller runs this from the post-LiveReady half of boot.
func (d *Driver) HydraAfterLiveReady(n keeper.NetworkID) {
	d.hydraMu.Lock()
	orphans := d.hydraOrphans[n]
	delete(d.hydraOrphans, n)
	var fx hydraEffects
	if hn := d.hydra[n]; hn != nil && hn.awaitOnLive {
		// Resumed while waiting for a takeover (RestoreHydra): the wait's
		// timeout, which may close connections, only starts now.
		hn.awaitOnLive = false
		fx = hydraEffects{n: n}
		d.hydraAwaitLocked(hn, &fx, *hn.pendingDisc)
	}
	d.hydraMu.Unlock()
	for _, id := range orphans {
		_ = d.client.SendClose(id)
	}
	fx.run(d)
	d.hydraRefill(n)
}

// IsHydraPromotion reports whether a line the demux received is a HYDRA
// PRIMARY that promoted a standby: the demux re-pushes the session's state
// to the new primary (RepublishBlob, PersistHydra) before acknowledging it.
func IsHydraPromotion(raw []byte) bool {
	msg, err := irc.Parse(string(raw))
	return err == nil && msg.Command == "HYDRA" && len(msg.Params) > 0 && strings.EqualFold(msg.Params[0], "PRIMARY")
}

// CloseHydraSlots closes every connected hydra slot (k >= 1) of logical
// network n in statuses — for a network a new brain is about to dial
// afresh, whose leftover standbys belong to no session it will run. Only
// after LiveReady.
func (d *Driver) CloseHydraSlots(n keeper.NetworkID, statuses []keeper.NetworkStatus) {
	for _, st := range statuses {
		if ln, k := LogicalNetwork(st.ID); ln == n && k != 0 && st.State == keeper.Connected {
			_ = d.client.SendClose(st.ID)
		}
	}
}

// ----- status and handoff -----

// HydraSlotStatus describes one connection of a hydra session.
type HydraSlotStatus struct {
	Slot     int
	Role     string
	Server   string
	AttachID string
}

// HydraStatus is a snapshot of one logical network's hydra state.
type HydraStatus struct {
	Configured int
	Enabled    bool
	SessionID  string
	Generation uint64
	Awaiting   bool
	Advice     []string
	Slots      []HydraSlotStatus
}

// HydraStatus reports n's hydra state; ok is false if n has none.
func (d *Driver) HydraStatus(n keeper.NetworkID) (HydraStatus, bool) {
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil {
		return HydraStatus{}, false
	}
	st := HydraStatus{
		Configured: hn.target, Enabled: hn.enabled, SessionID: hn.sessionID,
		Generation: hn.generation, Awaiting: hn.awaiting, Advice: append([]string(nil), hn.advice...),
	}
	for k, s := range hn.slots {
		role := s.role.String()
		if k == hn.primary && s.role == slotPrimary {
			role = "primary"
		} else if s.role == slotPrimary {
			role = "standby"
		}
		attach := s.attachID
		if k == hn.primary {
			attach = hn.attachID
		}
		st.Slots = append(st.Slots, HydraSlotStatus{Slot: k, Role: role, Server: s.server, AttachID: attach})
	}
	sort.Slice(st.Slots, func(i, j int) bool {
		if (st.Slots[i].Role == "primary") != (st.Slots[j].Role == "primary") {
			return st.Slots[i].Role == "primary"
		}
		return st.Slots[i].Slot < st.Slots[j].Slot
	})
	return st, true
}

// HydraHandoff asks the network to promote a standby (attachID, or the
// server's choice when empty) and make the current primary a standby.
func (d *Driver) HydraHandoff(n keeper.NetworkID, attachID string) error {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil || !hn.enabled {
		d.hydraMu.Unlock()
		return fmt.Errorf("hydra is not enabled on this network")
	}
	if hn.awaiting {
		d.hydraMu.Unlock()
		return fmt.Errorf("a takeover is already in progress")
	}
	d.hydraMu.Unlock()
	line := "HYDRA HANDOFF"
	if attachID != "" {
		line += " " + attachID
	}
	return d.sendLine(n, line)
}

// ----- resend of unconfirmed messages after a takeover -----

// Commands sent through a primary that is then cut off can be lost: its
// server holds them and discards them when it isolates the primary. Losing
// them is not acceptable here, so PRIVMSG and NOTICE sent through a hydra
// primary are remembered until their echo-message copy comes back on any
// connection of the session, and those still unconfirmed when a standby
// takes over are sent again through it. Without a server-side idempotency
// key a message that did execute but whose echo reached no connection
// would be sent twice; the echo reaches every connection of the session
// (standbys included), so that needs the whole session to miss it.

var (
	// hydraEchoWindow: an unconfirmed message older than this is
	// forgotten (rejected by the server, or its echo will not come).
	hydraEchoWindow = 30 * time.Second
	// hydraResendGrace: after a promotion, echoes of messages the
	// network executed before the takeover may still be in flight;
	// wait this long before resending what is unconfirmed.
	hydraResendGrace = 1 * time.Second
)

const hydraUnackedLimit = 256

// unackedMsg is one command sent through a hydra primary and not yet
// confirmed. target is what confirmations are matched on (a channel, a
// nick); text, when set, must match too (a message's text, a KICK's
// victim). resend is the line to send again: the original without the old
// connection's label.
type unackedMsg struct {
	cmd, target string
	text        *string
	resend      string
	at          time.Time
}

func strp(s string) *string { return &s }

// hydraTracked returns the entries a line sent through a hydra primary
// adds: PRIVMSG/NOTICE/TAGMSG (confirmed by their echo, which the spec
// says MUST be resent) and the state-changing commands the spec says
// SHOULD be (confirmed by their effect). Queries — MODE or TOPIC without a
// change, WHO and the like — are not tracked: the spec never resends them.
func hydraTracked(line string) []unackedMsg {
	msg, err := irc.Parse(line)
	if err != nil || len(msg.Params) == 0 {
		return nil
	}
	delete(msg.Tags, "label") // a label belongs to its connection
	if len(msg.Tags) == 0 {
		msg.Tags = nil
	}
	msg.Raw = ""
	p := msg.Params
	one := func(target string, text *string) []unackedMsg {
		return []unackedMsg{{cmd: msg.Command, target: target, text: text, resend: msg.Wire()}}
	}
	switch msg.Command {
	case "PRIVMSG", "NOTICE", "TAGMSG":
		if (msg.Command != "TAGMSG" && len(p) < 2) || p[0] == "" {
			return nil
		}
		var out []unackedMsg
		for _, t := range strings.Split(p[0], ",") {
			if t == "" {
				continue
			}
			m := msg
			m.Params = append([]string{t}, p[1:]...)
			e := unackedMsg{cmd: msg.Command, target: t, resend: m.Wire()}
			if msg.Command != "TAGMSG" {
				e.text = strp(p[len(p)-1])
			}
			out = append(out, e)
		}
		return out
	case "JOIN":
		if p[0] == "0" {
			return nil
		}
		var keys []string
		if len(p) > 1 {
			keys = strings.Split(p[1], ",")
		}
		var out []unackedMsg
		for i, ch := range strings.Split(p[0], ",") {
			if ch == "" {
				continue
			}
			m := irc.Message{Command: "JOIN", Params: []string{ch}}
			if i < len(keys) && keys[i] != "" {
				m.Params = append(m.Params, keys[i])
			}
			out = append(out, unackedMsg{cmd: "JOIN", target: ch, resend: m.Wire()})
		}
		return out
	case "PART":
		var out []unackedMsg
		for _, ch := range strings.Split(p[0], ",") {
			if ch == "" {
				continue
			}
			m := irc.Message{Command: "PART", Params: append([]string{ch}, p[1:]...)}
			out = append(out, unackedMsg{cmd: "PART", target: ch, resend: m.Wire()})
		}
		return out
	case "TOPIC", "MODE":
		if len(p) < 2 { // a query
			return nil
		}
		return one(p[0], nil)
	case "KICK":
		if len(p) < 2 {
			return nil
		}
		return one(p[0], strp(p[1]))
	case "NICK", "INVITE":
		return one(p[0], nil)
	}
	return nil
}

// hydraNoteSent records what a line sent through n's hydra primary must
// be confirmed by (see hydraTracked).
func (d *Driver) hydraNoteSent(n keeper.NetworkID, line string) {
	entries := hydraTracked(line)
	if len(entries) == 0 {
		return
	}
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil || !hn.enabled {
		return
	}
	now := time.Now()
	hn.pruneUnacked(now)
	for _, e := range entries {
		if len(hn.unacked) >= hydraUnackedLimit {
			break
		}
		e.at = now
		hn.unacked = append(hn.unacked, e)
	}
}

func (hn *hydraNet) pruneUnacked(now time.Time) {
	i := 0
	for i < len(hn.unacked) && now.Sub(hn.unacked[i].at) > hydraEchoWindow {
		i++
	}
	hn.unacked = hn.unacked[i:]
}

// hydraNoteEchoLocked confirms the oldest unconfirmed command msg confirms,
// from any connection of the session: our own echo or state change (the
// command's visible effect), or the old primary's answer to it — an error
// numeric, or RPL_INVITING, naming the same target. The spec counts an
// answered command as confirmed.
func (d *Driver) hydraNoteEchoLocked(hn *hydraNet, msg irc.Message) {
	if len(hn.unacked) == 0 || len(msg.Params) == 0 {
		return
	}
	if isNumeric(msg.Command) {
		if (msg.Command[0] == '4' || msg.Command == "341") && len(msg.Params) >= 2 {
			d.hydraConfirmLocked(hn, "", msg.Params[1], nil)
		}
		return
	}
	d.mu.Lock()
	st := d.states[hn.n]
	self := d.currentNick[hn.n]
	d.mu.Unlock()
	if self == "" {
		self = st.Nick
	}
	cm := caseMappingOf(st)
	src := msg.Source
	if i := strings.IndexAny(src, "!@"); i >= 0 {
		src = src[:i]
	}
	p := msg.Params
	switch msg.Command {
	case "NICK":
		// Confirmed by the change, from our old nick (already updated or not).
		d.hydraConfirmLocked(hn, "NICK", p[0], nil)
		return
	}
	if !cm.Equal(src, self) {
		return
	}
	switch msg.Command {
	case "PRIVMSG", "NOTICE":
		if len(p) >= 2 {
			d.hydraConfirmLocked(hn, msg.Command, p[0], strp(p[len(p)-1]))
		}
	case "TAGMSG", "JOIN", "PART", "TOPIC", "MODE":
		d.hydraConfirmLocked(hn, msg.Command, p[0], nil)
	case "KICK":
		if len(p) >= 2 {
			d.hydraConfirmLocked(hn, "KICK", p[0], strp(p[1]))
		}
	}
}

func isNumeric(cmd string) bool {
	return len(cmd) == 3 && cmd[0] >= '0' && cmd[0] <= '9' && cmd[1] >= '0' && cmd[1] <= '9' && cmd[2] >= '0' && cmd[2] <= '9'
}

// hydraConfirmLocked drops the oldest unconfirmed command to target
// (matching cmd and text too, when given). A KICK names a list of victims;
// any of them matches.
func (d *Driver) hydraConfirmLocked(hn *hydraNet, cmd, target string, text *string) {
	d.mu.Lock()
	cm := caseMappingOf(d.states[hn.n])
	d.mu.Unlock()
	for i, u := range hn.unacked {
		if cmd != "" && u.cmd != cmd {
			continue
		}
		if !cm.Equal(u.target, target) {
			continue
		}
		if text != nil && u.text != nil && *u.text != *text {
			if u.cmd != "KICK" || !containsFold(strings.Split(*u.text, ","), *text, cm) {
				continue
			}
		}
		hn.unacked = append(hn.unacked[:i], hn.unacked[i+1:]...)
		return
	}
}

func containsFold(list []string, s string, cm irc.CaseMapping) bool {
	for _, v := range list {
		if cm.Equal(v, s) {
			return true
		}
	}
	return false
}

// hydraFlushAfterPromotion releases the writes held across a takeover, in
// the order the spec asks for: first the messages sent before the
// promotion that are still unconfirmed, in their original order, then the
// commands queued while waiting (and any written since). Labels and other
// tags of resent messages are not carried over: they belonged to the old
// connection.
func (d *Driver) hydraFlushAfterPromotion(n keeper.NetworkID, promotedAt time.Time, gen uint64) {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil || !hn.flushing || hn.awaiting || hn.stopped || hn.generation != gen {
		d.hydraMu.Unlock()
		return
	}
	var lines []string
	var keep []unackedMsg
	resent := 0
	for _, u := range hn.unacked {
		if u.at.Before(promotedAt) {
			lines = append(lines, u.resend)
			resent++
		} else {
			keep = append(keep, u)
		}
	}
	hn.unacked = keep
	lines = append(lines, hn.queue...)
	hn.queue = nil
	d.hydraMu.Unlock()
	if resent > 0 {
		d.notice(n, "resending %d command(s) the previous primary may not have executed", resent)
	}
	for {
		for _, l := range lines {
			d.sendDirect(n, l)
		}
		d.hydraMu.Lock()
		if len(hn.queue) == 0 || hn.awaiting {
			if !hn.awaiting {
				hn.flushing = false
			}
			d.hydraMu.Unlock()
			return
		}
		lines, hn.queue = hn.queue, nil
		d.hydraMu.Unlock()
	}
}

// sendDirect is sendLine without the hydra hold, for the flush that ends it.
func (d *Driver) sendDirect(n keeper.NetworkID, line string) {
	gobnclog.IRC(d.log, d.peerLabel(n), ">>", line)
	d.hydraNoteSent(n, line)
	_ = d.client.SendWrite(d.wire(n), line)
}

// hydraReconnectConfig picks the dial configuration for the next reconnect
// attempt of n: the configured server first, then, one per attempt, the
// servers of the advice in force when the last session ended. Seen against
// ircu3: with the configured leaf down, a lost session reconnected to it
// alone for 56 s while four other servers were up.
func (d *Driver) hydraReconnectConfig(n keeper.NetworkID, base keeper.DialConfig) keeper.DialConfig {
	d.hydraMu.Lock()
	hn := d.hydra[n]
	if hn == nil || len(hn.fallback) == 0 {
		d.hydraMu.Unlock()
		return base
	}
	i := hn.fallbackIdx % (1 + len(hn.fallback))
	hn.fallbackIdx++
	var srv string
	if i > 0 {
		srv = hn.fallback[i-1]
	}
	d.hydraMu.Unlock()
	if srv == "" {
		return base
	}
	cfg, err := standbyDialConfig(base, srv)
	if err != nil {
		return base
	}
	if d.log != nil {
		d.log.Info("hydra: reconnecting through an advised server", "network", d.peerLabel(n), "server", srv)
	}
	return cfg
}

// SeedHydraSeen marks msgids (oldest first) as already delivered for n —
// on a resumed brain, from the history the previous one stored. The seen
// set is otherwise per brain process: a message the previous brain
// delivered from one connection, whose copy on another connection it had
// not yet acknowledged, would come through again after the restart.
func (d *Driver) SeedHydraSeen(n keeper.NetworkID, msgids []string) {
	d.hydraMu.Lock()
	defer d.hydraMu.Unlock()
	hn := d.hydra[n]
	if hn == nil {
		return
	}
	for _, id := range msgids {
		hn.seenBefore(id)
	}
}

// hydraResumeDecideLocked follows a resumed primary's replay batch and
// decides, on the first line after its end, whether the resumed session
// is a hydra session: HYDRA SESSION there says it is (handled as usual),
// anything else that it is not. It returns the notice for the latter.
// Caller holds d.hydraMu.
func (hn *hydraNet) hydraResumeDecideLocked(msg irc.Message) string {
	if msg.Command == "BATCH" {
		ref := msg.Param(0)
		switch {
		case strings.HasPrefix(ref, "+") && strings.EqualFold(msg.Param(1), "draft/resume-0.6"):
			hn.resumeBatch, hn.resumeBatchEnded = ref[1:], false
			return ""
		case hn.resumeBatch != "" && ref == "-"+hn.resumeBatch:
			hn.resumeBatch, hn.resumeBatchEnded = "", true
			return ""
		}
	}
	if !hn.resumeBatchEnded {
		return ""
	}
	hn.resumeBatchEnded = false
	if !hn.resumedPrimary {
		return ""
	}
	if msg.Command == "HYDRA" && strings.EqualFold(msg.Param(0), "SESSION") {
		return ""
	}
	hn.resumedPrimary = false
	return "the resumed session is not a hydra session; running without standbys until the next registration"
}
