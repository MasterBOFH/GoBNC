package session

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/brain"
	"github.com/MasterBOFH/GoBNC/internal/caps"
	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	gobnclog "github.com/MasterBOFH/GoBNC/internal/log"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/internal/version"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// Downlink is the session's view of a connected client.
type Downlink interface {
	ID() ClientID
	Caps() map[string]bool
	HasCap(name string) bool
	ClearCap(name string)
	// HasSeenCap/MarkSeenCap track caps already advertised via CAP LS/NEW,
	// distinct from HasCap/ClearCap (which track negotiated/enabled caps).
	// Used to avoid re-announcing a cap as CAP NEW right after attach when
	// it was already included in the client's initial CAP LS reply.
	HasSeenCap(name string) bool
	MarkSeenCap(name string)
	// ClearSeenCap forgets a cap advertised earlier, so a later CAP NEW
	// for it (after a CAP DEL) is announced again.
	ClearSeenCap(name string)
	Send(msg irc.Message) error
	Close() error
	// RemoteAddr returns the client's peer IP (no port), used only for the
	// connect-notice broadcast (see Session.Attach). Empty if unknown.
	RemoteAddr() string
}

// ChannelState is per-channel cached state.
type ChannelState struct {
	Name  string
	Key   string // channel key (+k), persisted for auto-rejoin
	Topic string
	Modes *irc.ChannelModes
	// Members is only ever a genuine, confirmed roster once RosterKnown is
	// true — see RosterKnown's own doc comment. Folded nick → present
	// (details in Session.users).
	Members map[string]struct{}
	// RosterKnown is false from the moment a ChannelState is created
	// (stateJOINLocked's fresh-channel branch, or seedChannelLocked on
	// resume) until a real RPL_ENDOFNAMES (366) confirms Members reflects
	// an actual server-reported roster, not just self. A resumed channel
	// in particular starts with only self in Members (the blob never
	// carried a roster — see seedChannelLocked's doc comment), so without
	// this flag Session.Attach would hand a newly-attaching client a
	// self-only 353 as if it were the real thing. Attach checks this and
	// withholds 353/366 until it's true, relying on the real reply
	// (state366Locked sets it) to reach that already-attached client the
	// ordinary way once it arrives, rather than fabricating an interim
	// answer.
	RosterKnown bool

	// Channel metadata (chanmeta.go). ModesKnown: a 324 set Modes' flags and arguments (live MODE
	// lines alone are deltas on an unknown set). TopicKnown: Topic is the channel's topic, ""
	// meaning none set (332, 331, a live TOPIC, or our JOIN's burst without 332). TopicSetter and
	// TopicTime (unix seconds) come from 333 or a live TOPIC; Created from 329. A resumed channel
	// starts with none of it known.
	ModesKnown  bool
	TopicKnown  bool
	TopicSetter string
	TopicTime   int64
	Created     int64
	// joinBurst: our JOIN's burst is still arriving (its 366 without a 332 means no topic).
	joinBurst bool
}

// Session is one network: one uplink, many downlinks.
//
// Layout of this package:
//   - upstream.go / state_*.go — ingest and cache traffic from the IRC server
//   - replay.go / downstream.go — attach burst and client→uplink forwarding
//   - user.go — nick/user/host cache
type Session struct {
	Network store.Network
	log     *slog.Logger
	store   *store.Store
	hist    *history.Store
	driver  *brain.Driver
	netID   keeper.NetworkID
	tracker *RequestTracker
	// ctcp holds the shared (server-wide) relay/edge/disable settings for
	// incoming CTCP PING/VERSION/other requests. Nil-safe: a Session that
	// never had SetCTCPConfig called (e.g. most existing tests) behaves as
	// if every mode were CTCPModeRelay, matching pre-CTCP-feature behavior.
	ctcp *CTCPConfig

	// busMu serialises state changes with module event emission and snapshots; see bus.go
	// for what it covers. Lock order: busMu before mu, never the reverse.
	busMu  sync.Mutex
	sinks  map[uint64]sinkEntry // guarded by busMu
	busSeq uint64               // guarded by busMu; seq of the last emitted line event
	// stateHook is told the network state (wire.NetConnecting/NetRegistered/NetDisconnected)
	// whenever it changes; see SetStateHook. uplinkDown is true from HandleDisconnect until
	// the next uplink line. uplinkLive is true from a connection's first line until
	// HandleDisconnect: a dial failure that arrives while it is set is stale (HandleDialFailure).
	stateHook  func(state string)
	uplinkDown bool
	uplinkLive bool
	// The Server buffer's State rows (server_rows.go), guarded by mu: stateRowUp says the last
	// row stored was a connect or registration, stateRowState / stateRowTime name the latest row.
	// stateMsgState / stateMsg are the latest state change told to the state hook and its reason.
	stateRowUp    bool
	stateRowState string
	stateRowTime  string
	stateMsgState string
	stateMsg      string

	mu       sync.RWMutex
	self     *User
	users    map[string]*User         // folded nick → user
	channels map[string]*ChannelState // folded name
	// pendingJoinKeys remembers keys from client JOIN until the uplink self-JOIN
	// confirms the channel (so refused joins are not persisted for auto-rejoin).
	pendingJoinKeys map[string]string // folded name → key (may be "")
	// pendingNamesRefresh holds channel names SeedFromBlob just seeded from
	// the blob, awaiting RefreshResumedChannelNames — see SeedFromBlob's
	// doc comment for why the actual uplink write can't happen from
	// SeedFromBlob itself.
	pendingNamesRefresh []string
	// namesResync: channels whose NAMES reply answers ResyncChannels (a
	// hydra takeover), by folded name; see hydra_resync.go.
	namesResync map[string]*namesResync
	// rosterDone lists channels (folded) whose roster a 366 just confirmed, for the module
	// state/members event (emitRosterDoneLocked).
	rosterDone []string
	// metaDone lists channels (folded) whose modes or topic a reply just made known or changed,
	// for the module state/channel event (emitChannelMetaLocked). pendingChannelMeta is the
	// channel_meta fetch queue RefreshChannelMeta drains, one channel per call (chanmeta.go).
	metaDone           []string
	pendingChannelMeta []channelMetaFetch
	// pendingUserHostRefresh mirrors pendingNamesRefresh for
	// RefreshSelfUserHost — true when SeedFromBlob left self.Host unknown.
	pendingUserHostRefresh bool
	// pendingUModeRefresh mirrors pendingNamesRefresh for RefreshSelfUModes
	// — true after SeedFromBlob, because the blob never carried usermodes
	// (a live session learns them from the uplink's own `:nick MODE nick
	// +modes` during registration, which a resumed attach never replays).
	pendingUModeRefresh bool
	// lastWHO is when a WHO/WHOX reply last named each channel (folded), whoever asked —
	// PollWHO polls only a channel nobody polled within its interval (whopoll.go).
	lastWHO map[string]time.Time
	// lastPollWHO is when PollWHO last sent a WHOX of its own (its pacing).
	lastPollWHO time.Time
	// whoNamed lists channels (folded) a WHO/WHOX reply named since the last RPL_ENDOFWHO;
	// at the end their members go to modules as a state/members event (emitRosterDoneLocked).
	whoNamed []string
	// silence is the server's SILENCE list (silence.go); silenceReply collects a list reply
	// (271s) until its 272, silenceReplyOurs says one of those 271s named our own list, and
	// silenceDirty marks a change not yet emitted to modules.
	silence          []string
	silenceReply     []string
	silenceReplyOurs bool
	silenceDirty     bool
	// features is the module-only state this Session keeps (StateFeatures; features.go).
	features atomic.Uint32
	// writeHook, when set (tests), receives uplink writes instead of the driver.
	writeHook func(irc.Message) error
	downlinks map[ClientID]Downlink
	isupport  *irc.ISUPPORT
	upCaps    map[string]bool
	// upSASLAvailable / upSASLMechs track whether the uplink currently
	// offers sasl at all (CAP LS/NEW/DEL, post-registration too) — the
	// Session-owned equivalent of internal/uplink.Uplink's own
	// saslAvailable/saslMechs fields, needed because registration.State's
	// Offered map is frozen at registration completion (see HandleLine's
	// CAP interpretation for why this has to live here now instead).
	upSASLAvailable bool
	upSASLMechs     []string
	// saslOffer is the CAP token advertised for passthrough SASL ("" if none).
	saslOffer      string
	saslWaiters    []ClientID
	saslReqPending bool
	saslClient     ClientID // downlink mid AUTHENTICATE exchange
	// bouncerSASLPending / bouncerSASLFailed track the bouncer's own
	// (Network.SASL) attempt: pending from the moment the bouncer is
	// committed to an exchange (its sasl CAP REQ post-registration, the
	// CAP ACK during registration) until the outcome numeric; failed
	// once an attempt ended in 904/905/906 or could never start (no
	// usable mechanism), cleared by any later successful login. Together
	// they decide who owns the uplink's sasl — see bouncerOwnsSASLLocked.
	bouncerSASLPending bool
	bouncerSASLFailed  bool
	loggedIn           bool     // true after RPL_LOGGEDIN until RPL_LOGGEDOUT
	rpl002             []string // params after nick
	rpl003             []string
	rpl004             []string
	uplinkServer       string // source prefix from uplink 001 when known
	ircd               string // detected IRCd family (irc.IRCd*)
	registered         bool   // true after uplink OnRegistered until OnDisconnect
	// gotWelcome tracks 001 pre-registration, mirroring
	// registration.State.GotWelcome — completeRegistration is only ever
	// triggered by 376/422 after 001 has actually been seen, matching
	// registration.Step's own guard (see HandleRegistrationLine).
	gotWelcome bool
	// lastNickErrorLine / hasLastNickErrorLine stash the most recent
	// 432/433/437 seen pre-registration, surfaced by HandleDisconnect only
	// when it turns out to be the terminal one (see HandleRegistrationLine's
	// "432", "433", "437" case).
	lastNickErrorLine    irc.Message
	hasLastNickErrorLine bool
	// lineSeq is the keeper.LineMsg.Seq of whatever line HandleLine is
	// currently dispatching, read via currentLineSeq() by maybeStoreHistory's
	// HandleMessage call sites to give a stored message a stable,
	// replay-safe identity — see store.Message.KeeperSeq's doc comment.
	// Safe as ambient per-Session state, not an explicit parameter threaded
	// through HandleMessage, because only one goroutine ever drives a given
	// Session's HandleLine calls (internal/server's demux — see its own
	// doc comment) and each is fully synchronous before the next begins.
	lineSeq uint64
	// awaitingUplink marks downlinks that attached before uplink registration
	// finished and should receive live/buffered registration traffic.
	awaitingUplink map[ClientID]bool
	// awaitingNick is, per awaiting downlink, the nick the last 001 it saw
	// (the synthetic pending welcome or a relayed real one) told it is its
	// own. When the real 001 assigns a different nick (the configured one
	// was taken), the downlink gets a self-NICK first: clients take their
	// nick from the first 001 and ignore the nick in a later one, so
	// without it they keep addressing their own nick wrongly (MODE oldnick
	// +i → 502). Entries live exactly as long as the awaitingUplink ones.
	awaitingNick map[ClientID]string
	// regBuffer holds client-visible registration lines until uplink is registered
	// (for mid-registration attach catch-up).
	regBuffer []irc.Message
	// readMarkers is an in-memory fallback when store is nil or network ID unset.
	readMarkers map[string]string
	// playbackCursors is an in-memory fallback for legacy attach playback watermarks.
	playbackCursors map[string]string
	// selfEcho maps uplink label → client label for PRIVMSG/NOTICE/TAGMSG when
	// the uplink has labeled-response + echo-message (bouncer-owned upstream labels).
	selfEcho    map[string]pendingSelfEcho
	selfEchoSeq uint64
	// heldUntilReg queues client→uplink commands received after a synthetic 001
	// but before the uplink finishes registration (avoids 451 / stuck solicitous).
	heldUntilReg []heldClientMsg
	// heldFlushing is true while flushHeldAfterRegister is draining the queue.
	heldFlushing bool
	// heldFlushCancel fingerprints the client already re-sent during flush;
	// flush must not also forward them.
	heldFlushCancel map[ClientID]map[string]struct{}
	// heldFlushSent fingerprints recently forwarded by flush; a matching client
	// re-send after the real 001 is dropped once (see heldFlushSentTTL).
	heldFlushSent map[ClientID]map[string]time.Time
	// Uplink resume (uplink_resume.go): resuming while clients are held
	// across a resumable drop, heldResume those clients, resumeSnap what
	// they were last shown. resumedThisReg: the registration under way
	// resumed the session (RESUME SUCCESS). replaying: registered, the
	// replay not yet settled; resumeBatch its batch reference;
	// replayTimer settles it if its end never comes. resumableHook
	// overrides uplinkResumable in tests.
	resuming       bool
	heldResume     map[ClientID]bool
	resumeSnap     *resumeSnapshot
	resumedThisReg bool
	replaying      bool
	resumeBatch    string
	replayTimer    *time.Timer
	resumableHook  func() bool
	// admin handles the in-band BNC IRC command (nil if unset).
	admin AdminFunc
	// debugRegistry routes this network's raw traffic / log lines to
	// clients that opted in via /bnc debug (nil if unset — matches admin's
	// own nil-safe fallback for test/harness paths that never wire it up).
	// debugTargets tracks the live subscription per requesting downlink,
	// so /bnc debug off and Detach can find the exact same DebugTarget
	// instance to unsubscribe (see debug.go).
	debugRegistry *gobnclog.DebugRegistry
	debugTargets  map[ClientID]*sessionDebugTarget
}

// pendingSelfEcho correlates an uplink-labeled self-echo with the originating client.
type pendingSelfEcho struct {
	Client ClientID
	Label  string
}

// heldClientMsg is a client command waiting for uplink registration.
type heldClientMsg struct {
	Client ClientID
	Msg    irc.Message
}

// AdminFunc runs a BNC management command and returns NOTICE text lines.
type AdminFunc func(args []string) (lines []string, err error)

// New creates a session bound to one network's slice of a shared
// *brain.Driver — driver serves every network internal/server holds in this
// process (see docs/keeper-design.md's one-Driver-per-process shape), so
// unlike the old *uplink.Uplink (one instance per network, constructed and
// owned by the Session itself), driver is handed in already live and
// running; Session only ever addresses it by netID.
func New(net store.Network, st *store.Store, hist *history.Store, log *slog.Logger, driver *brain.Driver) *Session {
	if log == nil {
		log = slog.Default()
	}
	self := &User{
		Nick:   net.Nick,
		User:   net.Username,
		UModes: make(map[byte]bool),
	}
	users := map[string]*User{
		irc.CaseRFC1459.Canonical(net.Nick): self,
	}
	return &Session{
		Network:         net,
		log:             log,
		store:           st,
		hist:            hist,
		driver:          driver,
		netID:           keeper.NetworkID(net.ID),
		tracker:         NewRequestTracker(),
		self:            self,
		users:           users,
		channels:        make(map[string]*ChannelState),
		pendingJoinKeys: make(map[string]string),
		downlinks:       make(map[ClientID]Downlink),
		awaitingUplink:  make(map[ClientID]bool),
		awaitingNick:    make(map[ClientID]string),
		isupport:        irc.NewISUPPORT(),
		upCaps:          make(map[string]bool),
		debugTargets:    make(map[ClientID]*sessionDebugTarget),
	}
}

// SetAdmin registers the handler for the IRC BNC command.
func (s *Session) SetAdmin(fn AdminFunc) { s.admin = fn }

// SetDebugRegistry wires the process-wide /bnc-debug routing table onto
// this session (mirrors SetAdmin's own post-construction wiring pattern —
// see internal/server.registerNetworkLocked). nil is a valid, silent
// default: handleBNCDebug reports "debug unavailable" the same way
// handleBNC already does for a nil admin, matching the class of test/
// harness paths that construct a Session without ever calling this.
func (s *Session) SetDebugRegistry(reg *gobnclog.DebugRegistry) { s.debugRegistry = reg }

// NetworkID returns the keeper.NetworkID this session's uplink is addressed
// by on the shared Driver.
func (s *Session) NetworkID() keeper.NetworkID { return s.netID }

// GracefulQuit asks the driver to flush paced sends and QUIT (bounded by ctx).
func (s *Session) GracefulQuit(ctx context.Context, reason string) {
	if s.driver == nil {
		return
	}
	if reason == "" {
		reason = version.QuitMessage()
	}
	s.driver.WaitFloodDrained(ctx, s.netID)
	var timeout time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		if d := time.Until(deadline); d > 0 {
			timeout = d
		}
	}
	_ = s.driver.QuitNetwork(s.netID, reason, timeout)
}

// SetRegisteredForTest marks the session as uplink-registered (tests only).
func (s *Session) SetRegisteredForTest(v bool) {
	s.mu.Lock()
	s.registered = v
	s.mu.Unlock()
}

// SetUpCapsForTest sets the cached uplink capability map (tests only).
func (s *Session) SetUpCapsForTest(m map[string]bool) {
	s.mu.Lock()
	s.upCaps = m
	s.mu.Unlock()
}

// ApplyNetworkConfig stores network settings for the next uplink (re)connect
// and updates the driver's registration config for the next attempt (cfg is
// the resolved brain.NetworkConfig — SASL's HasClientCert in particular
// needs disk/TLS-config resolution Session has no access to, so the caller
// (internal/server, which already resolves this once at network start)
// builds it). Does not drop the current connection or redrive registration
// on it — the new settings take effect on the next Reconnect/redial, same
// as internal/uplink.Uplink.SetNetwork's config-only side; flood pacing
// applies immediately.
func (s *Session) ApplyNetworkConfig(n store.Network, cfg brain.NetworkConfig) {
	s.mu.Lock()
	s.Network = n
	s.mu.Unlock()
	if s.driver == nil {
		return
	}
	s.driver.SetFloodParams(s.netID, brain.FloodParams{Burst: n.FloodBurst, Rate: n.FloodRate, Lines: n.FloodLines})
	s.driver.UpdateNetworkConfig(s.netID, cfg)
}

// DownlinkCount returns the number of attached IRC clients on this network (module virtual
// clients are not counted).
func (s *Session) DownlinkCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, d := range s.downlinks {
		if !isVirtual(d) {
			n++
		}
	}
	return n
}

// Registered reports whether the uplink has completed welcome (001).
func (s *Session) Registered() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.registered
}

// pushBlob pushes one derived state entry to the keeper's blob store for
// this network, via the shared Driver — best-effort, logged on failure,
// never fatal to the caller's own processing (matching WriteMessage's own
// nil-driver tolerance). Must be called without s.mu held: Driver.PushBlob
// is a blocking wire round trip, and holding a lock this broad across one
// would stall every other access to this Session for its duration — see
// applyState's own doc comment for the established pattern this follows.
func (s *Session) pushBlob(key string, mode keeper.BlobMode, value []byte) {
	if s.driver == nil {
		return
	}
	if err := s.driver.PushBlob(s.netID, key, mode, value); err != nil {
		s.log.Warn("PushBlob", "key", key, "err", err)
	}
}

// currentLineSeq returns the keeper.LineMsg.Seq HandleLine is currently
// dispatching — see currentLineSeq's field doc comment.
func (s *Session) currentLineSeq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lineSeq
}

// Name returns the network name.
func (s *Session) Name() string { return s.Network.Name }

// Nick returns current nick.
func (s *Session) Nick() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.self == nil {
		return ""
	}
	return s.self.Nick
}

// Self returns the cached User for our uplink nick.
func (s *Session) Self() *User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.self
}

// SelfPrefix returns nick!user@host from cached self identity.
func (s *Session) SelfPrefix() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.self == nil {
		return ""
	}
	return s.self.Prefix()
}

// HasUpCap reports whether the uplink currently has name negotiated —
// Session's own copy, kept current by HandleRegistered and HandleLine's CAP
// ACK/DEL interpretation, replacing internal/uplink.Uplink.HasCap now that
// there's no Uplink instance to ask.
func (s *Session) HasUpCap(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.upCaps[name]
}

// WriteMessage sends msg to the uplink, flood-paced — replaces
// internal/uplink.Uplink.WriteMessage, routed through the shared Driver
// instead of a per-network raw connection. Uses Wire so a parsed client Raw
// body is preserved; only the tag prefix changes.
func (s *Session) WriteMessage(msg irc.Message) error {
	if s.writeHook != nil {
		return s.writeHook(msg)
	}
	if s.driver == nil {
		return fmt.Errorf("uplink not ready")
	}
	return s.driver.WriteRaw(s.netID, msg.Wire())
}

// Fold is name under the network's CASEMAPPING — the key history and modules use for a buffer
// (the Server buffer's excepted: see bufferKey).
func (s *Session) Fold(name string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isupport.CaseMapping.Canonical(name)
}

// bufferKey is the key of a buffer a module names (wire.BufferKey): "*" for the Server buffer.
func (s *Session) bufferKey(name string) string { return wire.BufferKey(s.Fold, name) }

// CaseMapping is the network's ISUPPORT CASEMAPPING.
func (s *Session) CaseMapping() irc.CaseMapping {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isupport.CaseMapping
}

// JoinedChannels lists the channels we are in (display names), sorted by key.
func (s *Session) JoinedChannels() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.channels))
	for k := range s.channels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, s.channels[k].Name)
	}
	return out
}

// SetStateHook installs fn to be called (outside Session's locks) with the new network state
// each time the uplink starts connecting, finishes registration or goes down.
func (s *Session) SetStateHook(fn func(state string)) {
	s.mu.Lock()
	s.stateHook = fn
	s.mu.Unlock()
}

// State is the network's state: registered, connecting, or disconnected.
func (s *Session) State() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.networkStateLocked()
}

func (s *Session) notifyState(state string) {
	s.mu.RLock()
	fn := s.stateHook
	s.mu.RUnlock()
	if fn != nil {
		fn(state)
	}
}

// SetCTCPConfig installs the shared (server-wide) CTCP relay/edge/disable
// settings this Session consults on every incoming CTCP request. Called
// once at construction (internal/server.registerNetworkLocked); the
// pointed-to CTCPConfig is updated in place on rehash, so no further calls
// are needed per Session afterward.
func (s *Session) SetCTCPConfig(c *CTCPConfig) {
	s.mu.Lock()
	s.ctcp = c
	s.mu.Unlock()
}

func (s *Session) flushTrackerWrites() {
	for _, m := range s.tracker.TakeReady() {
		_ = s.WriteMessage(m)
	}
}

// OfferedCaps returns capabilities currently available to downlinks.
func (s *Session) OfferedCaps() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := caps.Offered(s.upCaps)
	if s.saslOffer != "" {
		out = append(out, s.saslOffer)
	}
	return out
}

// User returns a cached user by nick (nil if unknown).
func (s *Session) User(nick string) *User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.users[s.isupport.CaseMapping.Canonical(nick)]
}
