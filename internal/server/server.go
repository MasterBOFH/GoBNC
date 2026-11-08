// Package server wires store, sessions, the shared keeper/brain uplink, and
// downlink.
package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/brain"
	"github.com/MasterBOFH/GoBNC/internal/config"
	"github.com/MasterBOFH/GoBNC/internal/control"
	"github.com/MasterBOFH/GoBNC/internal/daemon"
	"github.com/MasterBOFH/GoBNC/internal/downlink"
	"github.com/MasterBOFH/GoBNC/internal/history"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/keeperboot"
	gobnclog "github.com/MasterBOFH/GoBNC/internal/log"
	"github.com/MasterBOFH/GoBNC/internal/module"
	"github.com/MasterBOFH/GoBNC/internal/session"
	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/internal/version"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// Server is the bouncer process.
type Server struct {
	cfg         config.Config
	cfgPath     string // bootstrap JSON path for REHASH / SIGHUP
	log         *slog.Logger
	logSink     *gobnclog.Sink
	logCons     io.Writer // console writer for log Reload (default stderr)
	debugCons   bool      // serve -debug: keep console at debug across rehash
	daemonLog   bool      // resolve empty log_file to state-dir default
	store       *store.Store
	hist        *history.Store
	ctcpCfg     *session.CTCPConfig
	mu          sync.RWMutex
	sess        map[string]*session.Session
	sessByNetID map[keeper.NetworkID]*session.Session
	runCtx      context.Context
	wg          sync.WaitGroup
	cancel      context.CancelFunc

	// keeperClient / driver are the one shared attach and one shared
	// Driver every session on this process addresses by its own
	// keeper.NetworkID — internal/keeper and internal/brain were designed
	// for one connection serving every network a process holds, not one
	// attach per network (see docs/keeper-design.md). Set up once in Run,
	// via internal/keeperboot.
	keeperClient *keeper.AttachClient
	driver       *brain.Driver

	// resumedAtBoot records, for Run's initial startNetworkLocked pass
	// only, which networks the keeper already held live at attach time
	// (from keeperClient.Networks) — see startNetworkLocked's own comment
	// for why those must skip Dial. Each entry is deleted as it's
	// consumed, so a later admin-triggered StartNetworkByName/
	// ReconnectNetwork for the same network always dials for real.
	resumedAtBoot map[keeper.NetworkID]bool
	// resumePrimary maps a logical network to the keeper network holding
	// its live primary connection at attach time — itself, or a hydra
	// slot (brain.ResumedPrimary). Its Blob is what the network resumes
	// from. Built with resumedAtBoot.
	resumePrimary map[keeper.NetworkID]keeper.NetworkStatus

	certs *certHolder
	dl    *downlink.Listener

	// modules is the module socket server (startModules); modulesReady is set once
	// SendLiveReady went out (markModulesReady).
	modules      atomic.Pointer[module.Server]
	modulesReady atomic.Bool
	// moduleOps names modules with a start/stop/restart/reload in progress (moduleOpsMu).
	moduleOpsMu sync.Mutex
	moduleOps   map[string]bool

	// shutdownKind is set by runReloadHandoff/RequestDie before canceling
	// runCtx so cmd/gobnc knows whether to stop the keeper after Run
	// returns. Zero means an ordinary stop (keeper stays). Reload no longer
	// needs cmd/gobnc to spawn anything post-Run — runReloadHandoff already
	// did that, and only cancels once the handoff is confirmed.
	shutdownKind shutdownKind

	// reloadExe backs runReloadHandoff's spawn of a replacement brain — set
	// once via SetReloadConfig, from runServe, mirroring
	// SetConfigPath/SetLogSink. Must be the exe path resolved once at this
	// process's own startup, not re-resolved via os.Executable() here (see
	// daemon.SpawnReplacement's doc comment on why: that resolution can
	// fail on FreeBSD once the on-disk binary has since been rebuilt).
	reloadExe string

	// pendingHandoff is non-nil only while a runReloadHandoff call is in
	// flight, bridging it to the replacement's later CmdReloadHandoff
	// request on a different connection. See reloadHandoff's own doc
	// comment.
	pendingHandoff *reloadHandoff

	// isReloadHandoffChild is set (via SetReloadHandoffChild) only on a
	// process that was itself spawned by another brain's runReloadHandoff
	// and already confirmed the handoff — see bootstrapKeeper's use of it.
	isReloadHandoffChild bool
}

type shutdownKind int

const (
	shutdownStop shutdownKind = iota
	shutdownReload
	shutdownDie
)

// New opens the DB and prepares sessions.
func New(cfg config.Config, log *slog.Logger) (*Server, error) {
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		return nil, err
	}
	hist := history.NewWithLimits(st, cfg.ChatHistoryMax, cfg.LegacyPlaybackMax)
	hist.SetLogger(log)
	ctcpCfg := session.NewCTCPConfig(
		session.CTCPMode(cfg.CTCPPing),
		session.CTCPMode(cfg.CTCPVersion),
		session.CTCPMode(cfg.CTCPOther),
	)
	return &Server{
		cfg:         cfg,
		log:         log,
		store:       st,
		hist:        hist,
		ctcpCfg:     ctcpCfg,
		sess:        make(map[string]*session.Session),
		sessByNetID: make(map[keeper.NetworkID]*session.Session),
		certs:       &certHolder{},
	}, nil
}

// bootstrapKeeper finds or starts the keeper process and attaches to it,
// mirroring cmd/brain-register-demo's own bootstrap exactly — this is the
// real bouncer's first caller of internal/keeperboot, closing the gap
// deliberately left open since keeperboot was built (see its package doc).
//
// Deliberately does NOT send LiveReady itself: that must wait until every
// network Run is about to start has already been registered (session
// created, driver.RegisterNetwork/sessByNetID populated) — see Run's own
// comment on why. Attach's own Hello/HelloAck handshake (inside
// keeperboot.EnsureRunning) is what populates res.Client.Networks, and
// that already happens before LiveReady is ever sent, so resumedAtBoot is
// accurate regardless of when LiveReady itself goes out.
func (s *Server) bootstrapKeeper(ctx context.Context) error {
	bootCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	opts := keeperboot.Options{
		Hello:  keeper.HelloMsg{Mode: keeper.ModeLive},
		Logger: s.log,
	}

	var res keeperboot.Result
	var err error
	s.mu.RLock()
	handoffChild := s.isReloadHandoffChild
	s.mu.RUnlock()
	if handoffChild {
		// This process already confirmed, via its own -reload-handoff
		// sequence in cmd/gobnc, that its predecessor detached before
		// telling this process to go ahead — see SetReloadHandoffChild's
		// doc comment for why that means AttachAfterHandoff, not
		// EnsureRunning: this process already knows for certain a keeper
		// is alive, so EnsureRunning's "maybe spawn a second keeper"
		// fallback would be actively wrong here, not just unnecessary.
		var client *keeper.AttachClient
		client, err = keeperboot.AttachAfterHandoff(bootCtx, opts)
		if err == nil {
			res = keeperboot.Result{Client: client}
		}
	} else {
		res, err = keeperboot.EnsureRunning(bootCtx, opts)
	}
	if err != nil {
		return fmt.Errorf("keeperboot: %w", err)
	}
	if res.Spawned {
		s.log.Info("spawned a new keeper", "pid", res.KeeperPID)
	} else {
		s.log.Info("attached to an existing keeper")
	}
	s.keeperClient = res.Client
	s.driver = brain.NewDriver(s.keeperClient, brain.WithLogger(s.log), brain.WithResumeStore(s.storeResumeState))
	s.driver.SetMaxFloodQueue(s.cfg.MaxFloodQueue)

	s.noteKeeperRoster(res.Client.Networks)
	return nil
}

// quitLine is the QUIT an operator's disconnect or reconnect ends a
// network's session with.
func (s *Server) quitLine() string {
	s.mu.RLock()
	msg := s.cfg.QuitMessage
	s.mu.RUnlock()
	if msg == "" {
		return "QUIT"
	}
	return "QUIT :" + msg
}

// storeResumeState persists a network's uplink resume state (see
// brain.ResumeState). Keeper network IDs are store network IDs.
func (s *Server) storeResumeState(n keeper.NetworkID, st brain.ResumeState) {
	if err := s.store.SetResumeToken(context.Background(), int64(n), st.Token); err != nil {
		s.log.Error("store resume token", "network", n, "err", err)
	}
}

// noteKeeperRoster builds resumedAtBoot and resumePrimary from the
// keeper's attach-time roster. A network's live primary may be a hydra
// slot (a keeper network of its own, see internal/brain/hydra.go) rather
// than the network's own ID, whose connection may have been lost to a
// takeover.
func (s *Server) noteKeeperRoster(statuses []keeper.NetworkStatus) {
	s.resumedAtBoot = make(map[keeper.NetworkID]bool, len(statuses))
	s.resumePrimary = make(map[keeper.NetworkID]keeper.NetworkStatus, len(statuses))
	for _, st := range statuses {
		n, _ := brain.LogicalNetwork(st.ID)
		if _, done := s.resumePrimary[n]; done {
			continue
		}
		primary, live := brain.ResumedPrimary(n, statuses)
		s.resumePrimary[n] = primary
		if live {
			s.resumedAtBoot[n] = true
		}
	}
}

// SetConfigPath records the bootstrap JSON path used by Rehash (SIGHUP / REHASH).
func (s *Server) SetConfigPath(path string) {
	s.mu.Lock()
	s.cfgPath = path
	s.mu.Unlock()
}

// SetReloadConfig records exe (this process's own on-disk binary path,
// resolved once by the caller at startup) so runReloadHandoff can spawn a
// replacement brain later. Called once from runServe, alongside
// SetConfigPath/SetLogSink. Reload requests before this is called fail
// with a clear error rather than a nil-pointer/empty-exec surprise.
func (s *Server) SetReloadConfig(exe string) {
	s.mu.Lock()
	s.reloadExe = exe
	s.mu.Unlock()
}

// SetReloadHandoffChild marks this process as a reload-spawned replacement
// that already confirmed, via its own -reload-handoff sequence in
// cmd/gobnc, that its predecessor detached before telling it to go ahead.
// Must be called (with true) before Run, and only after that confirmation
// has actually succeeded — see bootstrapKeeper's use of it and
// keeperboot.AttachAfterHandoff's own doc comment for why this process
// must never fall back to EnsureRunning's "maybe spawn a second keeper"
// path once it already knows for certain a keeper is alive.
func (s *Server) SetReloadHandoffChild(v bool) {
	s.mu.Lock()
	s.isReloadHandoffChild = v
	s.mu.Unlock()
}

// SetLogSink wires a reloadable log sink for rehash (log_level / log_file).
// console is the writer used on Reload (typically os.Stderr).
// debugConsole keeps the console at debug when serve -debug was set.
// daemonLogDefault uses ResolvedLogFile(true) when log_file is empty.
func (s *Server) SetLogSink(sink *gobnclog.Sink, console io.Writer, debugConsole, daemonLogDefault bool) {
	s.mu.Lock()
	s.logSink = sink
	s.logCons = console
	s.debugCons = debugConsole
	s.daemonLog = daemonLogDefault
	s.mu.Unlock()
}

// Store returns the DB.
func (s *Server) Store() *store.Store { return s.store }

// Session implements downlink.Manager.
func (s *Server) Session(network string) (*session.Session, error) {
	s.mu.RLock()
	sess, ok := s.sess[network]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("network %q not running", network)
	}
	return sess, nil
}

// Close cancels the run context, detaches from the keeper (see
// detachFromKeeper — this never disconnects any uplink), and closes the DB.
func (s *Server) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	s.detachFromKeeper()
	s.wg.Wait()
	return s.store.Close()
}

// Run starts the shared keeper attach, sessions, control socket, and the
// TLS listener until ctx is done.
func (s *Server) Run(ctx context.Context) error {
	ctx, s.cancel = context.WithCancel(ctx)
	s.runCtx = ctx

	if err := s.bootstrapKeeper(ctx); err != nil {
		s.cancel()
		return err
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.driver.Run(ctx); err != nil {
			s.log.Debug("driver.Run exited", "err", err)
		}
	}()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runDemux(ctx)
	}()
	if s.logSink != nil {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.logSink.DebugRegistry().Run(ctx)
		}()
	}

	s.startModules(ctx)

	nets, err := s.store.ListNetworks(ctx)
	if err != nil {
		return err
	}
	if err := s.bootNetworks(nets); err != nil {
		s.cancel()
		return err
	}

	if err := s.serveControl(ctx); err != nil {
		s.cancel()
		return err
	}

	// Always run; pruneHistory no-ops when HistoryRetentionDays <= 0 (supports rehash enable).
	go s.retentionLoop(ctx)
	go s.whoPollLoop(ctx)

	if err := s.certs.Load(s.cfg.TLSCert, s.cfg.TLSKey); err != nil {
		s.cancel()
		return err
	}
	tlsCfg := &tls.Config{
		GetCertificate: s.certs.GetCertificate,
		ClientAuth:     tls.RequestClientCert,
		MinVersion:     tls.VersionTLS12,
	}
	ln, err := tls.Listen("tcp", s.cfg.ListenAddr, tlsCfg)
	if err != nil {
		s.cancel()
		return err
	}

	dl := downlink.NewListener(s.cfg, s.store, s, tlsCfg, s.log)
	s.mu.Lock()
	s.dl = dl
	s.mu.Unlock()
	errCh := make(chan error, 1)
	go func() { errCh <- dl.Serve(ctx, ln) }()

	select {
	case <-ctx.Done():
		s.detachFromKeeper()
		s.wg.Wait()
		return nil
	case err := <-errCh:
		s.cancel()
		s.detachFromKeeper()
		s.wg.Wait()
		return err
	}
}

// bootNetworks is Run's network bring-up: register every enabled network, SendLiveReady, tell
// modules the brain is ready, then dial the networks the keeper did not already hold.
func (s *Server) bootNetworks(nets []store.Network) error {
	// Every enabled network's Session and driver bookkeeping must exist
	// before SendLiveReady goes out. The keeper starts streaming a
	// resumed network's backlog the instant LiveReady arrives — if that
	// happened before this brain had registered the network (RegisterNetwork
	// populating brain.Driver's own tracking, sessByNetID populating the
	// demux's routing table), the earliest replayed lines (including the
	// original 001) would arrive at Driver.handleLine/runDemux with nowhere
	// to go and be silently dropped, permanently stalling that Session's
	// own self-detected registration (see upstream.go's HandleLine). Dialing
	// a genuinely fresh network, by contrast, must happen *after*
	// LiveReady: the keeper's serveLive doesn't read DialRequest frames —
	// or anything else — until LiveReady is the first frame it sees.
	type pendingNet struct {
		n    store.Network
		sess *session.Session
	}
	pending := make([]pendingNet, 0, len(nets))
	s.mu.Lock()
	for _, n := range nets {
		if !n.Enabled {
			continue
		}
		sess, err := s.registerNetworkLocked(n)
		if err != nil {
			s.mu.Unlock()
			return err
		}
		pending = append(pending, pendingNet{n: n, sess: sess})
	}
	s.mu.Unlock()

	if err := s.keeperClient.SendLiveReady(); err != nil {
		return fmt.Errorf("keeper SendLiveReady: %w", err)
	}
	s.markModulesReady()

	s.mu.Lock()
	for _, p := range pending {
		if err := s.dialNetworkLocked(p.n, p.sess); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	s.mu.Unlock()
	return nil
}

// detachFromKeeper closes the shared keeper attach (unblocking
// driver.Run/runDemux, per Driver.Run's own doc comment on why ctx alone
// can't stop it) and clears session bookkeeping. Deliberately does NOT
// send QUIT to any network and does NOT ask the keeper to close any
// uplink: gobnc (the brain) exiting — whether for a SIGTERM, a `gobnc
// stop`, or a code upgrade — must never be conflated with a deliberate
// per-network disconnect (see brain.Driver.QuitNetwork's doc comment,
// which states this as the one mistake that costs everything on this
// project). The keeper process and every uplink it holds keep running,
// completely unaffected by this call, ready for the next `gobnc` process
// to attach and resume — that persistence is this project's entire point.
// A real full stop (actually disconnecting from IRC) means stopping the
// keeper process itself, a separate, deliberate operator action this
// method does not take on the caller's behalf.
func (s *Server) detachFromKeeper() {
	s.modulesReady.Store(false) // no networks to write to any more
	if s.keeperClient != nil {
		_ = s.keeperClient.Close()
	}
	s.mu.Lock()
	s.sess = make(map[string]*session.Session)
	s.sessByNetID = make(map[keeper.NetworkID]*session.Session)
	s.mu.Unlock()
}

// RetentionInterval is how often history prune runs (overridable in tests).
var RetentionInterval = time.Hour

func (s *Server) retentionLoop(ctx context.Context) {
	s.pruneHistory(ctx)
	t := time.NewTicker(RetentionInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.pruneHistory(ctx)
		}
	}
}

// WHOPollTick, when non-zero (tests), replaces the WHOX poll loop's tick, which is otherwise the
// seed pace (who_seed_seconds) capped at the poll pace.
var WHOPollTick time.Duration

// whoPollLoop lets every network poll a channel's WHOX when one is due (Session.PollWHO decides,
// and paces: one channel per seed pace while seeding, one per 90 s after), and ask one queued
// channel's MODE/TOPIC (Session.RefreshChannelMeta) per tick. Each needs its state feature. The
// settings are read each tick, so a rehash applies.
func (s *Server) whoPollLoop(ctx context.Context) {
	t := time.NewTicker(s.whoPollTick())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			s.pollWHO(now)
			t.Reset(s.whoPollTick())
		}
	}
}

func (s *Server) whoPollTick() time.Duration {
	if WHOPollTick > 0 {
		return WHOPollTick
	}
	s.mu.RLock()
	tick := s.cfg.WHOSeedPace()
	s.mu.RUnlock()
	return min(tick, config.WHOPollPace)
}

func (s *Server) pollWHO(now time.Time) {
	s.mu.RLock()
	p := session.WHOPoll{Interval: s.cfg.WHOPollInterval(), SeedPace: s.cfg.WHOSeedPace(), Pace: config.WHOPollPace}
	features := s.stateFeaturesLocked()
	sessions := make([]*session.Session, 0, len(s.sess))
	for _, sess := range s.sess {
		sessions = append(sessions, sess)
	}
	s.mu.RUnlock()
	for _, sess := range sessions {
		// channel_meta: one queued channel's MODE/TOPIC per tick (after a reload, every channel).
		if features.Has(session.StateChannelMeta) {
			sess.RefreshChannelMeta()
		}
		// No module granted member_meta: GoBNC never polls WHOX.
		if p.Interval > 0 && features.Has(session.StateMemberMeta) {
			sess.PollWHO(now, p)
		}
	}
}

func (s *Server) pruneHistory(ctx context.Context) {
	s.mu.RLock()
	days := s.cfg.HistoryRetentionDays
	s.mu.RUnlock()
	if days <= 0 {
		return
	}
	cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
	nets, err := s.store.ListNetworks(ctx)
	if err != nil {
		s.log.Debug("retention list networks", "err", err)
		return
	}
	for _, n := range nets {
		deleted, err := s.store.DeleteOlderThan(ctx, n.ID, cutoff)
		if err != nil {
			s.log.Debug("retention prune", "network", n.Name, "err", err)
			continue
		}
		if deleted > 0 {
			s.log.Info("history pruned", "network", n.Name, "deleted", deleted, "older_than_days", days)
		}
	}
}

func (s *Server) serveControl(ctx context.Context) error {
	path := s.cfg.ResolvedControlSocket()
	if path == "" {
		return nil
	}
	ln, err := control.ListenUnix(path)
	if err != nil {
		return fmt.Errorf("control socket: %w", err)
	}
	s.log.Info("control socket listening", "path", path)
	go func() {
		<-ctx.Done()
		_ = ln.Close()
		_ = os.Remove(path)
	}()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
					s.log.Debug("control accept", "err", err)
					return
				}
			}
			go s.handleControl(c)
		}
	}()
	return nil
}

func (s *Server) handleControl(c net.Conn) {
	defer c.Close()
	uid, err := control.PeerUID(c)
	if err != nil {
		s.log.Debug("control peer uid", "err", err)
		return
	}
	if uid != os.Getuid() {
		s.log.Debug("control peer uid mismatch", "peer", uid, "self", os.Getuid())
		return
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	if err != nil {
		return
	}
	line = strings.TrimSpace(line)
	parts := strings.Fields(line)
	reply := "ERR unknown command"
	if len(parts) > 0 {
		switch parts[0] {
		case control.CmdPing:
			reply = "OK"
		case control.CmdStartNetwork:
			if len(parts) < 2 {
				reply = "ERR usage: START_NETWORK <name>"
			} else if err := s.StartNetworkByName(parts[1]); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdStopNetwork:
			if len(parts) < 2 {
				reply = "ERR usage: STOP_NETWORK <name>"
			} else if err := s.StopNetwork(parts[1]); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdReloadNetwork:
			if len(parts) < 2 {
				reply = "ERR usage: RELOAD_NETWORK <name>"
			} else if err := s.ReloadNetworkConfig(parts[1]); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdHydraHandoff:
			attach := ""
			if len(parts) > 2 {
				attach = parts[2]
			}
			if len(parts) < 2 {
				reply = "ERR usage: HYDRA_HANDOFF <name> [<attach-id>]"
			} else if err := s.HydraHandoff(parts[1], attach); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdReconnectNetwork:
			if len(parts) < 2 {
				reply = "ERR usage: RECONNECT_NETWORK <name>"
			} else if err := s.ReconnectNetwork(parts[1]); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdRehash:
			s.mu.RLock()
			path := s.cfgPath
			s.mu.RUnlock()
			if path == "" {
				reply = "ERR no config path (SetConfigPath required)"
			} else if err := s.Rehash(path); err != nil {
				reply = "ERR " + err.Error()
			} else {
				reply = "OK"
			}
		case control.CmdShutdown:
			reply = "OK"
			go s.RequestShutdown()
		case control.CmdReload:
			s.handleReloadRequest(c)
			return
		case control.CmdReloadHandoff:
			s.handleReloadHandoff(c)
			return
		case control.CmdDie:
			reply = "OK"
			go func() { _ = s.RequestDie() }()
		case control.CmdStatus:
			reply = statusControlReply(s)
		case control.CmdModule:
			reply = s.moduleControlReply(parts[1:])
		case control.CmdModuleCtl:
			reply = s.moduleCtlReply(parts[1:])
		}
	}
	_, _ = c.Write([]byte(reply + "\n"))
}

// RequestShutdown cancels the run context (graceful stop via SIGTERM path).
// The keeper is not signaled; uplinks stay up.
func (s *Server) RequestShutdown() {
	s.mu.RLock()
	cancel := s.cancel
	s.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

// RequestReload asks the brain process to exit and be replaced by a fresh
// exec of the on-disk binary. See runReloadHandoff for the actual
// sequence — this is the in-IRC BNC RELOAD admin command's entry point
// (internal/server/admin.go's serverRuntime.Reload), which has no
// connection to stream progress to, unlike the control socket's CmdReload
// handler (handleReloadRequest).
func (s *Server) RequestReload() error {
	return s.runReloadHandoff(nil)
}

// reloadHandoffTimeout bounds how long runReloadHandoff waits for a freshly
// spawned replacement to confirm it's ready to take over the live keeper
// attach — from either its own probe-then-confirm sequence succeeding, or
// it dying, or timing out. Generous margin over what a healthy replacement
// needs (process start + config load + one validate-mode round trip to the
// keeper is normally well under a second) without leaving an operator
// staring at a hung reload for too long on a real failure.
var reloadHandoffTimeout = 15 * time.Second // overridable in tests

// reloadHandoff bridges the two control-socket connections a single reload
// spans: the CLI's CmdReload connection, waiting inside runReloadHandoff,
// and the freshly spawned child's later CmdReloadHandoff connection
// (handleReloadHandoff), possibly arriving on a completely different
// accepted net.Conn served by a different handleControl goroutine. Only
// one reload is ever in flight at a time (Server.pendingHandoff, guarded
// by s.mu), matching the single-flight assumption shutdownKind already
// makes elsewhere.
type reloadHandoff struct {
	readyOnce sync.Once
	ready     chan struct{} // closed once by handleReloadHandoff when the child calls in
	reply     chan error    // buffered(1); runReloadHandoff sends nil once detached, for handleReloadHandoff to relay to the child as OK
}

// runReloadHandoff is the reload orchestration shared by the control
// socket's streaming CmdReload handler (handleReloadRequest) and the
// in-IRC BNC RELOAD admin command (RequestReload). statusf, if non-nil,
// receives each progress message in addition to the s.log.Info call every
// step also makes unconditionally — a disconnected CLI, or the admin
// command's no-op caller, must never be the only record of what happened.
//
// The old brain (this process) is never detached from the keeper until a
// replacement has actually started AND told this process, over its own
// RELOAD_HANDOFF control request, that it's ready to take over. Every
// failure path here — spawn failure, the child dying first, or a timeout —
// leaves this brain fully attached and serving, exactly as it was before
// the reload was requested. That inversion (confirm before releasing,
// instead of releasing then hoping the replacement works out) is the
// actual fix for the incident this exists to prevent: see
// docs/keeper-design.md and this change's own commit message.
func (s *Server) runReloadHandoff(statusf func(string)) error {
	status := func(msg string) {
		s.log.Info("reload: " + msg)
		if statusf != nil {
			statusf(msg)
		}
	}

	s.mu.Lock()
	if s.cancel == nil {
		s.mu.Unlock()
		return fmt.Errorf("server not running")
	}
	running := 0
	if s.keeperClient != nil {
		running = s.keeperClient.KeeperVersion
	}
	if version.CanUpgrade(running) == version.UpgradeMust {
		s.mu.Unlock()
		return fmt.Errorf("keeper is incompatible; gobnc die then start this binary")
	}
	if s.pendingHandoff != nil {
		s.mu.Unlock()
		return fmt.Errorf("a reload is already in progress")
	}
	if s.reloadExe == "" {
		s.mu.Unlock()
		return fmt.Errorf("reload not available (SetReloadConfig was never called)")
	}
	exe := s.reloadExe
	cfgPath := s.cfgPath
	handoffSock := s.cfg.ResolvedControlSocket()
	state := &reloadHandoff{ready: make(chan struct{}), reply: make(chan error, 1)}
	s.pendingHandoff = state
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.pendingHandoff == state {
			s.pendingHandoff = nil
		}
		s.mu.Unlock()
	}()

	status("spawning replacement")
	pid, proc, exited, err := daemon.SpawnReplacementForHandoff(exe, cfgPath, handoffSock, s.DebugConsole())
	if err != nil {
		status(fmt.Sprintf("spawn failed: %v", err))
		return fmt.Errorf("spawn failed: %w", err)
	}
	status(fmt.Sprintf("spawned pid %d, waiting for handoff", pid))

	select {
	case <-state.ready:
	case werr := <-exited:
		status(fmt.Sprintf("replacement exited before confirming readiness: %v", werr))
		return fmt.Errorf("replacement exited before confirming readiness: %w", werr)
	case <-time.After(reloadHandoffTimeout):
		_ = proc.Signal(syscall.SIGTERM)
		status(fmt.Sprintf("replacement did not confirm readiness within %s, terminated it", reloadHandoffTimeout))
		return fmt.Errorf("replacement did not confirm readiness within %s", reloadHandoffTimeout)
	}

	status("replacement ready, handing off")
	s.detachFromKeeper()
	status("detached, replacement is taking over")
	state.reply <- nil // unblocks handleReloadHandoff to reply OK to the child

	s.mu.Lock()
	s.shutdownKind = shutdownReload
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

// handleReloadRequest owns c for the lifetime of one CmdReload connection —
// unlike every other control command, it does not fall into handleControl's
// generic single-write-then-close path, since it needs to stream progress
// as runReloadHandoff's orchestration proceeds.
func (s *Server) handleReloadRequest(c net.Conn) {
	writeLine := func(msg string) {
		_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_, _ = c.Write([]byte(msg + "\n"))
	}
	err := s.runReloadHandoff(func(status string) {
		writeLine("STATUS " + status)
	})
	if err != nil {
		writeLine("ERR " + err.Error())
		return
	}
	writeLine("OK")
}

// handleReloadHandoff serves a freshly spawned replacement's
// CmdReloadHandoff request — a completely separate connection from the
// CLI's CmdReload one, arriving on its own handleControl goroutine. It
// blocks the child until runReloadHandoff has actually detached from the
// keeper (see reloadHandoff's own doc comment), so the child never
// attempts its own live attach before that's true. A request with no
// reload in progress (s.pendingHandoff nil — a stray call, or one that
// arrived after runReloadHandoff already gave up and cleared it) is
// rejected rather than left hanging.
func (s *Server) handleReloadHandoff(c net.Conn) {
	s.mu.Lock()
	state := s.pendingHandoff
	s.mu.Unlock()
	if state == nil {
		_, _ = c.Write([]byte("ERR no reload in progress\n"))
		return
	}
	state.readyOnce.Do(func() { close(state.ready) })
	if err := <-state.reply; err != nil {
		_, _ = c.Write([]byte("ERR " + err.Error() + "\n"))
		return
	}
	_, _ = c.Write([]byte("OK\n"))
}

// RequestDie asks this brain to exit and, after Run returns, for cmd/gobnc
// to SIGTERM the keeper (QUIT every uplink).
func (s *Server) RequestDie() error {
	s.mu.Lock()
	s.shutdownKind = shutdownDie
	cancel := s.cancel
	s.mu.Unlock()
	if cancel == nil {
		return fmt.Errorf("server not running")
	}
	cancel()
	return nil
}

func (s *Server) WantReload() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.shutdownKind == shutdownReload
}

func (s *Server) WantDie() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.shutdownKind == shutdownDie
}

// ConfigPath is the bootstrap JSON path (for re-exec on reload).
func (s *Server) ConfigPath() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfgPath
}

// DebugConsole reports whether serve -debug was set (re-exec should keep it).
func (s *Server) DebugConsole() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.debugCons
}

// StartNetworkByName loads a network from the DB and starts its uplink.
func (s *Server) StartNetworkByName(name string) error {
	if s.runCtx == nil {
		return fmt.Errorf("server not running")
	}
	n, err := s.store.NetworkByName(s.runCtx, name)
	if err != nil {
		return err
	}
	if !n.Enabled {
		return fmt.Errorf("network %q disabled", name)
	}
	s.mu.Lock()
	if _, ok := s.sess[name]; ok {
		s.mu.Unlock()
		return fmt.Errorf("network %q already running", name)
	}
	err = s.startNetworkLocked(n)
	sess := s.sess[name]
	s.mu.Unlock()
	if err == nil {
		s.notifyNetwork(n, sess, wire.ChangeAdded)
	}
	return err
}

// caller must hold s.mu
func (s *Server) startNetworkLocked(n store.Network) error {
	sess, err := s.registerNetworkLocked(n)
	if err != nil {
		return err
	}
	return s.dialNetworkLocked(n, sess)
}

// registerNetworkLocked creates n's Session and every piece of driver/demux
// bookkeeping a line arriving for it needs to be routed anywhere
// (brain.Driver.RegisterNetwork, sessByNetID) — everything short of
// actually dialing or resuming. Split out of startNetworkLocked for Run's
// own bootstrap sequence, which must register every network before
// SendLiveReady goes out (see Run's comment); the admin/StartNetworkByName
// path (startNetworkLocked, called long after LiveReady is already active)
// just calls this immediately followed by dialNetworkLocked.
//
// caller must hold s.mu
func (s *Server) registerNetworkLocked(n store.Network) (*session.Session, error) {
	chs, err := s.store.ListChannels(s.runCtx, n.ID)
	if err != nil {
		return nil, err
	}
	sess := session.New(n, s.store, s.hist, s.log.With("network", n.Name), s.driver)
	sess.SetCTCPConfig(s.ctcpCfg)
	sess.SetStateFeatures(s.stateFeaturesLocked())
	netID := sess.NetworkID()
	s.attachAdmin(sess)
	if s.logSink != nil {
		sess.SetDebugRegistry(s.logSink.DebugRegistry())
	}
	s.sess[n.Name] = sess
	s.sessByNetID[netID] = sess
	s.watchSessionState(sess, n)

	// A network the keeper already held live at this brain's own attach
	// (see resumedAtBoot's doc comment, and dialNetworkLocked's use of the
	// same flag) must not redrive registration — see
	// brain.Driver.RegisterNetwork's own doc comment for the hazard this
	// avoids (duplicate CAP negotiation actually reaching the live uplink,
	// duplicate auto-join/nick-recovery restart). Read here, before
	// dialNetworkLocked's own check of the same flag runs and consumes it
	// (deletes the entry) — registerNetworkLocked always runs first in
	// every caller (Run's boot pass, StartNetworkByName), so the flag is
	// still accurate at this point for whichever it is.
	if s.resumedAtBoot[netID] {
		if s.hasHydraStateLocked(n) {
			s.driver.RestoreHydra(netID, s.resumePrimary[netID], s.keeperClient.Networks)
			// Messages the previous brain already delivered must not come
			// through again from another connection after the restart.
			if ids, err := s.store.RecentMsgIDs(s.runCtx, netID, brain.HydraSeenSize); err != nil {
				s.log.Warn("hydra: seeding delivered msgids", "network", n.Name, "err", err)
			} else {
				s.driver.SeedHydraSeen(netID, ids)
			}
		}
		s.driver.RegisterResumedNetwork(netID, s.networkConfigForLocked(n))
		// Gap-only delivery (see docs/keeper-design.md) means this
		// network's original registration burst will never be replayed —
		// nothing will otherwise ever make sess.Registered() true. Seed
		// directly from the blob snapshot HelloAck already delivered at
		// attach time instead of waiting for traffic that isn't coming.
		sess.SeedFromBlob(s.blobForLocked(netID))
	} else {
		s.driver.RegisterNetwork(netID, s.networkConfigForLocked(n))
	}
	s.driver.SetChannels(netID, channelJoinsFor(chs))
	s.driver.SetFloodParams(netID, brain.FloodParams{Burst: n.FloodBurst, Rate: n.FloodRate, Lines: n.FloodLines})
	return sess, nil
}

// hasHydraStateLocked reports whether network n has hydra configured or
// the keeper holds hydra state or slots for it from a previous brain —
// whether a resumed n needs brain.Driver.RestoreHydra. Caller must hold
// s.mu.
func (s *Server) hasHydraStateLocked(n store.Network) bool {
	if n.HydraStandbys > 0 {
		return true
	}
	if _, _, ok := brain.HydraBlobPrimary(s.resumePrimary[n.ID].Blob); ok {
		return true
	}
	for _, st := range s.keeperClient.Networks {
		if ln, k := brain.LogicalNetwork(st.ID); ln == n.ID && k != 0 && st.State == keeper.Connected {
			return true
		}
	}
	return false
}

// blobForLocked returns netID's blob snapshot from this brain's own
// attach-time HelloAck (s.keeperClient.Networks — see
// keeper.NetworkStatus.Blob's doc comment), or nil if netID isn't there
// (a network the keeper has never held, or one whose blob is empty).
// Caller must hold s.mu.
func (s *Server) blobForLocked(netID keeper.NetworkID) []keeper.BlobEntry {
	if st, ok := s.resumePrimary[netID]; ok {
		return st.Blob
	}
	for _, st := range s.keeperClient.Networks {
		if st.ID == netID {
			return st.Blob
		}
	}
	return nil
}

// dialNetworkLocked dials n's uplink, unless the keeper already held it
// live at this brain's own attach (see resumedAtBoot), in which case it
// just records cfg for a later Reconnect without redialing. Caller must
// already have called registerNetworkLocked for sess (or equivalent) and
// must hold s.mu.
func (s *Server) dialNetworkLocked(n store.Network, sess *session.Session) error {
	netID := sess.NetworkID()
	// A WebSocket uplink needs a keeper that can dial one. An older keeper
	// silently ignores DialConfig.WebSocket and dials a plain stream (see
	// keeper.DialConfig / version.WSMinKeeperVersion), so refuse rather
	// than connect wrongly. Only the fresh-dial path checks this: a network
	// the keeper already held (resumedAtBoot) is by definition already
	// connected the way it was dialled, on a keeper that supported it.
	if n.WebSocket && !s.resumedAtBoot[netID] {
		if running := version.NormalizeKeeperVersion(s.keeperClient.KeeperVersion); running < version.WSMinKeeperVersion {
			delete(s.sess, n.Name)
			delete(s.sessByNetID, netID)
			return fmt.Errorf("network %q needs a WebSocket-capable keeper (>= gen %d); running keeper is gen %d — restart it (gobnc die, then start)", n.Name, version.WSMinKeeperVersion, running)
		}
	}
	if s.resumedAtBoot[netID] {
		// The keeper already holds this network's uplink live — this
		// brain process is resuming after a restart, not starting fresh.
		// Dial would only get keeper.ErrAlreadyConnected back, which
		// Driver's Dial-failure path can't tell apart from a genuine
		// failure: it would arm a perpetual auto-reconnect that retries
		// forever and never succeeds, since the connection was never
		// actually down (see brain.Driver.StartRegistration's doc
		// comment on why a resumed network must never reach it either).
		// Nothing else to do here: the keeper's own serveLive already
		// resumes streaming this network's lines to our attach from its
		// resume watermark (gap-only, not a full replay — see
		// docs/keeper-design.md), and registerNetworkLocked already seeded
		// Session directly from the delivered blob snapshot
		// (Session.SeedFromBlob) rather than waiting for registration
		// traffic that won't be replayed. UpdateDialConfig still records
		// cfg so a later real Reconnect has something to redial with.
		s.driver.UpdateDialConfig(netID, s.dialConfigForLocked(n))
		delete(s.resumedAtBoot, netID)
		s.log.Info("network resumed", "name", n.Name)
		// The blob never carried a channel roster, only name+key (see
		// Session.RefreshResumedChannelNames' doc comment) — this is the
		// earliest point after SendLiveReady (Run calls registerNetworkLocked
		// for every network, then SendLiveReady, then dialNetworkLocked; see
		// Run's own comment on that ordering) where writing to the uplink is
		// actually safe, which is why the write couldn't happen back in
		// registerNetworkLocked/SeedFromBlob itself. Same reasoning for
		// RefreshSelfUserHost — the blob's "cloak" key is often absent too
		// (see its own doc comment), and self.Host staying unknown forever
		// is what produces an RFC-invalid nick!user prefix on every JOIN
		// this session ever replays to a client. Same again for
		// RefreshSelfUModes — usermodes have no blob key, and without a
		// live MODE nick poll a resumed Attach would omit the own-MODE
		// line connecting clients need to learn their modes.
		// Self first, channels last — mirrors a normal live registration's
		// own ordering (welcome, self MODE, only then anything
		// channel-shaped), and means a downlink attaching mid-refresh is
		// more likely to already have real umodes/host by the time it
		// sees any channel traffic, rather than the reverse.
		sess.RefreshSelfUModes()
		sess.RefreshSelfUserHost()
		sess.RefreshResumedChannelNames()
		// Hydra: close slots the restore did not adopt, refill standbys.
		s.driver.HydraAfterLiveReady(netID)
		delete(s.resumePrimary, netID)
		// The SILENCE list has no blob key either; query it silently (A2992).
		sess.RefreshSilence()
		return nil
	}
	// Hydra slots of a network that is not resuming belong to no live
	// session of ours; close them before dialing a new one. Boot only:
	// the attach-time roster is stale once this brain runs sessions of
	// its own (slot IDs are reused), hence consumed like resumedAtBoot.
	if _, atBoot := s.resumePrimary[netID]; atBoot {
		delete(s.resumePrimary, netID)
		s.driver.CloseHydraSlots(netID, s.keeperClient.Networks)
	}
	if err := s.driver.Dial(netID, s.dialConfigForLocked(n), 0); err != nil {
		delete(s.sess, n.Name)
		delete(s.sessByNetID, netID)
		return err
	}
	s.log.Info("network started", "name", n.Name)
	return nil
}

// HydraHandoff asks network name's hydra session to promote a standby
// (attachID, or the server's choice when empty) and demote its primary.
func (s *Server) HydraHandoff(name, attachID string) error {
	s.mu.RLock()
	sess := s.sess[name]
	s.mu.RUnlock()
	if sess == nil {
		return fmt.Errorf("network %q is not running", name)
	}
	return s.driver.HydraHandoff(sess.NetworkID(), attachID)
}

// StopNetwork stops a running network uplink — the connection closes and
// does not auto-redial (see brain.Driver.StopNetwork) until a later
// StartNetworkByName/ReconnectNetwork resumes it.
func (s *Server) StopNetwork(name string) error {
	s.mu.Lock()
	sess, ok := s.sess[name]
	if ok {
		delete(s.sess, name)
		delete(s.sessByNetID, sess.NetworkID())
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("network %q not running", name)
	}
	s.recordLastNick(sess.Network, sess)
	if err := s.driver.StopNetworkWithQuit(sess.NetworkID(), s.quitLine(), 5*time.Second); err != nil {
		return err
	}
	s.log.Info("network stopped", "name", name)
	s.notifyNetwork(sess.Network, nil, wire.ChangeState)
	return nil
}

// ReloadNetworkConfig loads network settings from the DB into a running session.
// The current uplink stays up; host/port/TLS/SASL apply on the next reconnect.
func (s *Server) ReloadNetworkConfig(name string) error {
	if s.runCtx == nil {
		return fmt.Errorf("server not running")
	}
	n, err := s.store.NetworkByName(s.runCtx, name)
	if err != nil {
		return err
	}
	s.mu.RLock()
	sess := s.sess[name]
	if sess == nil {
		s.mu.RUnlock()
		// Not running yet — next START_NETWORK / process start will use DB.
		return nil
	}
	cfg := s.networkConfigForLocked(n)
	s.mu.RUnlock()
	sess.ApplyNetworkConfig(n, cfg)
	s.log.Info("network config reloaded", "name", name, "host", n.Host, "port", n.Port, "tls", n.TLS)
	s.notifyNetwork(n, sess, wire.ChangeConfig)
	return nil
}

// ReconnectNetwork reloads network settings from the DB and drops the uplink
// connection so it dials again immediately. Downlinks stay attached.
// If the network is not running, it is started instead.
func (s *Server) ReconnectNetwork(name string) error {
	if s.runCtx == nil {
		return fmt.Errorf("server not running")
	}
	n, err := s.store.NetworkByName(s.runCtx, name)
	if err != nil {
		return err
	}
	if !n.Enabled {
		return fmt.Errorf("network %q disabled", name)
	}
	s.mu.Lock()
	sess := s.sess[name]
	if sess == nil {
		err := s.startNetworkLocked(n)
		sess = s.sess[name]
		s.mu.Unlock()
		if err != nil {
			return err
		}
		s.log.Info("network started via reconnect", "name", name, "host", n.Host, "port", n.Port, "tls", n.TLS)
		s.notifyNetwork(n, sess, wire.ChangeAdded)
		return nil
	}
	s.mu.Unlock()

	s.mu.RLock()
	netCfg := s.networkConfigForLocked(n)
	dialCfg := s.dialConfigForLocked(n)
	s.mu.RUnlock()
	sess.ApplyNetworkConfig(n, netCfg)
	if chs, err := s.store.ListChannels(s.runCtx, n.ID); err == nil {
		s.driver.SetChannels(sess.NetworkID(), channelJoinsFor(chs))
	}
	s.driver.UpdateDialConfig(sess.NetworkID(), dialCfg)
	if err := s.driver.ReconnectWithQuit(sess.NetworkID(), s.quitLine(), 5*time.Second); err != nil {
		return err
	}
	s.log.Info("network reconnect requested", "name", name, "host", n.Host, "port", n.Port, "tls", n.TLS)
	return nil
}

// Rehash reloads gobnc.json and refreshes running network rows from SQLite.
// Existing downlink/uplink connections are not dropped. Listener TLS certs are
// hot-swapped for new handshakes via GetCertificate. log_level, log_file, and
// listen_addr apply immediately (existing TLS clients stay on the old socket
// until they disconnect when listen_addr changes).
func (s *Server) Rehash(cfgPath string) error {
	if s.runCtx == nil {
		return fmt.Errorf("server not running")
	}
	newCfg, err := config.LoadJSON(cfgPath)
	if err != nil {
		return err
	}
	if err := newCfg.Validate(); err != nil {
		return err
	}

	s.mu.RLock()
	old := s.cfg
	debugCons := s.debugCons
	daemonLog := s.daemonLog
	logSink := s.logSink
	logCons := s.logCons
	s.mu.RUnlock()

	if newCfg.DBPath != old.DBPath {
		s.log.Warn("rehash: db_path change ignored (restart required)", "old", old.DBPath, "new", newCfg.DBPath)
		newCfg.DBPath = old.DBPath
	}
	if newCfg.ResolvedControlSocket() != old.ResolvedControlSocket() {
		s.log.Warn("rehash: control_socket change ignored (restart required)",
			"old", old.ResolvedControlSocket(), "new", newCfg.ResolvedControlSocket())
		newCfg.ControlSocket = old.ControlSocket
	}

	if err := s.certs.Load(newCfg.TLSCert, newCfg.TLSKey); err != nil {
		return err
	}

	if logSink != nil {
		consoleLevel := newCfg.LogLevel
		if debugCons {
			consoleLevel = "debug"
		}
		console := logCons
		if console == nil {
			console = os.Stderr
		}
		if err := logSink.Reload(gobnclog.Options{
			Level:     consoleLevel,
			FileLevel: newCfg.LogLevel,
			Console:   console,
			File:      newCfg.ResolvedLogFile(daemonLog),
		}); err != nil {
			return fmt.Errorf("rehash log: %w", err)
		}
	}

	s.mu.Lock()
	s.cfg = newCfg
	dl := s.dl
	names := make([]string, 0, len(s.sess))
	features := s.stateFeaturesLocked()
	for name, sess := range s.sess {
		names = append(names, name)
		sess.SetStateFeatures(features) // module grants changed: the state Sessions keep follows
	}
	s.mu.Unlock()
	if m := s.modules.Load(); m != nil {
		// New grants apply to module connections made from now on; the socket path is fixed
		// until restart.
		m.SetConfig(newCfg.ResolvedModules())
	}

	if dl != nil {
		dl.SetConfig(newCfg)
	}
	s.hist.SetMaxLimit(newCfg.ChatHistoryMax)
	s.hist.SetLegacyPlaybackMax(newCfg.LegacyPlaybackMax)
	s.ctcpCfg.Set(
		session.CTCPMode(newCfg.CTCPPing),
		session.CTCPMode(newCfg.CTCPVersion),
		session.CTCPMode(newCfg.CTCPOther),
	)
	// Global TLS client cert / bind host need no push: dialConfigForLocked
	// resolves them fresh from s.cfg (updated above) on each Dial/Reconnect,
	// matching the "keeper reads TLS material fresh per dial, brain caches
	// nothing" invariant one level up (see dialConfigForLocked's doc comment) —
	// unlike internal/uplink.Uplink, which cached these in its own Config
	// and needed them explicitly pushed on rehash. Guarded on non-nil: a
	// handful of tests drive Rehash directly against a *Server built via
	// New (never through Run, so bootstrapKeeper never ran) to exercise
	// TLS/listen_addr/log behavior in isolation from the keeper entirely.
	if s.driver != nil {
		s.driver.SetMaxFloodQueue(newCfg.MaxFloodQueue)
	}
	for _, name := range names {
		if err := s.ReloadNetworkConfig(name); err != nil {
			s.log.Warn("rehash: network reload failed", "name", name, "err", err)
		}
	}

	if dl != nil && newCfg.ListenAddr != old.ListenAddr {
		tlsCfg := dl.TLSConfig()
		if tlsCfg == nil {
			tlsCfg = &tls.Config{
				GetCertificate: s.certs.GetCertificate,
				ClientAuth:     tls.RequestClientCert,
				MinVersion:     tls.VersionTLS12,
			}
		}
		newLn, err := tls.Listen("tcp", newCfg.ListenAddr, tlsCfg)
		if err != nil {
			s.mu.Lock()
			s.cfg.ListenAddr = old.ListenAddr
			s.mu.Unlock()
			if dl != nil {
				cfg := newCfg
				cfg.ListenAddr = old.ListenAddr
				dl.SetConfig(cfg)
			}
			return fmt.Errorf("rehash listen_addr %q: %w", newCfg.ListenAddr, err)
		}
		dl.ReplaceListener(newLn)
		s.log.Info("rehash listen_addr updated", "old", old.ListenAddr, "new", newCfg.ListenAddr)
	}

	s.BroadcastAll("Bouncer configuration reloaded (rehash)")
	s.log.Info("rehash complete", "tls_cert", newCfg.TLSCert, "networks", len(names))
	return nil
}

// BroadcastAll sends a bouncer-sourced NOTICE to every client attached to
// every configured network — used by Rehash so every connected client
// learns a config reload just happened, regardless of which network(s)
// it's attached to.
func (s *Server) BroadcastAll(text string) {
	s.mu.RLock()
	sessions := make([]*session.Session, 0, len(s.sess))
	for _, sess := range s.sess {
		sessions = append(sessions, sess)
	}
	s.mu.RUnlock()
	for _, sess := range sessions {
		sess.Broadcast(text)
	}
}

// ListenTLS is a helper for tests.
func ListenTLS(addr string, cfg *tls.Config) (net.Listener, error) {
	return tls.Listen("tcp", addr, cfg)
}
