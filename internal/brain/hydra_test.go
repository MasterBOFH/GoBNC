package brain

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/irc"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/registration"
)

// scriptConn is one accepted fake-ircd connection driven line by line from
// the test itself.
type scriptConn struct {
	t     *testing.T
	c     net.Conn
	lines chan string
}

func acceptScript(t *testing.T, ln net.Listener) <-chan *scriptConn {
	t.Helper()
	out := make(chan *scriptConn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		sc := &scriptConn{t: t, c: c, lines: make(chan string, 256)}
		go func() {
			defer close(sc.lines)
			r := bufio.NewReader(c)
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					return
				}
				sc.lines <- strings.TrimRight(l, "\r\n")
			}
		}()
		out <- sc
	}()
	return out
}

func awaitConn(t *testing.T, ch <-chan *scriptConn) *scriptConn {
	t.Helper()
	select {
	case sc := <-ch:
		t.Cleanup(func() { sc.c.Close() })
		return sc
	case <-time.After(5 * time.Second):
		t.Fatal("no connection accepted")
		return nil
	}
}

func (sc *scriptConn) send(lines ...string) {
	for _, l := range lines {
		if _, err := fmt.Fprintf(sc.c, "%s\r\n", l); err != nil {
			sc.t.Fatalf("write %q: %v", l, err)
		}
	}
}

// expect skips lines until one starting with prefix arrives (PONGs and
// PINGs in between are ignored) and returns it.
func (sc *scriptConn) expect(prefix string) string {
	sc.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case l, ok := <-sc.lines:
			if !ok {
				sc.t.Fatalf("connection closed waiting for %q", prefix)
			}
			if strings.HasPrefix(l, prefix) {
				return l
			}
		case <-deadline:
			sc.t.Fatalf("timed out waiting for %q", prefix)
		}
	}
}

// expectClosed waits for the peer (the keeper) to close the connection.
func (sc *scriptConn) expectClosed() {
	sc.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-sc.lines:
			if !ok {
				return
			}
		case <-deadline:
			sc.t.Fatal("connection was not closed")
		}
	}
}

func listen(t *testing.T) (net.Listener, string, int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	a := ln.Addr().(*net.TCPAddr)
	return ln, a.IP.String(), a.Port
}

// hydraHarness plays the server's demux: StartRegistration on a good
// DialResult, ack every line, and collect delivered lines, network events
// and hydra events for assertions.
type hydraHarness struct {
	driver    *Driver
	delivered chan keeper.LineMsg
	netEvents chan keeper.NetworkEventMsg
	hydraEvs  chan HydraEvent
}

func startHydraHarness(t *testing.T, driver *Driver) *hydraHarness {
	h := &hydraHarness{
		driver:    driver,
		delivered: make(chan keeper.LineMsg, 1024),
		netEvents: make(chan keeper.NetworkEventMsg, 64),
		hydraEvs:  make(chan HydraEvent, 64),
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = driver.Run(ctx) }()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case l, ok := <-driver.Lines():
				if !ok {
					return
				}
				if len(l.Raw) > 0 {
					h.delivered <- l
				}
				_ = driver.AckSeq(l.Network, l.Seq)
			case dr, ok := <-driver.DialResults():
				if !ok {
					return
				}
				if dr.OK {
					_ = driver.StartRegistration(dr.Network)
				}
			case ev, ok := <-driver.NetworkEvents():
				if !ok {
					return
				}
				h.netEvents <- ev
			case ev, ok := <-driver.HydraEvents():
				if !ok {
					return
				}
				h.hydraEvs <- ev
			case <-driver.Results():
			}
		}
	}()
	return h
}

func (h *hydraHarness) awaitHydra(t *testing.T, kind HydraEventKind, contains string) HydraEvent {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-h.hydraEvs:
			if ev.Kind == kind && strings.Contains(ev.Text, contains) {
				return ev
			}
		case <-deadline:
			t.Fatalf("no hydra event kind %d containing %q", kind, contains)
		}
	}
}

// collect drains delivered lines for d.
func (h *hydraHarness) collect(d time.Duration) []keeper.LineMsg {
	var out []keeper.LineMsg
	deadline := time.After(d)
	for {
		select {
		case l := <-h.delivered:
			out = append(out, l)
		case <-deadline:
			return out
		}
	}
}

const hydraNet1 keeper.NetworkID = 7

func hydraNetConfig() NetworkConfig {
	return NetworkConfig{
		PrimaryNick:   "alice",
		SASL:          registration.SASLConfig{Wanted: true, User: "alice", Pass: "secret"},
		HydraStandbys: 1,
		Name:          "testnet",
	}
}

// registerPrimary walks the primary through CAP/SASL/welcome; the server
// makes it a hydra session (the cap implies it) right after 001, advising
// standbyAddr.
func registerPrimary(t *testing.T, a *scriptConn, standbyAddr string) {
	t.Helper()
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message server-time sasl=PLAIN draft/hydra")
	req := a.expect("CAP REQ")
	if !strings.Contains(req, "draft/hydra") {
		t.Fatalf("primary CAP REQ %q lacks draft/hydra", req)
	}
	a.send(":a.test CAP * ACK :message-tags echo-message server-time sasl draft/hydra")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 900 alice alice!alice@h alice :You are now logged in", ":a.test 903 alice :SASL authentication successful")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome")
	a.send(":a.test HYDRA SESSION sid42 0 1:a",
		":a.test HYDRA TOKEN 0 0.tok",
		":a.test HYDRA SERVERS "+standbyAddr,
		":a.test 376 alice :End of MOTD")
}

// attachStandby walks a standby through its attach registration.
func attachStandby(t *testing.T, b *scriptConn, token string, gen int) {
	t.Helper()
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message server-time sasl=PLAIN draft/hydra")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message server-time sasl draft/hydra")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :SASL authentication successful")
	if got := b.expect("HYDRA ATTACH"); got != "HYDRA ATTACH sid42 "+token {
		t.Fatalf("standby sent %q", got)
	}
	b.expect("CAP END")
	b.send(":b.test 001 alice :Welcome",
		":alice!alice@h JOIN #c",
		fmt.Sprintf(":b.test HYDRA STANDBY %d 2:b", gen))
}

func newHydraDriver(t *testing.T) (*Driver, *hydraHarness) {
	t.Helper()
	d, h, _ := newHydraDriverWithManager(t)
	return d, h
}

func newHydraDriverWithManager(t *testing.T) (*Driver, *hydraHarness, *keeper.Manager) {
	t.Helper()
	client, mgr := newAttachedLiveClientWithManager(t)
	driver := NewDriver(client, WithKeepalive(0, 0))
	h := startHydraHarness(t, driver)
	return driver, h, mgr
}

// TestHydraEnableAttachDedupAndPromote drives the whole client side of a
// hydra session against two fake servers: ENABLE on the primary, a standby
// attached where the advice says, msgid deduplication across the two
// connections, and a takeover after the primary's connection is lost —
// commands sent meanwhile held and delivered through the new primary, and
// no disconnect ever reported for the network.
func TestHydraEnableAttachDedupAndPromote(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	driver, h, mgr := newHydraDriverWithManager(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))

	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	// The same message on both connections is delivered once; a message
	// seen only on the standby is delivered (as the logical network's);
	// a standby's msgid-less line is not.
	a.send("@msgid=m1 :bob!b@h PRIVMSG #c :hello")
	b.send("@msgid=m1 :bob!b@h PRIVMSG #c :hello",
		"@msgid=m2 :bob!b@h PRIVMSG #c :only on standby",
		":b.test NOTICE alice :standby only, no msgid")
	got := h.collect(500 * time.Millisecond)
	count := map[string]int{}
	for _, l := range got {
		if l.Network != hydraNet1 {
			t.Fatalf("delivered line on keeper network %d, want logical %d: %s", l.Network, hydraNet1, l.Raw)
		}
		raw := string(l.Raw)
		switch {
		case strings.Contains(raw, "msgid=m1"):
			count["m1"]++
		case strings.Contains(raw, "msgid=m2"):
			count["m2"]++
		case strings.Contains(raw, "no msgid"):
			count["nomsgid"]++
		case strings.Contains(raw, "HYDRA"), strings.Contains(raw, " JOIN "):
			t.Fatalf("delivered %q", raw)
		}
	}
	if count["m1"] != 1 || count["m2"] != 1 || count["nomsgid"] != 0 {
		t.Fatalf("delivery counts %v, want m1=1 m2=1 nomsgid=0", count)
	}

	// The primary's connection is lost; a command sent before the
	// standby takes over is held, then sent through it.
	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :held"); err != nil {
		t.Fatal(err)
	}
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")
	b.expect("PRIVMSG #c :held")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :after"); err != nil {
		t.Fatal(err)
	}
	b.expect("PRIVMSG #c :after")

	// The promoted connection's traffic is the network's own now:
	// msgid-less lines are delivered.
	b.send(":b.test NOTICE alice :from the new primary")
	for _, l := range h.collect(300 * time.Millisecond) {
		if strings.Contains(string(l.Raw), "from the new primary") {
			goto delivered
		}
	}
	t.Fatal("new primary's line was not delivered")
delivered:
	select {
	case ev := <-h.netEvents:
		if ev.Network == hydraNet1 && ev.Kind == keeper.EventDisconnected {
			t.Fatalf("network reported disconnected across a takeover: %+v", ev)
		}
	default:
	}
	st, _ := driver.HydraStatus(hydraNet1)
	if st.Generation != 1 || len(st.Slots) != 1 || st.Slots[0].Role != "primary" || st.Slots[0].Slot == 0 {
		t.Fatalf("status after promotion: %+v", st)
	}

	// Every line of the promoted slot was acknowledged on that slot's own
	// keeper network (namespaced seqs decoded by AckSeq), and nothing
	// namespaced leaked into slot 0's watermark.
	slotKeeper := mgr.Network(HydraSlotID(hydraNet1, st.Slots[0].Slot))
	if slotKeeper == nil {
		t.Fatal("no keeper network for the promoted slot")
	}
	deadline := time.Now().Add(2 * time.Second)
	for slotKeeper.DeliveredSeq() != slotKeeper.LastSeq() {
		if time.Now().After(deadline) {
			t.Fatalf("promoted slot acked to %d of %d", slotKeeper.DeliveredSeq(), slotKeeper.LastSeq())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if w := mgr.Network(hydraNet1).DeliveredSeq(); w >= 1<<seqSlotShift {
		t.Fatalf("slot 0 watermark %d carries a slot namespace", w)
	}

	// A reset for a fresh session (forced reconnect, new dial) redials the
	// promoted slot with the network's own configuration: status must not
	// keep naming the advised server it was promoted from (seen live).
	driver.hydraReset(hydraNet1, false)
	if st, _ := driver.HydraStatus(hydraNet1); len(st.Slots) != 1 || st.Slots[0].Server != "" {
		t.Fatalf("primary slot after reset: %+v", st.Slots)
	}
}

// TestHydraTakeoverTimeout: a lost primary whose standby is never
// promoted is reported as the network's disconnect after the takeover
// timeout, and the standby is closed.
func TestHydraTakeoverTimeout(t *testing.T) {
	old := hydraTakeoverTimeout
	hydraTakeoverTimeout = 300 * time.Millisecond
	t.Cleanup(func() { hydraTakeoverTimeout = old })

	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	select {
	case ev := <-h.netEvents:
		t.Fatalf("disconnect reported before the takeover timeout: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev := <-h.netEvents:
			if ev.Network == hydraNet1 && ev.Kind == keeper.EventDisconnected {
				b.expectClosed()
				return
			}
		case <-deadline:
			t.Fatal("no disconnect after the takeover timeout")
		}
	}
}

// TestHydraAttachStaleTokenRekeys: a standby refused with STALE_TOKEN
// makes the primary ask for a fresh token, and the next attempt uses it.
func TestHydraAttachStaleTokenRekeys(t *testing.T) {
	oldMin := hydraMinBackoff
	hydraMinBackoff = 50 * time.Millisecond
	t.Cleanup(func() { hydraMinBackoff = oldMin })

	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA := acceptScript(t, lnA)

	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	acceptB := acceptScript(t, lnB)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))

	b := awaitConn(t, acceptB)
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :ok")
	b.expect("HYDRA ATTACH sid42 0.tok")
	acceptB2 := acceptScript(t, lnB)
	b.send(":b.test FAIL HYDRA STALE_TOKEN :The attach token is of an earlier generation")
	b.expectClosed()

	a.expect("HYDRA REKEY")
	a.send(":a.test HYDRA TOKEN 0 0.fresh")
	b2 := awaitConn(t, acceptB2)
	attachStandby(t, b2, "0.fresh", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")
}

// TestHydraNotOfferedRunsWithout: a network with standbys configured on a
// server without hydra registers normally and never sends HYDRA.
func TestHydraNotOfferedRunsWithout(t *testing.T) {
	lnA, hostA, portA := listen(t)
	acceptA := acceptScript(t, lnA)
	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message sasl=PLAIN")
	if req := a.expect("CAP REQ"); strings.Contains(req, "hydra") {
		t.Fatalf("CAP REQ %q", req)
	}
	a.send(":a.test CAP * ACK :message-tags echo-message sasl")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 903 alice :ok")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome", ":a.test 376 alice :End")
	h.awaitHydra(t, HydraNotice, "does not offer")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :plain"); err != nil {
		t.Fatal(err)
	}
	if l := a.expect("PRIVMSG"); l != "PRIVMSG #c :plain" {
		t.Fatalf("got %q (a HYDRA line went out first?)", l)
	}
}

func TestHydraSlotIDsAndSeqs(t *testing.T) {
	for _, n := range []keeper.NetworkID{1, 7, 123456} {
		for k := 0; k < hydraSlotsPerNetwork; k++ {
			id := HydraSlotID(n, k)
			if k > 0 && id >= 0 {
				t.Fatalf("slot %d of %d is %d, want negative", k, n, id)
			}
			gn, gk := LogicalNetwork(id)
			if gn != n || gk != k {
				t.Fatalf("LogicalNetwork(HydraSlotID(%d,%d)) = %d,%d", n, k, gn, gk)
			}
		}
	}
	gk, gs := decodeSlotSeq(encodeSlotSeq(3, 987654321))
	if gk != 3 || gs != 987654321 {
		t.Fatalf("decode = %d,%d", gk, gs)
	}
	if encodeSlotSeq(0, 42) != 42 {
		t.Fatal("slot 0 seqs must be unchanged")
	}
}

// TestHydraResumedPrimary: a resumed brain picks the connected slot whose
// own blob names it primary, with the highest generation; without hydra
// state it falls back to the network's own ID.
func TestHydraResumedPrimary(t *testing.T) {
	blob := func(primary int, gen uint64) []keeper.BlobEntry {
		v := fmt.Sprintf(`{"session_id":"s","generation":%d,"primary":%d}`, gen, primary)
		return []keeper.BlobEntry{{Key: "self-nick", Values: [][]byte{[]byte("alice")}}, {Key: hydraBlobKey, Values: [][]byte{[]byte(v)}}}
	}
	statuses := []keeper.NetworkStatus{
		{ID: 7, State: keeper.NotConnected},
		{ID: HydraSlotID(7, 1), State: keeper.Connected, Blob: blob(1, 1)}, // demoted, stale
		{ID: HydraSlotID(7, 2), State: keeper.Connected, Blob: blob(2, 2)},
		{ID: HydraSlotID(7, 3), State: keeper.Connected}, // a standby
		{ID: 8, State: keeper.Connected},
	}
	st, live := ResumedPrimary(7, statuses)
	if !live || st.ID != HydraSlotID(7, 2) {
		t.Fatalf("ResumedPrimary(7) = %d live=%v, want slot 2", st.ID, live)
	}
	st, live = ResumedPrimary(8, statuses)
	if !live || st.ID != 8 {
		t.Fatalf("ResumedPrimary(8) = %d live=%v", st.ID, live)
	}
	if _, live = ResumedPrimary(9, statuses); live {
		t.Fatal("unknown network reported live")
	}
}

// TestHydraBlobMirror: the mirror resolves pushes like the keeper's blob
// store, so a republish recreates the same state.
func TestHydraBlobMirror(t *testing.T) {
	m := newBlobMirror()
	m.apply("isupport", keeper.BlobModeAppend, []byte("a"))
	m.apply("isupport", keeper.BlobModeAppend, []byte("b"))
	m.apply("self-nick", keeper.BlobModeReplace, []byte("x"))
	m.apply("self-nick", keeper.BlobModeReplace, []byte("y"))
	m.apply("channel:#gone", keeper.BlobModeReplace, nil)
	m.apply("channel:#gone", keeper.BlobModeDelete, nil)
	if got := m.entries["isupport"]; len(got) != 2 || string(got[1]) != "b" {
		t.Fatalf("isupport %q", got)
	}
	if got := m.entries["self-nick"]; len(got) != 1 || string(got[0]) != "y" {
		t.Fatalf("self-nick %q", got)
	}
	if _, ok := m.entries["channel:#gone"]; ok || !m.deleted["channel:#gone"] {
		t.Fatal("deleted key still present or not tombstoned")
	}
	if strings.Join(m.order, ",") != "isupport,self-nick" {
		t.Fatalf("order %v", m.order)
	}
}

// TestHydraIsolatedPrimaryErrorNotDelivered: an isolated primary is sent
// HYDRA DETACHED ISOLATED and an ERROR before the server closes it. Seen
// against ircu3: the ERROR reached clients (which take it as a
// disconnect) although a standby took over moments later. With a standby
// waiting, the detached primary's last words are not delivered, and the
// takeover proceeds.
func TestHydraIsolatedPrimaryErrorNotDelivered(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")
	h.collect(200 * time.Millisecond) // drain registration traffic

	a.send(":a.test HYDRA DETACHED ISOLATED",
		"ERROR :Closing Link: alice by a.test (Hydra primary isolated)")
	time.Sleep(100 * time.Millisecond) // let both lines arrive before the close
	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")
	for _, l := range h.collect(300 * time.Millisecond) {
		if strings.Contains(string(l.Raw), "ERROR") {
			t.Fatalf("detached primary's ERROR delivered: %s", l.Raw)
		}
	}
	select {
	case ev := <-h.netEvents:
		if ev.Network == hydraNet1 && ev.Kind == keeper.EventDisconnected {
			t.Fatalf("disconnect reported across an isolation takeover: %+v", ev)
		}
	default:
	}
}

// TestHydraLastStandbyDetachedEndsWait: seen against ircu3, a primary lost
// while its only standby was still pending ends the session, and the
// standby is detached (SPLIT) seconds later. With no standby left there is
// nothing to wait for: the network reports the disconnect at once instead
// of after the takeover timeout.
func TestHydraLastStandbyDetachedEndsWait(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	b.send(":b.test HYDRA DETACHED SPLIT")
	deadline := time.After(2 * time.Second) // the takeover timeout is 30s
	for {
		select {
		case ev := <-h.netEvents:
			if ev.Network == hydraNet1 && ev.Kind == keeper.EventDisconnected {
				b.expectClosed()
				return
			}
		case <-deadline:
			t.Fatal("still waiting for a takeover after the last standby was detached")
		}
	}
}

// TestHydraReusedSlotIgnoresOldConnection: seen against ircu3, a standby
// told HYDRA DETACHED SPLIT is followed by an ERROR from the same
// connection, but the refill had already redialed the freed slot to the
// next advised server: the stale ERROR was taken as that new attach's
// failure and closed it. Lines from a slot's previous connection must not
// touch its new one.
func TestHydraReusedSlotIgnoresOldConnection(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	lnC, hostC, portC := listen(t)
	acceptA, acceptB, acceptC := acceptScript(t, lnA), acceptScript(t, lnB), acceptScript(t, lnC)

	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d %s:%d", hostB, portB, hostC, portC))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	b.send(":b.test HYDRA DETACHED SPLIT",
		"ERROR :Closing Link: alice by b.test (Hydra session detached (SPLIT))")
	c := awaitConn(t, acceptC)
	attachStandby(t, c, "0.tok", 0) // fails if the stale ERROR closed this attach
	h.awaitHydra(t, HydraNotice, "standby attached on "+fmt.Sprintf("%s:%d", hostC, portC))
}

// TestHydraResendsUnconfirmedAfterTakeover: messages sent through a primary
// that is then cut off may never execute (its server holds and discards
// them), and losing them is not acceptable. Whatever was sent before the
// takeover and never echoed on any connection is sent again through the
// new primary; what was echoed (on the primary or only on a standby) is not.
func TestHydraResendsUnconfirmedAfterTakeover(t *testing.T) {
	old := hydraResendGrace
	hydraResendGrace = 100 * time.Millisecond
	t.Cleanup(func() { hydraResendGrace = old })

	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	cfg := hydraNetConfig()
	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, cfg)
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 903 alice :ok")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome", ":a.test HYDRA SESSION sid42 0 1:a", ":a.test HYDRA TOKEN 0 0.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB), ":a.test 376 alice :End")
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	for _, m := range []string{"#c :m1", "#c :m2", "#c :m3", "#mod :m5"} {
		if err := driver.WriteRaw(hydraNet1, "PRIVMSG "+m); err != nil {
			t.Fatal(err)
		}
		a.expect("PRIVMSG " + m)
	}
	a.send("@msgid=e1 :alice!a@h PRIVMSG #c :m1")                 // echoed on the primary
	b.send("@msgid=e3 :alice!a@h PRIVMSG #c :m3")                 // echo seen only on the standby
	a.send(":a.test 404 alice #mod :Cannot send to channel (+m)") // answered: confirmed
	time.Sleep(100 * time.Millisecond)                            // let both echoes be processed
	a.send(":a.test HYDRA DETACHED ISOLATED", "ERROR :Closing Link: alice (Hydra primary isolated)")
	time.Sleep(50 * time.Millisecond)
	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :q1"); err != nil { // queued while waiting
		t.Fatal(err)
	}
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :q2"); err != nil { // during the grace
		t.Fatal(err)
	}

	// The spec's order: unconfirmed messages first, then the queue; the
	// confirmed ones (echoed anywhere, or answered) are not resent.
	for _, want := range []string{"PRIVMSG #c :m2", "PRIVMSG #c :q1", "PRIVMSG #c :q2"} {
		if got := b.expect("PRIVMSG"); got != want {
			t.Fatalf("through the new primary: got %q, want %q", got, want)
		}
	}
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :marker"); err != nil {
		t.Fatal(err)
	}
	if got := b.expect("PRIVMSG"); got != "PRIVMSG #c :marker" {
		t.Fatalf("resent a confirmed message: %q", got)
	}
}

// TestHydraNeedsEchoMessage: hydra requires echo-message (messages a lost
// primary never delivered are found by their missing echo and resent), so
// a primary that did not negotiate it is told it runs without standbys.
func TestHydraNeedsEchoMessage(t *testing.T) {
	lnA, hostA, portA := listen(t)
	acceptA := acceptScript(t, lnA)
	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags sasl=PLAIN draft/hydra")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags sasl draft/hydra")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 903 alice :ok")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome", ":a.test 376 alice :End")
	h.awaitHydra(t, HydraNotice, "echo-message")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :plain"); err != nil {
		t.Fatal(err)
	}
	if l := a.expect("PRIVMSG"); l != "PRIVMSG #c :plain" {
		t.Fatalf("got %q", l)
	}
}

// TestHydraLostSessionReconnectsThroughAdvice: seen against ircu3, a lost
// session reconnected only to the configured server, which was down, for
// 56 s while other servers were up. Reconnects now rotate through the
// advice in force when the session ended.
func TestHydraLostSessionReconnectsThroughAdvice(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)

	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithBackoff(50*time.Millisecond, 200*time.Millisecond))
	h := startHydraHarness(t, driver)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))

	// B refuses the standby, so the session has none.
	b := awaitConn(t, acceptB)
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :ok")
	b.expect("HYDRA ATTACH")
	b2ch := acceptScript(t, lnB)
	b.send(":b.test FAIL HYDRA UNKNOWN_SESSION :No such Hydra session")
	b.expectClosed()

	// The configured server goes away entirely.
	lnA.Close()
	a.c.Close()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-h.netEvents:
			if ev.Kind != keeper.EventDisconnected {
				continue
			}
		case <-deadline:
			t.Fatal("no disconnect reported")
		}
		break
	}

	// The reconnect reaches B as a primary registration (no HYDRA ATTACH).
	b2 := awaitConn(t, b2ch)
	b2.expect("CAP LS 302")
	b2.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	b2.expect("CAP REQ")
	b2.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	b2.expect("AUTHENTICATE PLAIN")
	b2.send("AUTHENTICATE +")
	b2.expect("AUTHENTICATE ")
	b2.send(":b.test 903 alice :ok")
	if got := b2.expect("CAP END"); got != "CAP END" {
		t.Fatalf("got %q", got)
	}
	b2.send(":b.test 001 alice :Welcome", ":b.test HYDRA SESSION sid43 5 1:b", ":b.test 376 alice :End")
	h.awaitHydra(t, HydraNotice, "session enabled (generation 5)")
}

// TestHydraResendsUnconfirmedStateChanges: the spec's SHOULD — state
// changes whose effect never arrived are resent after a takeover, in order
// and without the old connection's label; ones confirmed by their effect
// (on any connection) or answered by the old primary are not, and queries
// are never resent.
func TestHydraResendsUnconfirmedStateChanges(t *testing.T) {
	old := hydraResendGrace
	hydraResendGrace = 100 * time.Millisecond
	t.Cleanup(func() { hydraResendGrace = old })

	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)
	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	sent := []string{
		"JOIN #a,#b k1,k2",
		"JOIN #c",
		"MODE #a +m",
		"MODE #a", // a query
		"TOPIC #a :new topic",
		"KICK #a bob :bye",
		"NICK alice2",
		"@label=x1 PRIVMSG #a :labelled",
	}
	for _, l := range sent {
		if err := driver.WriteRaw(hydraNet1, l); err != nil {
			t.Fatal(err)
		}
	}
	a.expect("@label=x1 PRIVMSG #a :labelled")
	a.send(":alice!a@h JOIN #a", // effect: confirmed
		":a.test 475 alice #b :Cannot join channel (+k)", // answered: confirmed
		":a.test 324 alice #a +n",                        // the query's reply
		":alice!a@h KICK #a bob :bye")                    // effect: confirmed
	b.send(":alice!a@h MODE #a +m") // effect seen only on the standby
	time.Sleep(150 * time.Millisecond)
	a.send(":a.test HYDRA DETACHED ISOLATED")
	time.Sleep(50 * time.Millisecond)
	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")

	want := []string{"JOIN #c", "TOPIC #a :new topic", "NICK alice2", "PRIVMSG #a :labelled"}
	for _, w := range want {
		got := b.expect("")
		for strings.HasPrefix(got, "PONG") || strings.HasPrefix(got, "PING") {
			got = b.expect("")
		}
		gm, _ := irc.Parse(got)
		wm, _ := irc.Parse(w)
		if len(gm.Tags) != 0 || gm.Command != wm.Command || strings.Join(gm.Params, "\x00") != strings.Join(wm.Params, "\x00") {
			t.Fatalf("resent %q, want %q", got, w)
		}
	}
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #a :marker"); err != nil {
		t.Fatal(err)
	}
	if got := b.expect(""); got != "PRIVMSG #a :marker" {
		t.Fatalf("resent a confirmed command or a query: %q", got)
	}
}

// TestHydraHandoff: a requested handoff demotes the primary to a standby
// that stays attached, promotes the other connection, and sends through it.
func TestHydraHandoff(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)
	driver, h := newHydraDriver(t)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB))
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")

	if err := driver.HydraHandoff(hydraNet1, "2:b"); err != nil {
		t.Fatal(err)
	}
	if got := a.expect("HYDRA HANDOFF"); got != "HYDRA HANDOFF 2:b" {
		t.Fatalf("sent %q", got)
	}
	a.send(":a.test HYDRA STANDBY 1 1:a")
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :via b"); err != nil {
		t.Fatal(err)
	}
	b.expect("PRIVMSG #c :via b")

	st, _ := driver.HydraStatus(hydraNet1)
	roles := map[string]int{}
	for _, s := range st.Slots {
		roles[s.Role]++
	}
	if st.Generation != 1 || roles["primary"] != 1 || roles["standby"] != 1 {
		t.Fatalf("after handoff: %+v", st)
	}
	select {
	case ev := <-h.netEvents:
		t.Fatalf("network event across a handoff: %+v", ev)
	default:
	}
}

// TestHydraServerOverride: configured standby servers replace the advice.
func TestHydraServerOverride(t *testing.T) {
	lnA, hostA, portA := listen(t)
	_, hostB, portB := listen(t)
	lnC, hostC, portC := listen(t)
	acceptA, acceptC := acceptScript(t, lnA), acceptScript(t, lnC)
	driver, h := newHydraDriver(t)
	cfg := hydraNetConfig()
	cfg.HydraServers = []string{fmt.Sprintf("%s:%d", hostC, portC)}
	driver.RegisterNetwork(hydraNet1, cfg)
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerPrimary(t, a, fmt.Sprintf("%s:%d", hostB, portB)) // advice: B only
	c := awaitConn(t, acceptC)
	attachStandby(t, c, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, fmt.Sprintf("standby attached on %s:%d", hostC, portC))
}

// TestStandbyDialConfigPlainTransport: an advised server is a client TLS
// port, so a WebSocket network's standbys (and its fallback reconnects
// through the advice) dial it as plain TLS, keeping TLS and the client
// certificate.
func TestStandbyDialConfigPlainTransport(t *testing.T) {
	base := keeper.DialConfig{Host: "edge.example", Port: 443, TLS: true, WebSocket: true, WSPath: "/irc", CertFile: "c.pem", ServerName: "edge.example"}
	cfg, err := standbyDialConfig(base, "leaf2.example:6697")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WebSocket || cfg.WSPath != "" {
		t.Fatalf("standby dial kept the WebSocket transport: %+v", cfg)
	}
	if cfg.Host != "leaf2.example" || cfg.Port != 6697 || !cfg.TLS || cfg.CertFile != "c.pem" || cfg.ServerName != "" {
		t.Fatalf("standby dial config: %+v", cfg)
	}
}

// TestStandbyDialConfigWSS: a configured wss:// standby server is dialed
// as WebSocket over TLS, with its own port (443 by default) and path; any
// other scheme is refused.
func TestStandbyDialConfigWSS(t *testing.T) {
	base := keeper.DialConfig{Host: "irc.example", Port: 6697, TLS: true, CertFile: "c.pem"}
	for _, tc := range []struct {
		server string
		port   int
		path   string
	}{
		{"wss://leaf2-ws.example", 443, ""},
		{"wss://leaf2-ws.example:8443/irc", 8443, "/irc"},
	} {
		cfg, err := standbyDialConfig(base, tc.server)
		if err != nil {
			t.Fatalf("%s: %v", tc.server, err)
		}
		if !cfg.WebSocket || !cfg.TLS || cfg.Host != "leaf2-ws.example" || cfg.Port != tc.port || cfg.WSPath != tc.path || cfg.CertFile != "c.pem" {
			t.Fatalf("%s: %+v", tc.server, cfg)
		}
	}
	for _, bad := range []string{"ws://leaf2.example", "irc://leaf2.example:6697", "wss://:443", "wss://h.example:0"} {
		if _, err := standbyDialConfig(base, bad); err == nil {
			t.Fatalf("%s accepted", bad)
		}
	}
}

// hydraPrimaryUpTo001 dials a hydra primary and walks it through CAP and
// SASL to CAP END (no HYDRA ATTACH: a primary), answering with 001.
func hydraPrimaryUpTo001(t *testing.T, driver *Driver, accept <-chan *scriptConn, host string, port int) *scriptConn {
	t.Helper()
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, accept)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 900 alice alice!alice@h alice :in", ":a.test 903 alice :ok")
	if got := a.expect("CAP END"); got != "CAP END" {
		t.Fatalf("got %q, want CAP END (a primary sends no HYDRA ATTACH)", got)
	}
	a.send(":a.test 001 alice :Welcome")
	return a
}

// TestHydraCapImpliesSession: the hydra cap with a SASL login by CAP END
// makes the registration a hydra session; the client sends nothing for it
// (HYDRA ENABLE no longer exists) and takes the HYDRA SESSION that follows
// registration, here after the end of the welcome burst.
func TestHydraCapImpliesSession(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)
	driver, h := newHydraDriver(t)
	a := hydraPrimaryUpTo001(t, driver, acceptA, hostA, portA)
	a.send(":a.test 376 alice :End")
	quiet := time.After(300 * time.Millisecond)
	for waiting := true; waiting; {
		select {
		case l := <-a.lines:
			t.Fatalf("after registration the client sent %q; it sends nothing for hydra", l)
		case <-quiet:
			waiting = false
		}
	}
	// The server's sequence after the welcome burst: SESSION, PRIMARY
	// (as after a takeover or resume), TOKEN, SERVERS.
	a.send(":a.test HYDRA SESSION sid42 0 1:a", ":a.test HYDRA PRIMARY 0", ":a.test HYDRA TOKEN 0 0.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB))
	if ev := h.awaitHydra(t, HydraNotice, "session"); !strings.Contains(ev.Text, "session enabled (generation 0)") {
		t.Fatalf("first session notice %q, want session enabled (generation 0)", ev.Text)
	}
	b := awaitConn(t, acceptB)
	attachStandby(t, b, "0.tok", 0)
	h.awaitHydra(t, HydraNotice, "standby attached")
	if st, _ := driver.HydraStatus(hydraNet1); st.SessionID != "sid42" || st.Generation != 0 {
		t.Fatalf("hydra status %+v, want session sid42 at generation 0", st)
	}
}

// TestHydraFailAfterWelcome: a server that cannot make the registration a
// hydra session says FAIL HYDRA right after 001, before the welcome burst
// ends; the network runs without standbys and is not told twice.
func TestHydraFailAfterWelcome(t *testing.T) {
	lnA, hostA, portA := listen(t)
	acceptA := acceptScript(t, lnA)
	driver, h := newHydraDriver(t)
	a := hydraPrimaryUpTo001(t, driver, acceptA, hostA, portA)
	a.send(":a.test FAIL HYDRA SESSION_LIMIT :Too many hydra sessions", ":a.test 376 alice :End")
	h.awaitHydra(t, HydraNotice, "refused a hydra session (SESSION_LIMIT)")
	deadline := time.After(400 * time.Millisecond)
	for {
		select {
		case ev := <-h.hydraEvs:
			if strings.Contains(ev.Text, "standbys") {
				t.Fatalf("second notice after FAIL HYDRA: %q", ev.Text)
			}
			continue
		case <-deadline:
		}
		break
	}
	if st, _ := driver.HydraStatus(hydraNet1); st.Enabled {
		t.Fatalf("hydra enabled after FAIL HYDRA: %+v", st)
	}
}
