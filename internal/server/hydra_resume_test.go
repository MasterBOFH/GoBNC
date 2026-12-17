package server

import (
	"bufio"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/brain"
	"github.com/MasterBOFH/GoBNC/internal/keeper"
	"github.com/MasterBOFH/GoBNC/internal/store"
)

// hydraConn is one fake-ircd connection driven line by line by the test.
type hydraConn struct {
	t     *testing.T
	c     net.Conn
	lines chan string
}

// hydraListener accepts connections in order onto a channel.
func hydraListener(t *testing.T) (string, int, <-chan *hydraConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	out := make(chan *hydraConn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			hc := &hydraConn{t: t, c: c, lines: make(chan string, 256)}
			t.Cleanup(func() { c.Close() })
			go func() {
				defer close(hc.lines)
				r := bufio.NewReader(c)
				for {
					l, err := r.ReadString('\n')
					if err != nil {
						return
					}
					hc.lines <- strings.TrimRight(l, "\r\n")
				}
			}()
			out <- hc
		}
	}()
	a := ln.Addr().(*net.TCPAddr)
	return a.IP.String(), a.Port, out
}

func nextConn(t *testing.T, ch <-chan *hydraConn) *hydraConn {
	t.Helper()
	select {
	case c := <-ch:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("no connection accepted")
		return nil
	}
}

func (h *hydraConn) send(lines ...string) {
	for _, l := range lines {
		fmt.Fprintf(h.c, "%s\r\n", l)
	}
}

func (h *hydraConn) expect(prefix string) string {
	h.t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case l, ok := <-h.lines:
			if !ok {
				h.t.Fatalf("connection closed waiting for %q", prefix)
			}
			if strings.HasPrefix(l, prefix) {
				return l
			}
		case <-deadline:
			h.t.Fatalf("timed out waiting for %q", prefix)
		}
	}
}

// saslHandshake answers CAP LS/REQ and a SASL PLAIN exchange.
func (h *hydraConn) saslHandshake(server string) {
	h.t.Helper()
	h.expect("CAP LS")
	h.send(":" + server + " CAP * LS :message-tags echo-message server-time sasl=PLAIN draft/hydra")
	h.expect("CAP REQ")
	h.send(":" + server + " CAP * ACK :message-tags echo-message server-time sasl draft/hydra")
	h.expect("AUTHENTICATE PLAIN")
	h.send("AUTHENTICATE +")
	h.expect("AUTHENTICATE ")
	h.send(":"+server+" 900 alice alice!alice@host alice :You are now logged in",
		":"+server+" 903 alice :SASL authentication successful")
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	waitForWithin(t, what, 5*time.Second, cond)
}

func waitForWithin(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func hydraBlobGeneration(entries []keeper.BlobEntry) (uint64, bool) {
	_, gen, ok := brain.HydraBlobPrimary(entries)
	return gen, ok
}

func blobHas(entries []keeper.BlobEntry, key string) bool {
	for _, e := range entries {
		if e.Key == key && len(e.Values) > 0 {
			return true
		}
	}
	return false
}

// TestResumeOnPromotedHydraSlot: after a standby took over from a lost
// primary, a restarted brain resumes the network on the promoted slot —
// registered from the blob re-pushed to that slot, hydra state restored,
// nothing redialed or re-registered — and keeps receiving and sending
// through it.
func TestResumeOnPromotedHydraSlot(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	rk := startResumeTestKeeper(t)
	hostA, portA, acceptA := hydraListener(t)
	hostB, portB, acceptB := hydraListener(t)

	s1 := newResumeTestServer(t, dbPath)
	if _, err := s1.Store().UpsertNetwork(s1.runCtx, store.Network{
		Name: "net1", Host: hostA, Port: portA, Nick: "alice", Enabled: true,
		SASL: true, SASLUser: "alice", SASLPass: "secret", HydraStandbys: 1,
	}); err != nil {
		t.Fatal(err)
	}
	n, err := s1.Store().NetworkByName(s1.runCtx, "net1")
	if err != nil {
		t.Fatal(err)
	}
	rk.attach(t, s1, []store.Network{n})

	a := nextConn(t, acceptA)
	a.saslHandshake("a.test")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome", ":a.test 005 alice NICKLEN=30 :are supported", ":a.test 376 alice :End of MOTD")
	a.send(":a.test HYDRA SESSION sid1 0 1:a", ":a.test HYDRA TOKEN 0 0.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB))

	b := nextConn(t, acceptB)
	b.saslHandshake("b.test")
	b.expect("HYDRA ATTACH sid1 0.tok")
	b.expect("CAP END")
	b.send(":b.test 001 alice :Welcome", ":b.test HYDRA STANDBY 0 2:b")

	sess1, err := s1.Session("net1")
	if err != nil {
		t.Fatal(err)
	}
	waitForRegistered(t, "net1", sess1.Registered)
	waitFor(t, "standby attached", func() bool {
		st, _ := s1.driver.HydraStatus(n.ID)
		for _, sl := range st.Slots {
			if sl.Role == "standby" {
				return true
			}
		}
		return false
	})

	// The primary's connection is lost and the standby takes over.
	a.c.Close()
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	var slotID keeper.NetworkID
	waitFor(t, "promotion", func() bool {
		st, ok := s1.driver.HydraStatus(n.ID)
		if !ok || st.Generation != 1 || len(st.Slots) == 0 || st.Slots[0].Role != "primary" {
			return false
		}
		slotID = brain.HydraSlotID(n.ID, st.Slots[0].Slot)
		return true
	})
	// Within 2s: a blob push whose result came back tagged with the slot
	// that was primary when it was sent (the primary changed meanwhile)
	// used to go unanswered, stalling the demux for PushBlob's 5s timeout.
	waitForWithin(t, "blob republished to the promoted slot", 2*time.Second, func() bool {
		k := rk.mgr.Network(slotID)
		if k == nil {
			return false
		}
		blob := k.BlobSnapshot()
		gen, ok := hydraBlobGeneration(blob)
		return ok && gen == 1 && blobHas(blob, "self-nick")
	})

	// A message delivered and stored before the restart.
	b.send("@msgid=pre1 :bob!bob@host PRIVMSG alice :before the restart")
	waitForHistoryCount(t, s1.Store(), n.ID, "bob", 1)

	// Restart the brain.
	_ = s1.keeperClient.Close()
	s2 := newResumeTestServer(t, dbPath)
	rk.attach(t, s2, []store.Network{n})
	sess2, err := s2.Session("net1")
	if err != nil {
		t.Fatal(err)
	}
	waitForRegistered(t, "net1 (resumed on the hydra slot)", sess2.Registered)
	if got := sess2.Nick(); got != "alice" {
		t.Fatalf("resumed nick %q", got)
	}
	st, ok := s2.driver.HydraStatus(n.ID)
	if !ok || !st.Enabled || st.Generation != 1 || st.SessionID != "sid1" {
		t.Fatalf("hydra state not restored: %+v ok=%v", st, ok)
	}

	// Nothing was redialed: no new connection to either server, and the
	// promoted connection was not re-registered.
	select {
	case c := <-acceptA:
		t.Fatalf("resumed brain dialed the old primary's server: %v", c.c.RemoteAddr())
	case c := <-acceptB:
		t.Fatalf("resumed brain dialed a new connection: %v", c.c.RemoteAddr())
	case <-time.After(300 * time.Millisecond):
	}

	// The same message arriving again after the restart (as another
	// connection's unacknowledged copy would) is a duplicate: the resumed
	// brain seeded its seen set from history. Then a new message flows.
	b.send("@msgid=pre1 :bob!bob@host PRIVMSG alice :before the restart")
	b.send("@msgid=r1 :bob!bob@host PRIVMSG alice :still here?")
	waitForHistoryCount(t, s2.Store(), n.ID, "bob", 2)
	time.Sleep(200 * time.Millisecond)
	if c := historyCount(t, s2.Store(), n.ID, "bob"); c != 2 {
		t.Fatalf("history for bob = %d after the restart, want 2 (pre1 delivered twice?)", c)
	}
	if err := s2.driver.WriteRaw(n.ID, "PRIVMSG bob :yes"); err != nil {
		t.Fatal(err)
	}
	for {
		l := b.expect("")
		if strings.HasPrefix(l, "CAP LS") || strings.HasPrefix(l, "NICK ") {
			t.Fatalf("resumed brain re-registered the promoted connection: %q", l)
		}
		if l == "PRIVMSG bob :yes" {
			break
		}
	}
}

// TestResumeAfterTakeoverWhileBrainDown: the primary is lost and a standby
// promoted while no brain is attached (a takeover during a reload, or a
// brain that died before re-pushing the session's state after one). The
// keeper wipes the lost primary's blob, but every standby carries the
// session's state, and the standby's HYDRA PRIMARY is still
// unacknowledged: the resumed brain resumes from the standby, waits for
// the takeover, and completes it when the keeper redelivers the line —
// without redialing or re-registering anything.
func TestResumeAfterTakeoverWhileBrainDown(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	rk := startResumeTestKeeper(t)
	hostA, portA, acceptA := hydraListener(t)
	hostB, portB, acceptB := hydraListener(t)

	s1 := newResumeTestServer(t, dbPath)
	if _, err := s1.Store().UpsertNetwork(s1.runCtx, store.Network{
		Name: "net1", Host: hostA, Port: portA, Nick: "alice", Enabled: true,
		SASL: true, SASLUser: "alice", SASLPass: "secret", HydraStandbys: 1,
	}); err != nil {
		t.Fatal(err)
	}
	n, err := s1.Store().NetworkByName(s1.runCtx, "net1")
	if err != nil {
		t.Fatal(err)
	}
	rk.attach(t, s1, []store.Network{n})

	a := nextConn(t, acceptA)
	a.saslHandshake("a.test")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome", ":a.test 005 alice NICKLEN=30 :are supported", ":a.test 376 alice :End of MOTD")
	a.send(":a.test HYDRA SESSION sid1 0 1:a", ":a.test HYDRA TOKEN 0 0.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB))
	b := nextConn(t, acceptB)
	b.saslHandshake("b.test")
	b.expect("HYDRA ATTACH sid1 0.tok")
	b.expect("CAP END")
	b.send(":b.test 001 alice :Welcome", ":b.test HYDRA STANDBY 0 2:b")

	sess1, err := s1.Session("net1")
	if err != nil {
		t.Fatal(err)
	}
	waitForRegistered(t, "net1", sess1.Registered)
	var slotB keeper.NetworkID
	waitFor(t, "standby attached", func() bool {
		st, _ := s1.driver.HydraStatus(n.ID)
		for _, sl := range st.Slots {
			if sl.Role == "standby" {
				slotB = brain.HydraSlotID(n.ID, sl.Slot)
				return true
			}
		}
		return false
	})
	waitFor(t, "session state on the standby's connection", func() bool {
		k := rk.mgr.Network(slotB)
		return k != nil && blobHas(k.BlobSnapshot(), "self-nick") && blobHas(k.BlobSnapshot(), "hydra")
	})

	// The brain goes away; then the primary is lost and B promoted.
	_ = s1.keeperClient.Close()
	time.Sleep(100 * time.Millisecond)
	a.c.Close()
	waitFor(t, "the keeper to see the primary gone", func() bool {
		st, _ := rk.mgr.Network(n.ID).State()
		return st != keeper.Connected
	})
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	time.Sleep(100 * time.Millisecond)

	s2 := newResumeTestServer(t, dbPath)
	rk.attach(t, s2, []store.Network{n})
	sess2, err := s2.Session("net1")
	if err != nil {
		t.Fatal(err)
	}
	waitForRegistered(t, "net1 (resumed from the standby)", sess2.Registered)
	if got := sess2.Nick(); got != "alice" {
		t.Fatalf("resumed nick %q", got)
	}
	waitFor(t, "the redelivered promotion", func() bool {
		st, _ := s2.driver.HydraStatus(n.ID)
		return st.Generation == 1 && !st.Awaiting && len(st.Slots) == 1 && st.Slots[0].Role == "primary" &&
			brain.HydraSlotID(n.ID, st.Slots[0].Slot) == slotB
	})
	select {
	case c := <-acceptA:
		t.Fatalf("resumed brain dialed the lost primary's server: %v", c.c.RemoteAddr())
	case c := <-acceptB:
		t.Fatalf("resumed brain dialed a new connection: %v", c.c.RemoteAddr())
	case <-time.After(300 * time.Millisecond):
	}
	if err := s2.driver.WriteRaw(n.ID, "PRIVMSG bob :through b"); err != nil {
		t.Fatal(err)
	}
	for {
		l := b.expect("")
		if strings.HasPrefix(l, "CAP LS") || strings.HasPrefix(l, "NICK ") {
			t.Fatalf("resumed brain re-registered the promoted connection: %q", l)
		}
		if l == "PRIVMSG bob :through b" {
			break
		}
	}
}
