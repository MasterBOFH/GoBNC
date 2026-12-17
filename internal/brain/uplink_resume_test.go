package brain

import (
	"sync"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/keeper"
)

const resumeNet keeper.NetworkID = 9

// resumeSink records what Driver reports through WithResumeStore.
type resumeSink struct {
	mu  sync.Mutex
	got []ResumeState
}

func (s *resumeSink) store(_ keeper.NetworkID, st ResumeState) {
	s.mu.Lock()
	s.got = append(s.got, st)
	s.mu.Unlock()
}

func (s *resumeSink) awaitToken(t *testing.T, tok string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		n := len(s.got)
		last := ResumeState{}
		if n > 0 {
			last = s.got[n-1]
		}
		s.mu.Unlock()
		if n > 0 && last.Token == tok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t.Fatalf("resume token %q never stored; got %+v", tok, s.got)
}

// TestUplinkResumeAfterDrop: the first connection registers afresh,
// auto-joins, and is issued a token, which becomes the session's (and is
// stored) once it registers. When it drops, the redial presents that
// token; the server resumes the session, the new connection's own token
// becomes the session's, and nothing is auto-joined (the server replays
// the channels).
func TestUplinkResumeAfterDrop(t *testing.T) {
	ln, host, port := listen(t)
	accept := acceptScript(t, ln)
	sink := &resumeSink{}
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithBackoff(20*time.Millisecond, 50*time.Millisecond), WithResumeStore(sink.store))
	startHydraHarness(t, driver)
	driver.RegisterNetwork(resumeNet, NetworkConfig{PrimaryNick: "alice", Name: "rn"})
	driver.SetChannels(resumeNet, []ChannelJoin{{Name: "#c"}})
	if err := driver.Dial(resumeNet, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}

	a := awaitConn(t, accept)
	a.expect("CAP LS 302")
	a.send(":s CAP * LS :batch draft/resume-0.6")
	a.expect("CAP REQ :batch draft/resume-0.6")
	next := acceptScript(t, ln)
	a.send(":s CAP * ACK :batch draft/resume-0.6", ":s RESUME TOKEN tok1")
	a.expect("CAP END")
	a.send(":s 001 alice :Welcome", ":s 376 alice :End of MOTD")
	a.expect("JOIN #c")
	sink.awaitToken(t, "tok1")
	a.c.Close()

	b := awaitConn(t, next)
	b.expect("CAP LS 302")
	b.send(":s CAP * LS :batch draft/resume-0.6")
	b.expect("CAP REQ")
	b.send(":s CAP * ACK :batch draft/resume-0.6", ":s RESUME TOKEN tok2")
	if got := b.expect("RESUME "); got != "RESUME tok1" {
		t.Fatalf("redial sent %q, want RESUME tok1", got)
	}
	b.send(":s RESUME SUCCESS alice",
		":s BATCH +r draft/resume-0.6",
		"@batch=r :s 001 alice :Welcome back",
		"@batch=r :s 376 alice :End of MOTD",
		"@batch=r :alice!a@h JOIN #c",
		":s BATCH -r",
		":s PING :probe")
	b.expect("PONG :probe")
	sink.awaitToken(t, "tok2")
	// Nothing else was sent: no CAP END after RESUME SUCCESS, no JOIN.
	select {
	case l := <-b.lines:
		if l != "" {
			t.Fatalf("sent %q after a resume", l)
		}
	case <-time.After(200 * time.Millisecond):
	}
}

// TestUplinkResumeSeededToken: a token persisted by an earlier process
// (NetworkConfig.ResumeToken) is presented by the first registration; a
// failed resume falls back to a fresh registration and its token takes
// over.
func TestUplinkResumeSeededToken(t *testing.T) {
	ln, host, port := listen(t)
	accept := acceptScript(t, ln)
	sink := &resumeSink{}
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithResumeStore(sink.store))
	startHydraHarness(t, driver)
	driver.RegisterNetwork(resumeNet, NetworkConfig{PrimaryNick: "alice", Name: "rn", ResumeToken: "stored"})
	if err := driver.Dial(resumeNet, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, accept)
	a.expect("CAP LS 302")
	a.send(":s CAP * LS :undernet.org/resume")
	a.expect("CAP REQ :undernet.org/resume")
	a.send(":s CAP * ACK :undernet.org/resume", ":s RESUME TOKEN fresh")
	if got := a.expect("RESUME "); got != "RESUME stored" {
		t.Fatalf("got %q, want RESUME stored", got)
	}
	a.send(":s FAIL RESUME INVALID_TOKEN :Cannot resume connection, token is not valid")
	a.expect("CAP END")
	a.send(":s 001 alice :Welcome", ":s 376 alice :End of MOTD")
	sink.awaitToken(t, "fresh")
}

// TestUplinkResumeTokenClearedOnQuit: QuitNetwork ends the session, so its
// token is dropped (and the drop stored).
func TestUplinkResumeTokenClearedOnQuit(t *testing.T) {
	sink := &resumeSink{}
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithResumeStore(sink.store))
	driver.RegisterNetwork(resumeNet, NetworkConfig{PrimaryNick: "alice", ResumeToken: "stored"})
	if got := driver.ResumeToken(resumeNet); got != "stored" {
		t.Fatalf("seeded token %q", got)
	}
	_ = driver.QuitNetwork(resumeNet, "bye", time.Second)
	if got := driver.ResumeToken(resumeNet); got != "" {
		t.Fatalf("token %q kept after QUIT", got)
	}
	sink.awaitToken(t, "")
}

// TestReconnectWithQuitStartsAfresh: an explicit reconnect ends the
// session with QUIT (a bare close would leave the server holding it) and
// drops its token, so the redial registers a new session instead of
// resuming the old one. StopNetworkWithQuit does the same without the
// redial.
func TestReconnectWithQuitStartsAfresh(t *testing.T) {
	ln, host, port := listen(t)
	accept := acceptScript(t, ln)
	sink := &resumeSink{}
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithResumeStore(sink.store))
	startHydraHarness(t, driver)
	driver.RegisterNetwork(resumeNet, NetworkConfig{PrimaryNick: "alice", Name: "rn"})
	if err := driver.Dial(resumeNet, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}
	register := func(c *scriptConn, issue string) {
		c.expect("CAP LS 302")
		c.send(":s CAP * LS :draft/resume-0.6")
		c.expect("CAP REQ")
		c.send(":s CAP * ACK :draft/resume-0.6", ":s RESUME TOKEN "+issue)
		if got := c.expect(""); got != "CAP END" {
			t.Fatalf("got %q, want CAP END (no RESUME)", got)
		}
		c.send(":s 001 alice :Welcome", ":s 376 alice :End of MOTD")
		sink.awaitToken(t, issue)
	}
	a := awaitConn(t, accept)
	register(a, "tok1")

	next := acceptScript(t, ln)
	done := make(chan error, 1)
	go func() { done <- driver.ReconnectWithQuit(resumeNet, "QUIT :new settings", time.Second) }()
	if got := a.expect("QUIT"); got != "QUIT :new settings" {
		t.Fatalf("got %q", got)
	}
	a.expectClosed()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	b := awaitConn(t, next)
	register(b, "tok2")

	if err := driver.StopNetworkWithQuit(resumeNet, "QUIT :bye", time.Second); err != nil {
		t.Fatal(err)
	}
	if got := b.expect("QUIT"); got != "QUIT :bye" {
		t.Fatalf("got %q", got)
	}
	sink.awaitToken(t, "")
}
