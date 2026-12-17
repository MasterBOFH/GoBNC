package brain

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/keeper"
)

// registerResumablePrimary walks a hydra primary that also negotiates
// resume through registration, its token ptok, and the hydra session the
// server starts right after 001, advising standbyAddr ("" for no advice).
func registerResumablePrimary(t *testing.T, a *scriptConn, ptok, standbyAddr string) {
	t.Helper()
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message batch sasl=PLAIN draft/hydra draft/resume-0.6")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags echo-message batch sasl draft/hydra draft/resume-0.6", ":a.test RESUME TOKEN "+ptok)
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 900 alice alice!alice@h alice :You are now logged in", ":a.test 903 alice :SASL authentication successful")
	a.expect("CAP END")
	a.send(":a.test 001 alice :Welcome")
	a.send(":a.test HYDRA SESSION sid42 0 1:a", ":a.test HYDRA TOKEN 0 0.tok", ":a.test HYDRA SERVERS "+standbyAddr,
		":a.test 376 alice :End of MOTD")
}

// TestHydraPromotionMakesStandbyTokenTheSessions: every connection gets
// its own resume token; when a standby is promoted, its token becomes the
// session's (and is stored).
func TestHydraPromotionMakesStandbyTokenTheSessions(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)
	sink := &resumeSink{}
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithResumeStore(sink.store))
	h := startHydraHarness(t, driver)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerResumablePrimary(t, a, "ptok", fmt.Sprintf("%s:%d", hostB, portB))
	sink.awaitToken(t, "ptok")

	b := awaitConn(t, acceptB)
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra draft/resume-0.6")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra draft/resume-0.6", ":b.test RESUME TOKEN stok")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :SASL authentication successful")
	if got := b.expect("HYDRA ATTACH"); got != "HYDRA ATTACH sid42 0.tok" {
		t.Fatalf("standby sent %q (a standby never sends RESUME)", got)
	}
	b.expect("CAP END")
	b.send(":b.test 001 alice :Welcome", ":b.test HYDRA STANDBY 0 2:b")
	h.awaitHydra(t, HydraNotice, "standby attached")
	if got := driver.ResumeToken(hydraNet1); got != "ptok" {
		t.Fatalf("a standby's token replaced the session's: %q", got)
	}

	a.c.Close()
	h.awaitHydra(t, HydraNotice, "waiting for a standby")
	b.send(":b.test HYDRA PRIMARY 1", ":b.test HYDRA TOKEN 1 1.tok")
	h.awaitHydra(t, HydraPromoted, "promoted")
	sink.awaitToken(t, "stok")
}

// TestHydraResumeAdoptsPrimary: the primary is lost with no standby, so
// the session is lost; the reconnect resumes it with the session's token.
// The resumed connection is the session's primary: the server says HYDRA
// SESSION, PRIMARY and TOKEN right after the replay, and standbys are
// attached again under that session id with the new token.
func TestHydraResumeAdoptsPrimary(t *testing.T) {
	lnA, hostA, portA := listen(t)
	lnB, hostB, portB := listen(t)
	acceptA, acceptB := acceptScript(t, lnA), acceptScript(t, lnB)
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0), WithBackoff(20*time.Millisecond, 50*time.Millisecond))
	startHydraHarness(t, driver)
	driver.RegisterNetwork(hydraNet1, hydraNetConfig())
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: hostA, Port: portA}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, acceptA)
	registerResumablePrimary(t, a, "ptok", "")
	next := acceptScript(t, lnA)
	a.c.Close()

	a2 := awaitConn(t, next)
	a2.expect("CAP LS 302")
	a2.send(":a.test CAP * LS :message-tags echo-message batch sasl=PLAIN draft/hydra draft/resume-0.6")
	a2.expect("CAP REQ")
	a2.send(":a.test CAP * ACK :message-tags echo-message batch sasl draft/hydra draft/resume-0.6", ":a.test RESUME TOKEN ptok2")
	a2.expect("AUTHENTICATE PLAIN")
	a2.send("AUTHENTICATE +")
	a2.expect("AUTHENTICATE ")
	a2.send(":a.test 903 alice :SASL authentication successful")
	if got := a2.expect("RESUME "); got != "RESUME ptok" {
		t.Fatalf("got %q, want RESUME ptok", got)
	}
	a2.send(":a.test RESUME SUCCESS alice",
		":a.test BATCH +r draft/resume-0.6",
		"@batch=r :a.test 001 alice :Welcome back",
		"@batch=r :a.test 376 alice :End of MOTD",
		"@batch=r :alice!alice@h JOIN #c",
		":a.test BATCH -r",
		":a.test HYDRA SESSION sid42 1 3:a",
		":a.test HYDRA PRIMARY 1",
		":a.test HYDRA TOKEN 1 1.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB))

	b := awaitConn(t, acceptB)
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :ok")
	if got := b.expect("HYDRA ATTACH"); got != "HYDRA ATTACH sid42 1.tok" {
		t.Fatalf("standby sent %q, want the resumed session's id and new token", got)
	}
	st, _ := driver.HydraStatus(hydraNet1)
	if !st.Enabled || st.SessionID != "sid42" || st.Generation != 1 {
		t.Fatalf("hydra status after resume: %+v", st)
	}
}

// TestHydraResumedNonHydraSession: a resumed hydra session's server says
// HYDRA SESSION as the first line after the resume batch ends; anything
// else there means the session is an ordinary one, which runs without
// standbys (a resume has no CAP END, where the cap makes a session hydra).
// Nothing is sent for it (there is no HYDRA ENABLE).
func TestHydraResumedNonHydraSession(t *testing.T) {
	ln, host, port := listen(t)
	accept := acceptScript(t, ln)
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0))
	h := startHydraHarness(t, driver)
	cfg := hydraNetConfig()
	cfg.ResumeToken = "ptok"
	driver.RegisterNetwork(hydraNet1, cfg)
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, accept)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra draft/resume-0.6")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags echo-message sasl draft/hydra draft/resume-0.6")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 900 alice alice!alice@h alice :in", ":a.test 903 alice :ok")
	a.expect("RESUME ptok")
	a.send(":a.test RESUME SUCCESS alice",
		":a.test BATCH +r draft/resume-0.6",
		"@batch=r :a.test 001 alice :Welcome back",
		"@batch=r :a.test 376 alice :End",
		":a.test BATCH -r",
		":bob!b@h PRIVMSG alice :first line after the replay")
	h.awaitHydra(t, HydraNotice, "not a hydra session")
	if err := driver.WriteRaw(hydraNet1, "PRIVMSG #c :after"); err != nil {
		t.Fatal(err)
	}
	if l := a.expect(""); l != "PRIVMSG #c :after" {
		t.Fatalf("got %q, want the PRIVMSG (nothing sent for hydra)", l)
	}
}

// TestHydraRestoreKeepsStandbyResumeToken: a standby's own resume token is
// kept in the hydra blob, so a promotion after a brain restart still makes
// it the session's.
func TestHydraRestoreKeepsStandbyResumeToken(t *testing.T) {
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0))
	driver.hydraSetTarget(hydraNet1, 1, nil)
	blob, _ := json.Marshal(hydraBlob{SessionID: "sid42", Generation: 0, Token: "0.tok", Primary: 0,
		Standbys: []hydraBlobSlot{{Slot: 1, Server: "b.test:6697", ResumeToken: "stok"}}})
	entries := []keeper.BlobEntry{{Key: hydraBlobKey, Values: [][]byte{blob}}}
	statuses := []keeper.NetworkStatus{
		{ID: hydraNet1, State: keeper.Connected, Epoch: 1, Blob: entries},
		{ID: HydraSlotID(hydraNet1, 1), State: keeper.Connected, Epoch: 1, Blob: entries},
	}
	driver.RestoreHydra(hydraNet1, statuses[0], statuses)
	driver.hydraMu.Lock()
	defer driver.hydraMu.Unlock()
	hn := driver.hydra[hydraNet1]
	if s := hn.slots[1]; s == nil || s.resumeToken != "stok" {
		t.Fatalf("standby slot after restore: %+v", s)
	}
}

// TestHydraResumeLearnsSessionID: the server repeats HYDRA SESSION after a
// RESUME of a hydra session (before PRIMARY and TOKEN), so a restarted
// GoBNC, which keeps only the resume token, attaches standbys again.
func TestHydraResumeLearnsSessionID(t *testing.T) {
	ln, host, port := listen(t)
	lnB, hostB, portB := listen(t)
	accept, acceptB := acceptScript(t, ln), acceptScript(t, lnB)
	client := newAttachedLiveClient(t)
	driver := NewDriver(client, WithKeepalive(0, 0))
	h := startHydraHarness(t, driver)
	cfg := hydraNetConfig()
	cfg.ResumeToken = "ptok" // all that is stored across a restart
	driver.RegisterNetwork(hydraNet1, cfg)
	if err := driver.Dial(hydraNet1, keeper.DialConfig{Host: host, Port: port}, 0); err != nil {
		t.Fatal(err)
	}
	a := awaitConn(t, accept)
	a.expect("CAP LS 302")
	a.send(":a.test CAP * LS :message-tags echo-message batch sasl=PLAIN draft/hydra draft/resume-0.6")
	a.expect("CAP REQ")
	a.send(":a.test CAP * ACK :message-tags echo-message batch sasl draft/hydra draft/resume-0.6")
	a.expect("AUTHENTICATE PLAIN")
	a.send("AUTHENTICATE +")
	a.expect("AUTHENTICATE ")
	a.send(":a.test 900 alice alice!alice@h alice :in", ":a.test 903 alice :ok")
	a.expect("RESUME ptok")
	a.send(":a.test RESUME SUCCESS alice",
		":a.test BATCH +r draft/resume-0.6",
		"@batch=r :a.test 001 alice :Welcome back",
		"@batch=r :a.test 376 alice :End of MOTD",
		":a.test BATCH -r",
		":a.test HYDRA SESSION sid77 3 9:a",
		":a.test HYDRA PRIMARY 3",
		":a.test HYDRA TOKEN 3 3.tok",
		fmt.Sprintf(":a.test HYDRA SERVERS %s:%d", hostB, portB))

	b := awaitConn(t, acceptB)
	b.expect("CAP LS 302")
	b.send(":b.test CAP * LS :message-tags echo-message sasl=PLAIN draft/hydra")
	b.expect("CAP REQ")
	b.send(":b.test CAP * ACK :message-tags echo-message sasl draft/hydra")
	b.expect("AUTHENTICATE PLAIN")
	b.send("AUTHENTICATE +")
	b.expect("AUTHENTICATE ")
	b.send(":b.test 903 alice :ok")
	if got := b.expect("HYDRA ATTACH"); got != "HYDRA ATTACH sid77 3.tok" {
		t.Fatalf("standby sent %q, want the session id the server repeated", got)
	}
	// The first session notice is the enable, not "not a hydra session".
	if ev := h.awaitHydra(t, HydraNotice, "session"); !strings.Contains(ev.Text, "session enabled (generation 3)") {
		t.Fatalf("first session notice %q, want session enabled (generation 3)", ev.Text)
	}
	if st, _ := driver.HydraStatus(hydraNet1); !st.Enabled || st.SessionID != "sid77" || st.Generation != 3 {
		t.Fatalf("hydra status %+v", st)
	}
}
