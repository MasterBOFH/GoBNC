package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/pkg/moduleapi/wire"
)

// noIPSANListener is a TLS server with a self-signed certificate that names only a DNS name, so a
// client dialing it by IP address with verification on fails the handshake: "tls: failed to verify
// certificate: x509: ..." (this Go verifies the chain first, so the test sees "certificate signed
// by unknown authority"; with a trusted chain the same path reports "cannot validate certificate
// for <ip> because it doesn't contain any IP SANs"). accepts counts the connections it took.
func noIPSANListener(t *testing.T) (host string, port int, accepts *atomic.Int32) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "irc.example.invalid"},
		DNSNames:     []string{"irc.example.invalid"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepts = &atomic.Int32{}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			go func() {
				_ = c.(*tls.Conn).Handshake() // fails: the client refuses the certificate
				_ = c.Close()
			}()
		}
	}()
	h, p, _ := net.SplitHostPort(ln.Addr().String())
	port, _ = strconv.Atoi(p)
	return h, port, accepts
}

// A network added with an address its server's certificate does not name never connects: the
// TLS handshake fails, the keeper reports a failed DialResult (no NetworkEvent), and the Driver
// redials in the background. That result used to be dropped by the demux: the session stayed
// "connecting", modules (the lite client) were told nothing and the Server buffer stayed empty.
// Now the session goes down with the reason: modules get a state event naming it, the Server
// buffer holds one State row with it, and the redials of the same outage add no further row.
func TestDialFailureToModules(t *testing.T) {
	rk := startResumeTestKeeper(t)
	s, sock := moduleTestServer(t, "networks")
	s.startModules(s.runCtx)

	host, port, accepts := noIPSANListener(t)
	if _, err := s.Store().UpsertNetwork(s.runCtx, store.Network{Name: "net1", Host: host, Port: port, TLS: true,
		Nick: "alice", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	n, err := s.Store().NetworkByName(s.runCtx, "net1")
	if err != nil {
		t.Fatal(err)
	}
	mod := dialTestModule(t, sock)
	var hello wire.HelloResult
	if werr := mod.call(wire.MethodHello, wire.HelloParams{API: 1, Module: "m", Features: []string{"networks"}}, &hello); werr != nil {
		t.Fatal(werr)
	}
	rk.attach(t, s, []store.Network{n}) // boot: register, LiveReady, dial

	const why = "tls: failed to verify certificate: x509: "
	data := mod.waitEvent(wire.EventNetwork, 10*time.Second, networkEventMatching(n.ID, wire.ChangeState, wire.NetDisconnected))
	var ev wire.NetworkEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ev.Message, why) || ev.Time == "" {
		t.Fatalf("state event = %+v, want a message naming %q and its row's time", ev, why)
	}

	// The Driver redials (1s backoff); wait for a second failed attempt.
	deadline := time.Now().Add(10 * time.Second)
	for accepts.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("no redial: %d attempts", accepts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // let the second failure reach the session

	rows, err := s.Store().MessagesLatest(s.runCtx, n.ID, store.ServerRowsTarget, 50)
	if err != nil {
		t.Fatal(err)
	}
	var states []string
	for _, r := range rows {
		if r.Command == wire.HistoryStateCommand {
			states = append(states, r.Text)
		}
	}
	if len(states) != 1 {
		t.Fatalf("Server buffer State rows = %q, want one for the outage", states)
	}
	var row struct {
		Connected bool   `json:"connected"`
		Message   string `json:"message"`
		Timestamp string `json:"timestamp"`
	}
	if err := json.Unmarshal([]byte(states[0]), &row); err != nil {
		t.Fatal(err)
	}
	if row.Connected || !strings.Contains(row.Message, why) || row.Timestamp != ev.Time {
		t.Fatalf("State row = %s; event %+v", states[0], ev)
	}
	s.mu.RLock()
	sess := s.sess["net1"]
	s.mu.RUnlock()
	if st := sess.State(); st != wire.NetDisconnected {
		t.Fatalf("session state = %q, want %q", st, wire.NetDisconnected)
	}
}
