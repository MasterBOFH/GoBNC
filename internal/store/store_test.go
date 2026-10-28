package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMigrateIdempotent(t *testing.T) {
	p := filepath.Join(t.TempDir(), "t.db")
	s, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	s2.Close()
}

func TestOpenDBFileModeOwnerOnly(t *testing.T) {
	p := filepath.Join(t.TempDir(), "t.db")
	s, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	assertOwnerOnly(t, p)
}

func TestOpenChmodsWorldReadableDB(t *testing.T) {
	p := filepath.Join(t.TempDir(), "t.db")
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	assertOwnerOnly(t, p)
}

func assertOwnerOnly(t *testing.T, path string) {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm&0o077 != 0 {
		t.Fatalf("%s mode=%04o want owner-only", path, perm)
	}
}

func TestNetworkFloodFields(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.UpsertNetwork(ctx, Network{
		Name: "n", Host: "h", Port: 6667, Nick: "me", Enabled: true,
		FloodBurst: 4096, FloodRate: 512.5,
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.FloodBurst != 4096 || n.FloodRate != 512.5 {
		t.Fatalf("flood fields: burst=%d rate=%g", n.FloodBurst, n.FloodRate)
	}
	if list, err := s.ListNetworks(ctx); err != nil || len(list) != 1 || list[0].FloodBurst != 4096 {
		t.Fatalf("%+v %v", list, err)
	}
}

func TestNetworkFloodLinesField(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	base := Network{Name: "n", Host: "h", Port: 6667, Nick: "me", Enabled: true}
	if _, err := s.UpsertNetwork(ctx, base); err != nil {
		t.Fatal(err)
	}
	if n, err := s.NetworkByName(ctx, "n"); err != nil || n.FloodLines {
		t.Fatalf("new network FloodLines=%v err=%v, want false", n.FloodLines, err)
	}
	on := base
	on.FloodLines = true
	if _, err := s.UpsertNetwork(ctx, on); err != nil {
		t.Fatal(err)
	}
	if n, err := s.NetworkByName(ctx, "n"); err != nil || !n.FloodLines {
		t.Fatalf("NetworkByName FloodLines=%v err=%v, want true", n.FloodLines, err)
	}
	if list, err := s.ListNetworks(ctx); err != nil || len(list) != 1 || !list[0].FloodLines {
		t.Fatalf("ListNetworks %+v %v, want FloodLines", list, err)
	}
}

func TestNetworkNickRecoveryFields(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.UpsertNetwork(ctx, Network{
		Name: "n", Host: "h", Port: 6667, Nick: "me", AltNick: "me2", NickRecovery: true, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.AltNick != "me2" || !n.NickRecovery {
		t.Fatalf("got alt=%q recovery=%v", n.AltNick, n.NickRecovery)
	}
	n.NickRecovery = false
	n.AltNick = ""
	if _, err := s.UpsertNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	n, err = s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.AltNick != "" || n.NickRecovery {
		t.Fatalf("after clear: alt=%q recovery=%v", n.AltNick, n.NickRecovery)
	}
}

func TestNetworkTLSNoVerify(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.UpsertNetwork(ctx, Network{
		Name: "n", Host: "h", Port: 6697, Nick: "me", TLS: true, TLSNoVerify: true, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if !n.TLSNoVerify {
		t.Fatal("expected tls_noverify=true")
	}
	n.TLSNoVerify = false
	if _, err := s.UpsertNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	n, err = s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.TLSNoVerify {
		t.Fatal("expected tls_noverify=false after clear")
	}
}

func TestNetworkTLSCertPaths(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.UpsertNetwork(ctx, Network{
		Name: "n", Host: "h", Port: 6697, Nick: "me", TLS: true, Enabled: true,
		TLSCert: "certs/net.crt", TLSKey: "certs/net.key",
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.TLSCert != "certs/net.crt" || n.TLSKey != "certs/net.key" {
		t.Fatalf("got cert=%q key=%q", n.TLSCert, n.TLSKey)
	}
	n.TLSCert = "none"
	n.TLSKey = ""
	if _, err := s.UpsertNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	n, err = s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.TLSCert != "none" || n.TLSKey != "" {
		t.Fatalf("after clear: cert=%q key=%q", n.TLSCert, n.TLSKey)
	}
}

func TestNetworkBindHost(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.UpsertNetwork(ctx, Network{
		Name: "n", Host: "h", Port: 6697, Nick: "me", TLS: true, Enabled: true,
		BindHost: "203.0.113.10",
	})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.BindHost != "203.0.113.10" {
		t.Fatalf("got bind_host=%q", n.BindHost)
	}
	n.BindHost = "none"
	if _, err := s.UpsertNetwork(ctx, n); err != nil {
		t.Fatal(err)
	}
	n, err = s.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if n.BindHost != "none" {
		t.Fatalf("after clear: bind_host=%q", n.BindHost)
	}
}

func TestNetworkCRUD(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{
		Name: "libera", Host: "irc.libera.chat", Port: 6697, TLS: true, Nick: "gobnc", Enabled: true,
	})
	if err != nil || id == 0 {
		t.Fatalf("id=%d err=%v", id, err)
	}
	n, err := s.NetworkByName(ctx, "libera")
	if err != nil || n.Host != "irc.libera.chat" {
		t.Fatalf("%+v %v", n, err)
	}
	if err := s.AddChannel(ctx, id, "#gobnc", "secret"); err != nil {
		t.Fatal(err)
	}
	chs, err := s.ListChannels(ctx, id)
	if err != nil || len(chs) != 1 || chs[0].Name != "#gobnc" || chs[0].Key != "secret" {
		t.Fatalf("%v %v", chs, err)
	}
	if err := s.RemoveChannel(ctx, id, "#gobnc"); err != nil {
		t.Fatal(err)
	}
	chs, err = s.ListChannels(ctx, id)
	if err != nil || len(chs) != 0 {
		t.Fatalf("after remove: %v %v", chs, err)
	}
	list, err := s.ListNetworks(ctx)
	if err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	if err := s.DeleteNetwork(ctx, "libera"); err != nil {
		t.Fatal(err)
	}
}

func TestAuthFingerprint(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	if err := s.SetPasswordHash(ctx, "argon2id$..."); err != nil {
		t.Fatal(err)
	}
	h, err := s.PasswordHash(ctx)
	if err != nil || h != "argon2id$..." {
		t.Fatal(h, err)
	}
	fp := "aabbccdd00112233445566778899aabbccddeeff00112233445566778899aaaa"
	if err := s.AddFingerprint(ctx, fp, "laptop"); err != nil {
		t.Fatal(err)
	}
	ok, err := s.HasFingerprint(ctx, fp)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	ok, _ = s.HasFingerprint(ctx, "nope")
	if ok {
		t.Fatal("expected miss")
	}
	list, err := s.ListFingerprints(ctx)
	if err != nil || len(list) != 1 || list[0].Fingerprint != fp || list[0].Label != "laptop" {
		t.Fatalf("%+v %v", list, err)
	}
	fp2 := "bbccddee00112233445566778899aabbccddeeff00112233445566778899bbbb"
	if err := s.AddFingerprint(ctx, fp2, "phone"); err != nil {
		t.Fatal(err)
	}
	got, err := s.ResolveFingerprint(ctx, "#2")
	if err != nil || got != fp2 {
		t.Fatalf("resolve #2: %q %v", got, err)
	}
	got, err = s.ResolveFingerprint(ctx, "2")
	if err != nil || got != fp2 {
		t.Fatalf("resolve 2: %q %v", got, err)
	}
	got, err = s.ResolveFingerprint(ctx, "bbccddee")
	if err != nil || got != fp2 {
		t.Fatalf("resolve prefix: %q %v", got, err)
	}
	if err := s.RemoveFingerprint(ctx, fp2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResolveFingerprint(ctx, "#2"); err == nil {
		t.Fatal("expected missing #2")
	}
	// Relabel via add conflict
	if err := s.AddFingerprint(ctx, fp, "desk"); err != nil {
		t.Fatal(err)
	}
	list, err = s.ListFingerprints(ctx)
	if err != nil || len(list) != 1 || list[0].Label != "desk" {
		t.Fatalf("relabel: %+v %v", list, err)
	}
}

func TestMessagesQueryRetention(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6667, Nick: "x", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		m := Message{
			NetworkID: id, Target: "#c", Time: t0.Add(time.Duration(i) * time.Minute),
			MsgID: "m" + string(rune('a'+i)), Command: "PRIVMSG", Source: "a!b@c",
			Raw: "x", Text: "msg",
		}
		if _, err := s.InsertMessage(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	before := t0.Add(3 * time.Minute)
	msgs, err := s.QueryMessages(ctx, HistoryQuery{NetworkID: id, Target: "#c", Before: &before, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 3 {
		t.Fatalf("got %d", len(msgs))
	}
	latest, err := s.QueryMessages(ctx, HistoryQuery{NetworkID: id, Target: "#c", Latest: true, Limit: 2})
	if err != nil || len(latest) != 2 {
		t.Fatalf("%v %v", latest, err)
	}
	if !latest[0].Time.Before(latest[1].Time) && !latest[0].Time.Equal(latest[1].Time) {
		t.Fatal("not ascending")
	}

	anchor, err := s.MessageByMsgID(ctx, id, "#c", "mc")
	if err != nil || anchor == nil || anchor.MsgID != "mc" {
		t.Fatalf("MessageByMsgID: %+v err=%v", anchor, err)
	}
	beforeBound, err := s.QueryMessages(ctx, HistoryQuery{
		NetworkID:  id,
		Target:     "#c",
		BeforeBound: &HistoryBound{Time: anchor.Time, ID: anchor.ID},
		Limit:      10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeBound) != 2 {
		t.Fatalf("BeforeBound want 2 got %d", len(beforeBound))
	}
	for _, m := range beforeBound {
		if m.MsgID == "mc" {
			t.Fatal("BeforeBound must exclude anchor")
		}
	}
	missing, err := s.MessageByMsgID(ctx, id, "#c", "nope")
	if err != nil || missing != nil {
		t.Fatalf("missing msgid: %+v %v", missing, err)
	}

	n, err := s.DeleteOlderThan(ctx, id, t0.Add(2*time.Minute))
	if err != nil || n != 2 {
		t.Fatalf("deleted=%d err=%v", n, err)
	}
}

func TestReadMarkerMonotonic(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6667, Nick: "x", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := s.GetReadMarker(ctx, id, "#c")
	if err != nil || ok {
		t.Fatalf("empty: ok=%v err=%v", ok, err)
	}
	t1 := "2019-01-04T14:33:26.123Z"
	t2 := "2019-01-04T14:34:00.000Z"
	stored, updated, err := s.SetReadMarkerIfNewer(ctx, id, "#c", t1)
	if err != nil || !updated || stored != t1 {
		t.Fatalf("first set: %q updated=%v err=%v", stored, updated, err)
	}
	stored, updated, err = s.SetReadMarkerIfNewer(ctx, id, "#c", t1)
	if err != nil || updated || stored != t1 {
		t.Fatalf("equal: %q updated=%v err=%v", stored, updated, err)
	}
	stored, updated, err = s.SetReadMarkerIfNewer(ctx, id, "#c", "2019-01-04T14:33:00.000Z")
	if err != nil || updated || stored != t1 {
		t.Fatalf("older: %q updated=%v err=%v", stored, updated, err)
	}
	stored, updated, err = s.SetReadMarkerIfNewer(ctx, id, "#c", t2)
	if err != nil || !updated || stored != t2 {
		t.Fatalf("newer: %q updated=%v err=%v", stored, updated, err)
	}
	got, ok, err := s.GetReadMarker(ctx, id, "#c")
	if err != nil || !ok || got != t2 {
		t.Fatalf("get: %q ok=%v err=%v", got, ok, err)
	}
}

func openTemp(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestResolveFingerprintColons: delete-fingerprint resolves exact values and
// unique prefixes against the stored bare hex, so the "F1:F2:E3" form (the
// one add-fingerprint now accepts) has to resolve too, as a full value and as
// a prefix.
func TestResolveFingerprintColons(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	fp := "aabbccdd00112233445566778899aabbccddeeff00112233445566778899aaaa"
	if err := s.AddFingerprint(ctx, fp, ""); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{
		"AA:BB:CC:DD:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:AA",
		"AA:BB:CC:DD",
		"aa:bb:cc",
	} {
		got, err := s.ResolveFingerprint(ctx, ref)
		if err != nil || got != fp {
			t.Errorf("ResolveFingerprint(%q) = %q, %v; want %q", ref, got, err, fp)
		}
	}
}

// TestOpenWaitsOutAnotherWriter: a second Open of the same database file —
// the gobnc CLI (status, network, auth) against a running daemon, or a
// resumed brain's Server while the previous one is still storing lines —
// runs migrate, which reads the schema even when it has nothing to change.
// While another connection is committing (holding the EXCLUSIVE lock, which
// in rollback-journal mode blocks readers too; BEGIN EXCLUSIVE holds it here
// for long enough to be sure of the overlap), that must wait rather than
// fail outright with SQLITE_BUSY — every history insert is a commit, so a
// daemon storing a busy channel's lines makes that overlap routine. The same
// busy timeout keeps the daemon's own inserts from failing while the CLI
// briefly holds the lock.
func TestOpenWaitsOutAnotherWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gobnc.db")
	st1, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Close()

	ctx := context.Background()
	conn, err := st1.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	released := make(chan error, 1)
	go func() {
		time.Sleep(300 * time.Millisecond)
		_, err := conn.ExecContext(ctx, "COMMIT")
		released <- err
	}()

	st2, err := Open(path)
	if err != nil {
		t.Fatalf("second Open while another connection held the write lock: %v", err)
	}
	defer st2.Close()
	if err := <-released; err != nil {
		t.Fatalf("COMMIT: %v", err)
	}
}

func TestNetworkHydraStandbys(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	if _, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6697, Nick: "me", HydraStandbys: 2, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	if err != nil || n.HydraStandbys != 2 {
		t.Fatalf("NetworkByName: standbys=%d err=%v", n.HydraStandbys, err)
	}
	nets, err := s.ListNetworks(ctx)
	if err != nil || len(nets) != 1 || nets[0].HydraStandbys != 2 {
		t.Fatalf("ListNetworks: %+v err=%v", nets, err)
	}
}

func TestNetworkHydraServers(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	if _, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6697, Nick: "me", HydraServers: "a:1,b:2", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "n")
	nets, err2 := s.ListNetworks(ctx)
	if err != nil || err2 != nil || n.HydraServers != "a:1,b:2" || nets[0].HydraServers != "a:1,b:2" {
		t.Fatalf("got %q / %+v (%v %v)", n.HydraServers, nets, err, err2)
	}
}

func TestRecentMsgIDs(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6697, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range []string{"m1", "", "m2", "m3", "m4"} {
		if _, err := s.InsertMessage(ctx, Message{NetworkID: id, Target: "#c", Time: time.Unix(int64(i), 0), MsgID: m, Command: "PRIVMSG", Raw: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.RecentMsgIDs(ctx, id, 3)
	if err != nil || len(got) != 3 || got[0] != "m2" || got[1] != "m3" || got[2] != "m4" {
		t.Fatalf("RecentMsgIDs = %v, %v; want the 3 newest, oldest first", got, err)
	}
}

func TestNetworkWebSocketFields(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	if _, err := s.UpsertNetwork(ctx, Network{
		Name: "ws", Host: "irc.example", Port: 443, TLS: true, Nick: "me", Enabled: true,
		WebSocket: true, WSPath: "/webirc",
	}); err != nil {
		t.Fatal(err)
	}
	n, err := s.NetworkByName(ctx, "ws")
	if err != nil {
		t.Fatal(err)
	}
	if !n.WebSocket || n.WSPath != "/webirc" {
		t.Fatalf("NetworkByName: websocket=%v ws_path=%q, want true/\"/webirc\"", n.WebSocket, n.WSPath)
	}
	nets, err := s.ListNetworks(ctx)
	if err != nil || len(nets) != 1 {
		t.Fatalf("ListNetworks: %v %d", err, len(nets))
	}
	if !nets[0].WebSocket || nets[0].WSPath != "/webirc" {
		t.Fatalf("ListNetworks: websocket=%v ws_path=%q", nets[0].WebSocket, nets[0].WSPath)
	}
	// A default (non-WS) network reads back false/empty.
	if _, err := s.UpsertNetwork(ctx, Network{Name: "plain", Host: "h", Port: 6697, TLS: true, Nick: "me", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	p, _ := s.NetworkByName(ctx, "plain")
	if p.WebSocket || p.WSPath != "" {
		t.Fatalf("plain network: websocket=%v ws_path=%q, want false/empty", p.WebSocket, p.WSPath)
	}
}

func TestApplyHostScheme(t *testing.T) {
	cases := []struct {
		in       string
		wantHost string
		wantWS   bool
		wantTLS  bool
		wantPath string
		wantPort int // 0 = unchanged from the 6667 seed
		wantRet  bool
	}{
		{"irc.example", "irc.example", false, true, "", 0, false},          // bare host: WS/TLS untouched (seed TLS=true)
		{"wss://irc.example", "irc.example", true, true, "", 0, true},      // wss ⇒ WebSocket + TLS
		{"ws://irc.example", "irc.example", true, false, "", 0, true},      // ws ⇒ WebSocket, no TLS
		{"wss://irc.example:443/webirc", "irc.example", true, true, "/webirc", 443, true},
		{"WSS://IRC.example/", "IRC.example", true, true, "", 0, true},     // scheme case-insensitive, "/" path ignored
		{"irc://irc.example", "irc://irc.example", false, true, "", 0, false}, // non-ws scheme: not a transport claim
	}
	for _, c := range cases {
		n := Network{TLS: true, Port: 6667} // seed like a fresh add
		ret := ApplyHost(&n, c.in)
		if ret != c.wantRet {
			t.Errorf("ApplyHost(%q) returned %v, want %v", c.in, ret, c.wantRet)
		}
		if n.Host != c.wantHost {
			t.Errorf("ApplyHost(%q): Host=%q want %q", c.in, n.Host, c.wantHost)
		}
		if n.WebSocket != c.wantWS {
			t.Errorf("ApplyHost(%q): WebSocket=%v want %v", c.in, n.WebSocket, c.wantWS)
		}
		if n.TLS != c.wantTLS {
			t.Errorf("ApplyHost(%q): TLS=%v want %v", c.in, n.TLS, c.wantTLS)
		}
		if n.WSPath != c.wantPath {
			t.Errorf("ApplyHost(%q): WSPath=%q want %q", c.in, n.WSPath, c.wantPath)
		}
		wantPort := c.wantPort
		if wantPort == 0 {
			wantPort = 6667
		}
		if n.Port != wantPort {
			t.Errorf("ApplyHost(%q): Port=%d want %d", c.in, n.Port, wantPort)
		}
	}
}

// A bare host must not clear an existing WebSocket flag — turning it off is
// an explicit choice (--websocket=false), because a scheme-less host says
// nothing about the transport.
func TestApplyHostBareLeavesWebSocketAlone(t *testing.T) {
	n := Network{WebSocket: true, TLS: true, WSPath: "/x", Port: 443}
	ApplyHost(&n, "other.example")
	if !n.WebSocket || n.WSPath != "/x" {
		t.Fatalf("bare host changed WS state: websocket=%v ws_path=%q", n.WebSocket, n.WSPath)
	}
	if n.Host != "other.example" {
		t.Fatalf("Host=%q, want other.example", n.Host)
	}
}

// The uplink resume token round-trips, survives UpsertNetwork (a
// `network mod` must not clobber it), and clears.
func TestResumeTokenRoundTrip(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6697, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if tok, err := s.ResumeToken(ctx, id); err != nil || tok != "" {
		t.Fatalf("fresh network: %q %v", tok, err)
	}
	if err := s.SetResumeToken(ctx, id, "tok1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h2", Port: 6697, Nick: "me", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if tok, _ := s.ResumeToken(ctx, id); tok != "tok1" {
		t.Fatalf("after upsert: %q", tok)
	}
	if err := s.SetResumeToken(ctx, id, ""); err != nil {
		t.Fatal(err)
	}
	if tok, _ := s.ResumeToken(ctx, id); tok != "" {
		t.Fatalf("after clear: %q", tok)
	}
}

// TestMigrateDropsHydraSession: a database from a build that stored the
// hydra session id (networks.hydra_session) loses the column on open, and
// keeps its resume token.
func TestMigrateDropsHydraSession(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	id, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6697, Nick: "me", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`ALTER TABLE networks ADD COLUMN hydra_session TEXT NOT NULL DEFAULT ''`); err != nil {
		t.Fatal(err)
	}
	if err := s.SetResumeToken(ctx, id, "tok"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM pragma_table_info('networks') WHERE name='hydra_session'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatal("networks.hydra_session still present after migrate")
	}
	if tok, _ := s.ResumeToken(ctx, id); tok != "tok" {
		t.Fatalf("resume token %q after migrate, want tok", tok)
	}
}

func TestInsertMessageReturnsIDs(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	nid, err := s.UpsertNetwork(ctx, Network{Name: "n", Host: "h", Port: 6667, Nick: "x", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	m := Message{NetworkID: nid, Target: "#c", Time: time.Now(), Command: "PRIVMSG", Source: "a!b@c", Raw: "x", Text: "hi", KeeperSeq: 7}
	id1, err := s.InsertMessage(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	other := m
	other.Target, other.KeeperSeq = "#other", 8
	if _, err := s.InsertMessage(ctx, other); err != nil { // moves SQLite's last_insert_rowid on
		t.Fatal(err)
	}
	id2, err := s.InsertMessage(ctx, m) // keeper replay of the same line
	if err != nil {
		t.Fatal(err)
	}
	if id1 == 0 || id1 != id2 {
		t.Fatalf("duplicate keeper_seq: ids %d, %d; want the same non-zero id", id1, id2)
	}
	var rows int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE network_id=? AND target='#c'`, nid).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("%d rows, want 1", rows)
	}

	m.KeeperSeq = 0 // no keeper line behind it: never deduplicated
	a, err := s.InsertMessage(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.InsertMessage(ctx, m)
	if err != nil {
		t.Fatal(err)
	}
	if a == 0 || b == 0 || a == b || a == id1 {
		t.Fatalf("keeper_seq 0 inserts: ids %d, %d (first %d); want two new ids", a, b, id1)
	}
}
