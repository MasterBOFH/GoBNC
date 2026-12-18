package session

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/MasterBOFH/GoBNC/internal/store"
	"github.com/MasterBOFH/GoBNC/internal/testutil"
)

// TestResumableKeyFollowsCapACKAndDEL: the keeper's BlobKeyResumable (what
// turns its shutdown QUIT into BRB) is set once the uplink ACKs the resume
// cap and removed again if the server DELs it.
func TestResumableKeyFollowsCapACKAndDEL(t *testing.T) {
	db := testutil.TempStore(t)
	ctx := context.Background()
	if _, err := db.UpsertNetwork(ctx, store.Network{Name: "n", Host: "irc.example", Port: 1, Nick: "me", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	netCfg, err := db.NetworkByName(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	s := New(netCfg, db, nil, nil, nil)
	ln, host, port := newFakeIRCListener(t)
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		t.Cleanup(func() { _ = conn.Close() })
		br := newLineBuf(conn)
		_ = conn.SetReadDeadline(time.Now().Add(8 * time.Second))
		write := func(l string) { _, _ = io.WriteString(conn, l+"\r\n") }
		for _, want := range []string{"CAP LS", "NICK", "USER"} {
			if l, err := br.readLine(); err != nil || !strings.Contains(l, want) {
				done <- fmt.Errorf("%s: %q %v", want, l, err)
				return
			}
		}
		write(":srv CAP * LS :undernet.org/resume")
		if l, err := br.readLine(); err != nil || l != "CAP REQ :undernet.org/resume" {
			done <- fmt.Errorf("CAP REQ: %q %v", l, err)
			return
		}
		write(":srv CAP * ACK :undernet.org/resume")
		write(":srv RESUME TOKEN tok")
		if l, err := br.readLine(); err != nil || l != "CAP END" {
			done <- fmt.Errorf("CAP END: %q %v", l, err)
			return
		}
		write(":srv 001 me :Welcome")
		write(":srv 376 me :End of MOTD")
		done <- nil
	}()
	// newTestUplink's pump starts registration once the dial succeeds;
	// starting it here as well sent a second CAP LS/NICK/USER when the
	// dial won the race.
	tu := newTestUplink(t, s, netCfg, host, port)
	if err := <-done; err != nil {
		t.Fatal("script:", err)
	}
	waitUntil(t, 5*time.Second, func() bool { return s.Registered() })
	var k interface{ Resumable() bool }
	waitUntil(t, 3*time.Second, func() bool {
		if kk := tu.mgr.All()[tu.netID]; kk != nil {
			k = kk
			return kk.Resumable()
		}
		return false
	})
	s.HandleLine([]byte(":srv CAP me DEL :undernet.org/resume"), 1<<20)
	waitUntil(t, 3*time.Second, func() bool { return !k.Resumable() })
}
