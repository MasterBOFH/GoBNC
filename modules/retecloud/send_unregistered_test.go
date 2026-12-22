package retecloud

import (
	"strings"
	"testing"
	"time"
)

// A session that runs but is not registered with the ircd (just added, or reconnecting): a /bnc
// command is answered by the bouncer, and a line for the ircd is refused as not connected, not
// as the bouncer reloading.
func TestSendOnUnregisteredSession(t *testing.T) {
	e := newTestEnv(t, "undernet")
	e.session("undernet").SetAdmin(func(args []string) ([]string, error) {
		return []string{"bnc answered " + strings.Join(args, " ")}, nil
	})
	c := e.syncedClient("ios-1", "undernet")
	e.session("undernet").SetRegisteredForTest(false)

	mark := c.count()
	rid := c.request("send", map[string]any{"command": "BNC status"}, e.sid("undernet"))
	if f := c.waitFor(mark, 5*time.Second, reply(rid, "send_success", "send_error")); f["type"] != "send_success" {
		t.Fatalf("BNC on an unregistered session: %v", f)
	}
	c.waitFor(mark, 5*time.Second, func(f map[string]any) bool {
		return f["type"] == frameIRCLine && strings.Contains(f["data"].(map[string]any)["raw"].(string), "bnc answered status")
	})

	rid = c.request("send", map[string]any{"command": "PRIVMSG #c :x"}, e.sid("undernet"))
	if f := c.waitFor(mark, 5*time.Second, reply(rid, "send_success", "send_error")); f["error"] != "Not connected to the IRC server" {
		t.Fatalf("PRIVMSG on an unregistered session: %v", f)
	}
}
