package session

import (
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/store"
)

// TestResumeLinesNotRelayed: RESUME TOKEN carries the credential that
// takes over the whole uplink session; it and the rest of the uplink's
// resume protocol (RESUME SUCCESS, FAIL RESUME, BRB) never reach a client.
func TestResumeLinesNotRelayed(t *testing.T) {
	s := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	s.HandleLine([]byte(":srv 001 me :Welcome"), 0)
	s.HandleLine([]byte(":srv 376 me :End of MOTD"), 0)
	d := &fakeDL{id: "c1", caps: map[string]bool{}}
	if err := s.Attach(d); err != nil {
		t.Fatal(err)
	}
	d.clearSent()
	for _, l := range []string{
		":srv RESUME TOKEN secrettoken",
		":srv RESUME SUCCESS me",
		":srv FAIL RESUME INVALID_TOKEN :Cannot resume connection, token is not valid",
		":srv FAIL BRB CANNOT_BRB :BRB is not supported",
		":srv BRB 60",
	} {
		s.HandleLine([]byte(l), 0)
	}
	if got := d.snapshot(); len(got) != 0 {
		t.Fatalf("resume protocol relayed to a client: %+v", got)
	}
	// Other FAILs still are.
	s.HandleLine([]byte(":srv FAIL CHATHISTORY INVALID_TARGET #x :no"), 0)
	if got := d.snapshot(); len(got) != 1 {
		t.Fatalf("FAIL CHATHISTORY not relayed: %+v", got)
	}
}
