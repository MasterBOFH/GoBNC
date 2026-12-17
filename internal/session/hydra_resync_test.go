package session

import (
	"testing"

	"github.com/MasterBOFH/GoBNC/internal/store"
)

// TestResyncChannelsAfterTakeover: seen against ircu3, a primary cut off
// from the mesh reported the far side's users as split away just before
// a standby elsewhere took over, and clients were never told they were
// back. ResyncChannels re-reads the roster after a takeover and reports
// the difference: a split-away user reappears (JOIN), a join only the
// standby saw is learned (JOIN), a departure only the standby saw is
// applied (PART); the NAMES reply itself is not relayed.
func TestResyncChannelsAfterTakeover(t *testing.T) {
	s := New(store.Network{Name: "n", Nick: "me"}, nil, nil, nil, nil)
	for _, l := range []string{
		":srv 001 me :Welcome",
		":srv 376 me :End of MOTD",
		":me!u@h JOIN #c",
		":srv 353 me = #c :me bob carol",
		":srv 366 me #c :End of /NAMES list.",
		":carol!c@far QUIT :*.net *.split", // the cut-off primary's view
	} {
		s.HandleLine([]byte(l), 0)
	}
	d := &fakeDL{id: "c1", caps: map[string]bool{}}
	if err := s.Attach(d); err != nil {
		t.Fatal(err)
	}
	d.clearSent()

	s.ResyncChannels()
	// The new primary's view: carol never left, dave joined during the
	// takeover window, bob left during it.
	s.HandleLine([]byte(":srv 353 me = #c :@me carol dave"), 0)
	s.HandleLine([]byte(":srv 366 me #c :End of /NAMES list."), 0)

	joins, parts := map[string]bool{}, map[string]bool{}
	for _, m := range d.snapshot() {
		switch m.Command {
		case "353", "366":
			t.Fatalf("resync NAMES reply relayed to the client: %+v", m)
		case "JOIN":
			joins[nickOf(m.Source)] = m.Param(0) == "#c"
		case "PART":
			parts[nickOf(m.Source)] = m.Param(0) == "#c"
		}
	}
	if !joins["carol"] || !joins["dave"] || len(joins) != 2 {
		t.Fatalf("JOINs %v, want carol and dave", joins)
	}
	if !parts["bob"] || len(parts) != 1 {
		t.Fatalf("PARTs %v, want bob", parts)
	}
	ch := s.channels[s.isupport.CaseMapping.Canonical("#c")]
	for _, nick := range []string{"me", "carol", "dave"} {
		if _, ok := ch.Members[nick]; !ok {
			t.Errorf("%s missing from roster after resync", nick)
		}
	}
	if _, ok := ch.Members["bob"]; ok {
		t.Error("bob still in roster after resync")
	}

	// Once answered, NAMES replies are relayed as usual again.
	d.clearSent()
	s.HandleLine([]byte(":srv 353 me = #c :@me carol dave"), 0)
	relayed := false
	for _, m := range d.snapshot() {
		relayed = relayed || m.Command == "353"
	}
	if !relayed {
		t.Fatal("NAMES reply after the resync was swallowed")
	}
}

func nickOf(source string) string {
	for i := 0; i < len(source); i++ {
		if source[i] == '!' || source[i] == '@' {
			return source[:i]
		}
	}
	return source
}
