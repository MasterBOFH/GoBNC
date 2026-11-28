package store

import (
	"context"
	"reflect"
	"testing"
	"time"
)

// A query renamed by its peer's NICK keeps its earlier names (query_aliases), each up to the
// newest line stored under it at the change, so the query's unread count reaches the lines its
// peer sent before changing nick (Rete A3468).

func aliasStore(t *testing.T) (*Store, int64, func(target, text string) int64) {
	t.Helper()
	s, nid := deviceStore(t)
	t0 := time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)
	n := 0
	add := func(target, text string) int64 {
		n++
		id, err := s.InsertMessage(context.Background(), Message{NetworkID: nid, Target: target,
			Time: t0.Add(time.Duration(n) * time.Second), Command: "PRIVMSG", Source: "x!u@h", Raw: "x", Text: text})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	return s, nid, add
}

func aliases(t *testing.T, s *Store, nid int64, target string) []QueryAlias {
	t.Helper()
	got, err := s.QueryAliases(context.Background(), nid, target)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		got = []QueryAlias{}
	}
	return got
}

func TestRenameRecordsTheEarlierName(t *testing.T) {
	s, nid, add := aliasStore(t)
	ctx := context.Background()
	_ = s.SetBufferOpen(ctx, "phone", nid, "bob", "bob", true, 0)
	dm := add("bob", "are you there?")
	if _, _, err := s.RenameBuffer(ctx, nid, "bob", "robert", "Robert"); err != nil {
		t.Fatal(err)
	}
	if got, want := aliases(t, s, nid, "robert"), []QueryAlias{{Key: "bob", UpToID: dm}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("robert's aliases = %+v, want %+v", got, want)
	}
	// Someone else takes the nick bob and writes: past the change, not Robert's.
	later := add("bob", "a new bob")
	if later <= dm {
		t.Fatal("ids do not grow")
	}
	if got := aliases(t, s, nid, "robert"); got[0].UpToID != dm {
		t.Fatalf("the bound moved: %+v", got)
	}
	// The new bob's own lines start above Robert's.
	if floor, err := s.AliasFloor(ctx, nid, "bob"); err != nil || floor != dm {
		t.Fatalf("bob's alias floor = %d (err %v), want %d", floor, err, dm)
	}
	if floor, _ := s.AliasFloor(ctx, nid, "carol"); floor != 0 {
		t.Fatalf("carol's alias floor = %d, want 0", floor)
	}
}

func TestRenameChainCarriesEarlierNamesAndABackRenameDropsItsOwn(t *testing.T) {
	s, nid, add := aliasStore(t)
	ctx := context.Background()
	_ = s.SetBufferOpen(ctx, "phone", nid, "bob", "bob", true, 0)
	first := add("bob", "one")
	_, _, _ = s.RenameBuffer(ctx, nid, "bob", "robert", "Robert")
	second := add("robert", "two")
	_, _, _ = s.RenameBuffer(ctx, nid, "robert", "rob", "Rob")
	if got, want := aliases(t, s, nid, "rob"), []QueryAlias{{Key: "bob", UpToID: first}, {Key: "robert", UpToID: second}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("rob's aliases = %+v, want %+v", got, want)
	}
	if got := aliases(t, s, nid, "robert"); len(got) != 0 {
		t.Fatalf("robert keeps aliases after it was renamed: %+v", got)
	}
	_, _, _ = s.RenameBuffer(ctx, nid, "rob", "bob", "bob")
	if got, want := aliases(t, s, nid, "bob"), []QueryAlias{{Key: "robert", UpToID: second}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("bob's aliases after the rename back = %+v, want %+v (bob's own lines are bob's)", got, want)
	}
}

func TestRenameKeepingBothRecordsNoAlias(t *testing.T) {
	s, nid, add := aliasStore(t)
	ctx := context.Background()
	_ = s.SetBufferOpen(ctx, "phone", nid, "bob", "bob", true, 0)
	_ = s.SetBufferOpen(ctx, "desktop", nid, "bob", "bob", true, 0)
	_ = s.SetBufferOpen(ctx, "desktop", nid, "robert", "Robert", true, 0)
	add("bob", "hi")
	if _, kept, err := s.RenameBuffer(ctx, nid, "bob", "robert", "Robert"); err != nil || !kept {
		t.Fatalf("kept = %v err = %v", kept, err)
	}
	if got := aliases(t, s, nid, "robert"); len(got) != 0 {
		t.Fatalf("a device kept both, so bob's lines stay bob's: %+v", got)
	}
}
