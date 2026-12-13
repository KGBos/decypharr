package storage

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"google.golang.org/protobuf/proto"
)

func TestUsenetFilesShareOnePlacement(t *testing.T) {
	entry := &Entry{Protocol: config.ProtocolNZB, ActiveProvider: "usenet", MountPath: "/library"}
	nzb := &NZB{ID: "job", Files: []NZBFile{{Name: "a.mkv"}, {Name: "b.srt"}}}
	entry.AddUsenetProvider(nzb)
	if len(entry.Providers) != 1 {
		t.Fatalf("got %d placements for one NZB", len(entry.Providers))
	}
	restored := roundTripEntry(t, EntryToProto(entry))
	placement := restored.GetActiveProvider()
	if placement == nil || placement.ID != "job" || len(placement.Files) != 2 {
		t.Fatalf("restored placement = %#v", placement)
	}
	for _, file := range nzb.Files {
		if f := placement.Files[file.Name]; f == nil || f.Id != file.Name || f.Link != "/library/"+file.Name {
			t.Fatalf("restored file %q = %#v", file.Name, f)
		}
	}
}

func TestLegacyUsenetPlacementAliases(t *testing.T) {
	entry := &Entry{Protocol: config.ProtocolNZB, ActiveProvider: "usenet"}
	entry.AddUsenetProvider(&NZB{ID: "job", Files: []NZBFile{{Name: "a"}, {Name: "b"}, {Name: "c"}}})
	pb := EntryToProto(entry)
	// Older versions encoded an extra copy of the entire placement for each
	// filename. Only discard exact aliases. Preserve unrelated or changed data.
	pb.Providers["a"] = pb.Providers["usenet"]
	pb.Providers["b"] = &ProviderEntryProto{Provider: "other", Id: "job"}
	pb.Providers["c"] = &ProviderEntryProto{Provider: "usenet", Id: "different"}
	restored := roundTripEntry(t, pb)
	if restored.Providers["a"] != nil || restored.Providers["b"] == nil || restored.Providers["c"] == nil {
		t.Fatalf("unexpected placement keys after loading old data: %v", restored.Providers)
	}
	if p := restored.GetActiveProvider(); p == nil || len(p.Files) != 3 {
		t.Fatalf("lost canonical placement: %#v", p)
	}
	if saved := EntryToProto(restored); len(saved.Providers) != 3 {
		t.Fatalf("wrote %d placements, want 3", len(saved.Providers))
	}
	delete(pb.Providers, "usenet")
	if restored := roundTripEntry(t, pb); restored.Providers["a"] == nil {
		t.Fatal("discarded data without a canonical placement")
	}
}

func roundTripEntry(t *testing.T, pb *EntryProto) *Entry {
	t.Helper()
	data, err := proto.Marshal(pb)
	if err != nil {
		t.Fatal(err)
	}
	var saved EntryProto
	if err := proto.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	return ProtoToEntry(&saved)
}
