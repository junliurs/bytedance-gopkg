package metainfo

import (
	"context"
	"testing"
)

func TestSnapshotForwardRawTransientAndPersistent(t *testing.T) {
	ctx, sink, ok := PrepareServerMeta(context.Background(), 2, 0, 0)
	if !ok {
		t.Fatal("PrepareServerMeta failed")
	}
	sink.SetPersistent(0, "alpha", "1")
	sink.SetPersistent(1, "SERVICE_LEVEL", "2")
	sink.MarkPersistentDeduped()
	ctx = WithValues(ctx, "traceparent", "00-abc-def-01", "tracestate", "k=v")

	_, snap := SnapshotForward(ctx)
	if snap.RawPersistent() != nil {
		t.Fatalf("RawPersistent() must return nil when transient entries are present, got %v", snap.RawPersistent())
	}
	rawP, rawT := snap.RawForward()
	if len(rawP) != 2 || len(rawT) != 2 {
		t.Fatalf("expected rawP=2 rawT=2 from RawForward(), got rawP=%d rawT=%d", len(rawP), len(rawT))
	}
	if snap.Len() != 4 {
		t.Fatalf("Len() = %d, want 4", snap.Len())
	}
	entries := snap.Entries()
	if len(entries) != 4 {
		t.Fatalf("len(Entries()) = %d, want 4", len(entries))
	}
	if entries[0].Category != CategoryTransient || entries[0].Key != PrefixTransient+"traceparent" || entries[0].Value != "00-abc-def-01" {
		t.Fatalf("entries[0] = %+v", entries[0])
	}
	if entries[1].Category != CategoryTransient || entries[1].Key != PrefixTransient+"tracestate" || entries[1].Value != "k=v" {
		t.Fatalf("entries[1] = %+v", entries[1])
	}
	if entries[2].Category != CategoryPersistent || entries[2].Key != PrefixPersistent+"alpha" || entries[2].Value != "1" {
		t.Fatalf("entries[2] = %+v", entries[2])
	}
	if entries[3].Category != CategoryPersistent || entries[3].Key != PrefixPersistent+"SERVICE_LEVEL" || entries[3].Value != "2" {
		t.Fatalf("entries[3] = %+v", entries[3])
	}
	m := snap.Map()
	if len(m) != 4 || m[PrefixTransient+"traceparent"] != "00-abc-def-01" || m[PrefixPersistent+"alpha"] != "1" {
		t.Fatalf("Map() = %v", m)
	}

	// Duplicate transient keys must fall back cleanly to eager deduped entries.
	dupNode := &node{
		persistent: []kv{{key: "p", val: "1"}},
		transient:  []kv{{key: "t", val: "old"}, {key: "t", val: "new"}},
	}
	dupNode.markPersistentDeduped()
	dupCtx := withNode(context.Background(), dupNode)
	_, dupSnap := SnapshotForward(dupCtx)
	if len(dupSnap.RawPersistent()) != 0 || len(dupSnap.RawTransient()) != 0 {
		t.Fatalf("duplicate transient should fall back to eager entries")
	}
	if dm := dupSnap.Map(); dm[PrefixTransient+"t"] != "new" || dm[PrefixPersistent+"p"] != "1" {
		t.Fatalf("dup Map() = %v", dm)
	}

	// Transient-only (>8 unique keys) falls back cleanly.
	manyKVs := make([]kv, 9)
	for i := range manyKVs {
		manyKVs[i] = kv{key: string(rune('a' + i)), val: "v"}
	}
	manyCtx := withNode(context.Background(), &node{transient: manyKVs})
	_, manySnap := SnapshotForward(manyCtx)
	if len(manySnap.RawTransient()) != 0 || manySnap.Len() != 9 {
		t.Fatalf("9 transient keys: rawT=%d len=%d", len(manySnap.RawTransient()), manySnap.Len())
	}
}
