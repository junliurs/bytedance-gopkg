package metainfo

import (
	"context"
	"fmt"
	"testing"
)

func TestBackwardInlineSlotsAndSnapshot(t *testing.T) {
	old := backwardInlineEnabled
	backwardInlineEnabled = true
	defer func() { backwardInlineEnabled = old }()

	p := newBackwardCtxValues()
	ctx := context.WithValue(context.Background(), bwCtxKeySend, p)

	if !SendBackwardValue(ctx, "K_ProcessAtTime", "1") {
		t.Fatal("send failed")
	}
	if !SendBackwardValue(ctx, "uber-trace-id", "abc") {
		t.Fatal("send failed")
	}
	if !SendBackwardValue(ctx, "K_ProcessAtTime", "2") {
		t.Fatal("send failed")
	}
	if v, ok := GetBackwardValueToSend(ctx, "K_ProcessAtTime"); !ok || v != "2" {
		t.Fatalf("overwrite failed: %q %v", v, ok)
	}

	// Overflow the inline slots; the rest must land in the map.
	for i := 0; i < backwardInlineSlots+2; i++ {
		SendBackwardValue(ctx, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	if p.n != backwardInlineSlots {
		t.Fatalf("inline slots = %d, want %d", p.n, backwardInlineSlots)
	}
	if len(p.kvs) != 4 {
		t.Fatalf("overflow map = %d, want 4", len(p.kvs))
	}

	snap := SnapshotBackwardValuesToSend(ctx)
	if snap == nil {
		t.Fatal("snapshot is nil")
	}
	got := make(map[string]string, snap.Len())
	snap.Range(func(k, v string) bool {
		got[k] = v
		return true
	})
	all := AllBackwardValuesToSend(ctx)
	if len(got) != len(all) {
		t.Fatalf("snapshot len = %d, all len = %d", len(got), len(all))
	}
	for k, v := range all {
		if got[k] != v {
			t.Fatalf("snapshot[%s] = %q, want %q", k, got[k], v)
		}
	}
	if v := got["K_ProcessAtTime"]; v != "2" {
		t.Fatalf("last value = %q, want 2", v)
	}
}

func TestBackwardSnapshotNilContext(t *testing.T) {
	if snap := SnapshotBackwardValuesToSend(context.Background()); snap != nil {
		t.Fatal("snapshot should be nil without WithBackwardValuesToSend")
	}
}
