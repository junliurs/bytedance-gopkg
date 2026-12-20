package metainfo

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
)

func TestServerEntryContext(t *testing.T) {
	parent, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	entries := []Entry{{"p", "v", CategoryPersistent}, {"t", "u", CategoryTransient}, {"s", "w", CategoryStale}}
	for _, base := range []context.Context{parent, WithPersistentValue(parent, "old", "kept"), WithBackwardValuesToSend(parent)} {
		got := SetServerMetaInfoFromEntries(base, entries)
		want := WithBackwardValuesToSend(SetMetaInfoFromEntries(base, entries))
		for _, k := range []string{"p", "old", "t", "s"} {
			gv, gok := GetValue(got, k)
			wv, wok := GetValue(want, k)
			if gv != wv || gok != wok {
				t.Fatal(k)
			}
			gv, gok = GetPersistentValue(got, k)
			wv, wok = GetPersistentValue(want, k)
			if gv != wv || gok != wok {
				t.Fatal(k)
			}
		}
		if old, ok := base.Value(bwCtxKeySend).(*bwCtxValue); ok && got.Value(bwCtxKeySend) != old {
			t.Fatal("existing collector replaced")
		}
		var wg sync.WaitGroup
		for _, k := range []string{"x", "y", "z"} {
			wg.Add(1)
			go func(k string) {
				defer wg.Done()
				if !SendBackwardValue(got, k, k) {
					t.Error(k)
				}
			}(k)
		}
		wg.Wait()
		bw := got.Value(bwCtxKeySend).(*bwCtxValue)
		if len(bw.getAll()) != 3 {
			t.Fatal("lost writes")
		}
		if _, ok := GetPersistentValue(base, "p"); ok {
			t.Fatal("mutated parent")
		}
	}
	empty := SetServerMetaInfoFromEntries(parent, []Entry{{Key: "", Value: "ignored"}})
	if getNode(empty) != nil || !SendBackwardValue(empty, "x", "y") {
		t.Fatal("empty entries")
	}
	got := SetServerMetaInfoFromEntries(parent, entries)
	cause := errors.New("end")
	cancel(cause)
	if got.Done() != parent.Done() || context.Cause(got) != cause {
		t.Fatal("lost cancellation")
	}
}

var serverCtxSink context.Context

func TestPrepareServerMetaSinkMatchesEntryPath(t *testing.T) {
	parent, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	outCtx, sink, ok := PrepareServerMeta(parent, 1, 2, 1)
	if !ok || outCtx == nil {
		t.Fatal("prepare failed")
	}
	sink.SetPersistent(0, "p", "pv")
	sink.SetTransient(0, "t0", "tv0")
	sink.SetTransient(1, "t1", "tv1")
	sink.SetStale(0, "s", "sv")
	want := SetServerMetaInfoFromEntries(parent, []Entry{
		{Key: "p", Value: "pv", Category: CategoryPersistent},
		{Key: "t0", Value: "tv0", Category: CategoryTransient},
		{Key: "t1", Value: "tv1", Category: CategoryTransient},
		{Key: "s", Value: "sv", Category: CategoryStale},
	})
	if !reflect.DeepEqual(GetAllValues(outCtx), GetAllValues(want)) {
		t.Fatalf("all values = %v, want %v", GetAllValues(outCtx), GetAllValues(want))
	}
	if !reflect.DeepEqual(GetAllPersistentValues(outCtx), GetAllPersistentValues(want)) {
		t.Fatalf("persistent values = %v, want %v", GetAllPersistentValues(outCtx), GetAllPersistentValues(want))
	}
	if NodeValue(outCtx) == nil {
		t.Fatal("sink context has no node")
	}
	if !SendBackwardValue(outCtx, "bk", "bv") {
		t.Fatal("backward store missing")
	}
	if v, ok := GetBackwardValueToSend(outCtx, "bk"); !ok || v != "bv" {
		t.Fatalf("backward value = %q, %v", v, ok)
	}
	cause := errors.New("done")
	cancel(cause)
	if outCtx.Done() != parent.Done() || context.Cause(outCtx) != cause {
		t.Fatal("lost cancellation")
	}
}

func TestPrepareServerMetaRejectsInvalidAndFallbackPaths(t *testing.T) {
	parent := context.Background()
	for _, tc := range []struct{ np, nt, ns int }{
		{0, 0, 0},
		{-1, 2, 0},
		{1, -1, 1},
		{0, 0, -1},
	} {
		if ctx, _, ok := PrepareServerMeta(parent, tc.np, tc.nt, tc.ns); ok || ctx != nil {
			t.Fatalf("PrepareServerMeta(%d,%d,%d) = %v, %v", tc.np, tc.nt, tc.ns, ctx, ok)
		}
	}
	if ctx, _, ok := PrepareServerMeta(nil, 1, 0, 0); ok || ctx != nil {
		t.Fatal("nil ctx accepted")
	}
	if _, _, ok := PrepareServerMeta(WithPersistentValue(parent, "old", "v"), 1, 0, 0); ok {
		t.Fatal("existing node accepted")
	}
	if _, _, ok := PrepareServerMeta(WithBackwardValuesToSend(parent), 1, 0, 0); ok {
		t.Fatal("existing backward store accepted")
	}
}

func TestSendBackwardValueIfEnabledSkipsFormatting(t *testing.T) {
	called := 0
	if ok := SendBackwardValueIfEnabled(context.Background(), "k", func() string {
		called++
		return "v"
	}); ok || called != 0 {
		t.Fatalf("disabled store: ok=%v called=%d", ok, called)
	}
	ctx := WithBackwardValuesToSend(context.Background())
	if ok := SendBackwardValueIfEnabled(ctx, "k", func() string {
		called++
		return "v"
	}); !ok || called != 1 {
		t.Fatalf("enabled store: ok=%v called=%d", ok, called)
	}
	if v, ok := GetBackwardValueToSend(ctx, "k"); !ok || v != "v" {
		t.Fatalf("backward value = %q, %v", v, ok)
	}
}

func BenchmarkServerEntryContext(b *testing.B) {
	entries := []Entry{{"p", "v", CategoryPersistent}, {"t", "u", CategoryTransient}, {"s", "w", CategoryStale}}
	for _, mode := range []string{"separate", "grouped"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			ctx := context.Background()
			for i := 0; i < b.N; i++ {
				if mode == "separate" {
					serverCtxSink = WithBackwardValuesToSend(SetMetaInfoFromEntries(ctx, entries))
				} else {
					serverCtxSink = SetServerMetaInfoFromEntries(ctx, entries)
				}
				if _, ok := GetValue(serverCtxSink, "t"); !ok {
					b.Fatal("missing value")
				}
			}
		})
	}
}
