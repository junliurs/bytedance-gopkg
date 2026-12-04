package metainfo

import (
	"context"
	"errors"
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
