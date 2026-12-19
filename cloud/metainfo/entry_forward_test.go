package metainfo

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"testing"
)

func testEntries(count int, mixed bool) []Entry {
	entries := make([]Entry, count)
	for i := range entries {
		entries[i] = Entry{Key: strconv.Itoa(i), Value: "value"}
		if mixed {
			entries[i].Category = uint8(i % 4)
			if i%7 == 0 {
				entries[i].Value = ""
			}
			if i%13 == 0 {
				entries[i].Key = ""
			}
		}
	}
	return entries
}

func TestEntryPartitionAndForward(t *testing.T) {
	original := metaSinglePass
	defer func() { metaSinglePass = original }()
	parent, cancel := context.WithCancelCause(context.WithValue(context.Background(), "method", "older"))
	defer cancel(nil)
	for _, count := range []int{0, 1, 35, 64, 65, 128, 129} {
		for _, mixed := range []bool{false, true} {
			entries := testEntries(count, mixed)
			metaSinglePass = false
			before := SetServerMetaInfoFromEntries(parent, entries)
			metaSinglePass = true
			after := SetServerMetaInfoFromEntries(parent, entries)
			if !reflect.DeepEqual(getNode(before), getNode(after)) {
				t.Fatalf("partition count=%d mixed=%t", count, mixed)
			}
			want := TransferForward(context.WithValue(before, "method", "Get"))
			got := TransferForwardWithString(after, "method", "Get")
			if !reflect.DeepEqual(GetAllValues(want), GetAllValues(got)) ||
				!reflect.DeepEqual(GetAllPersistentValues(want), GetAllPersistentValues(got)) ||
				!reflect.DeepEqual(GetAllValues(TransferForward(want)), GetAllValues(TransferForward(got))) ||
				got.Value("method") != "Get" || after.Value("method") != "older" || got.Value(bwCtxKeySend) != after.Value(bwCtxKeySend) {
				t.Fatalf("forward count=%d mixed=%t", count, mixed)
			}
			later := WithValue(got, "modified", "value")
			if v, _ := GetValue(later, "modified"); v != "value" {
				t.Fatal(v)
			}
			if _, ok := GetValue(after, "modified"); ok {
				t.Fatal("parent changed")
			}
		}
	}
	out := TransferForwardWithString(SetServerMetaInfoFromEntries(parent, []Entry{{"key", "value", CategoryTransient}}), "method", "Get")
	cause := errors.New("stop")
	cancel(cause)
	if out.Done() != parent.Done() || context.Cause(out) != cause {
		t.Fatal("lost cancellation")
	}
}

func BenchmarkEntryPartition(b *testing.B) {
	before := metaSinglePass
	defer func() { metaSinglePass = before }()
	for _, mixed := range []bool{false, true} {
		entries := testEntries(35, mixed)
		for _, single := range []bool{false, true} {
			metaSinglePass = single
			b.Run("mixed="+strconv.FormatBool(mixed)+"/single="+strconv.FormatBool(single), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					var out node
					fillEntryNode(&out, entries)
				}
			})
		}
	}
}
