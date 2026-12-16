// Copyright 2026 ByteDance Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metainfo

import "context"

// backwardAttempt owns a private receiver. bwCtxValue.setLocked only appends
// keys, so the inline entries keep their indices throughout the attempt.
type backwardAttempt struct {
	context.Context
	parent   *bwCtxValue
	recv     bwCtxValue
	initialN int
	initial  [backwardInlineSlots]string
	overflow map[string]string
}

// ForkBackwardValues snapshots the receiver for a single RPC attempt. It
// returns ctx unchanged if backward values have not been enabled. Only the
// receive key is shadowed, so send-side metadata and cancellation are shared.
func ForkBackwardValues(ctx context.Context) context.Context {
	parent, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue)
	if !ok {
		return ctx
	}
	a := &backwardAttempt{Context: ctx, parent: parent}
	parent.RLock()
	if parent.n != 0 {
		a.initialN, a.initial = parent.n, parent.vs
		a.recv.n, a.recv.ks, a.recv.vs = parent.n, parent.ks, parent.vs
	}
	if n := len(parent.kvs); n != 0 {
		a.overflow = make(map[string]string, n)
		a.recv.kvs = make(map[string]string, n)
		for k, v := range parent.kvs {
			a.overflow[k], a.recv.kvs[k] = v, v
		}
	}
	parent.RUnlock()
	return a
}

func (a *backwardAttempt) Value(key any) any {
	if key == bwCtxKeyRecv {
		return &a.recv
	}
	return a.Context.Value(key)
}

// PublishBackwardValues merges changes from the exact context returned by
// ForkBackwardValues. Call once for the winning attempt only. Late writes stay
// private and unchanged entries cannot overwrite concurrent parent updates.
func PublishBackwardValues(ctx context.Context) {
	a, ok := ctx.(*backwardAttempt)
	if !ok {
		return
	}
	child := &a.recv
	child.RLock()
	defer child.RUnlock()
	if child.n == 0 {
		return
	}
	// Nested attempts always acquire locks from child to parent. No
	// application code runs while either receiver is locked.
	parent := a.parent
	parent.Lock()
	defer parent.Unlock()
	for i := 0; i < child.n; i++ {
		if i >= a.initialN || a.initial[i] != child.vs[i] {
			parent.setLocked(child.ks[i], child.vs[i])
		}
	}
	for k, v := range child.kvs {
		if old, ok := a.overflow[k]; !ok || old != v {
			parent.setLocked(k, v)
		}
	}
}
