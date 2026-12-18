// Copyright 2021 ByteDance Inc.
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

import (
	"context"
	"sync"
)

const backwardInlineSlots = 4

type bwCtxKeyType int

const (
	bwCtxKeySend bwCtxKeyType = iota
	bwCtxKeyRecv
)

type bwCtxValue struct {
	sync.RWMutex
	kvs map[string]string
	n   int
	ks  [backwardInlineSlots]string
	vs  [backwardInlineSlots]string
}

func newBackwardCtxValues() *bwCtxValue {
	return &bwCtxValue{}
}

func (p *bwCtxValue) get(k string) (v string, ok bool) {
	p.RLock()
	for i := 0; i < p.n; i++ {
		if p.ks[i] == k {
			v, ok = p.vs[i], true
			p.RUnlock()
			return
		}
	}
	v, ok = p.kvs[k]
	p.RUnlock()
	return
}

func (p *bwCtxValue) getAll() (m map[string]string) {
	p.RLock()
	if cnt := p.n + len(p.kvs); cnt > 0 {
		m = make(map[string]string, cnt)
		for i := 0; i < p.n; i++ {
			m[p.ks[i]] = p.vs[i]
		}
		for k, v := range p.kvs {
			m[k] = v
		}
	}
	p.RUnlock()
	return
}

func (p *bwCtxValue) set(k, v string) {
	p.Lock()
	p.setLocked(k, v)
	p.Unlock()
}

func (p *bwCtxValue) setLocked(k, v string) {
	for i := 0; i < p.n; i++ {
		if p.ks[i] == k {
			p.vs[i] = v
			return
		}
	}
	if p.n < backwardInlineSlots {
		p.ks[p.n], p.vs[p.n] = k, v
		p.n++
		return
	}
	if p.kvs == nil {
		p.kvs = make(map[string]string, 8)
	}
	p.kvs[k] = v
}

func (p *bwCtxValue) setMany(kvs []string) {
	p.Lock()
	// A response with many backward pairs overflows the inline slots in one
	// batch. Reserve the spill map up front so it does not rehash through
	// 8/16/32/64 buckets while the pairs are inserted.
	if pairs := len(kvs) / 2; pairs > backwardInlineSlots {
		overflow := pairs - backwardInlineSlots
		if p.kvs == nil {
			p.kvs = make(map[string]string, overflow)
		} else if len(p.kvs) < overflow {
			grown := make(map[string]string, len(p.kvs)+overflow)
			for k, v := range p.kvs {
				grown[k] = v
			}
			p.kvs = grown
		}
	}
	for i := 0; i < len(kvs); i += 2 {
		p.setLocked(kvs[i], kvs[i+1])
	}
	p.Unlock()
}

func (p *bwCtxValue) setMap(kvs map[string]string) {
	p.Lock()
	for k, v := range kvs {
		p.setLocked(k, v)
	}
	p.Unlock()
}

func (p *bwCtxValue) lenValues() int {
	p.RLock()
	n := p.n + len(p.kvs)
	p.RUnlock()
	return n
}

func (p *bwCtxValue) rangeValues(fn func(k, v string) bool) {
	p.RLock()
	defer p.RUnlock()
	for i := 0; i < p.n; i++ {
		if !fn(p.ks[i], p.vs[i]) {
			return
		}
	}
	for k, v := range p.kvs {
		if !fn(k, v) {
			return
		}
	}
}

// WithBackwardValues returns a new context that allows passing key-value pairs
// backward with `SetBackwardValue` from any derived context.
func WithBackwardValues(ctx context.Context) context.Context {
	if _, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); ok {
		return ctx
	}
	ctx = context.WithValue(ctx, bwCtxKeyRecv, newBackwardCtxValues())
	return ctx
}

// HasBackwardValues reports whether the context has a backward-values
// receiver. It performs no allocation and is safe on a nil-free context.
func HasBackwardValues(ctx context.Context) bool {
	_, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue)
	return ok
}

// HasBackwardValuesToSend reports whether the context carries the send-side
// backward value store. Callers use it to skip formatting values that would be
// discarded by SendBackwardValue. It performs no allocation.
func HasBackwardValuesToSend(ctx context.Context) bool {
	_, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue)
	return ok
}

// RecvBackwardValue gets a value associated with the given key that is set by
// `SetBackwardValue` or `SetBackwardValues`.
func RecvBackwardValue(ctx context.Context, key string) (val string, ok bool) {
	if p, exist := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); exist {
		val, ok = p.get(key)
	}
	return
}

// RecvAllBackwardValues is the batched version of RecvBackwardValue.
func RecvAllBackwardValues(ctx context.Context) (m map[string]string) {
	if p, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); ok {
		return p.getAll()
	}
	return
}

// SetBackwardValue sets a key value pair into the context.
func SetBackwardValue(ctx context.Context, key, val string) (ok bool) {
	if p, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); ok {
		p.set(key, val)
		return true
	}
	return false
}

// SetBackwardValues is the batched version of `SetBackwardValue`.
func SetBackwardValues(ctx context.Context, kvs ...string) (ok bool) {
	if l := len(kvs); l > 0 && l%2 == 0 {
		if p, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); ok {
			p.setMany(kvs)
			return true
		}
	}
	return
}

// SetBackwardValuesFromMap is the batched version of `SetBackwardValue`.
func SetBackwardValuesFromMap(ctx context.Context, kvs map[string]string) (ok bool) {
	if l := len(kvs); l > 0 {
		if p, ok := ctx.Value(bwCtxKeyRecv).(*bwCtxValue); ok {
			p.setMap(kvs)
			return true
		}
	}
	return
}

// WithBackwardValuesToSend returns a new context that collects key-value
// pairs set with `SendBackwardValue` or `SendBackwardValues` into any
// derived context.
func WithBackwardValuesToSend(ctx context.Context) context.Context {
	if _, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
		return ctx
	}
	ctx = context.WithValue(ctx, bwCtxKeySend, newBackwardCtxValues())
	return ctx
}

// SendBackwardValue sets a key-value pair into the context for sending to
// a remote endpoint.
// Note that the values can not be retrieved with `RecvBackwardValue` from
// the same context.
func SendBackwardValue(ctx context.Context, key, val string) (ok bool) {
	if p, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
		p.set(key, val)
		return true
	}
	return
}

// SendBackwardValues is the batched version of `SendBackwardValue`.
func SendBackwardValues(ctx context.Context, kvs ...string) (ok bool) {
	if l := len(kvs); l > 0 && l%2 == 0 {
		if p, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
			p.setMany(kvs)
			return true
		}
	}
	return
}

// SendBackwardValuesFromMap is the batched version of `SendBackwardValue`.
func SendBackwardValuesFromMap(ctx context.Context, kvs map[string]string) (ok bool) {
	if l := len(kvs); l > 0 {
		if p, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
			p.setMap(kvs)
			return true
		}
	}
	return
}

// GetBackwardValueToSend gets a value associated with the given key that is set by
// `SendBackwardValue`, `SendBackwardValues` or `SendBackwardValuesFromMap`.
func GetBackwardValueToSend(ctx context.Context, key string) (val string, ok bool) {
	if p, exist := ctx.Value(bwCtxKeySend).(*bwCtxValue); exist {
		val, ok = p.get(key)
	}
	return
}

// AllBackwardValuesToSend retrieves all key-values pairs set by `SendBackwardValue`
// or `SendBackwardValues` from the given context.
// This function is designed for frameworks, common developers should not use it.
func AllBackwardValuesToSend(ctx context.Context) (m map[string]string) {
	if p, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
		return p.getAll()
	}
	return
}

// BackwardValuesToSendSnapshot exposes the send-side values for iteration
// without copying them into a map. Range holds the value lock for the duration
// of the callback; callbacks must not call back into this value.
type BackwardValuesToSendSnapshot struct {
	p *bwCtxValue
}

// SnapshotBackwardValuesToSend returns a snapshot handle, or nil when the
// context was not created with WithBackwardValuesToSend.
func SnapshotBackwardValuesToSend(ctx context.Context) *BackwardValuesToSendSnapshot {
	if p, ok := ctx.Value(bwCtxKeySend).(*bwCtxValue); ok {
		return &BackwardValuesToSendSnapshot{p: p}
	}
	return nil
}

// Len reports the number of values in the snapshot.
func (s *BackwardValuesToSendSnapshot) Len() int {
	if s == nil || s.p == nil {
		return 0
	}
	return s.p.lenValues()
}

// Range calls fn for each key-value pair until fn returns false.
func (s *BackwardValuesToSendSnapshot) Range(fn func(k, v string) bool) {
	if s == nil || s.p == nil {
		return
	}
	s.p.rangeValues(fn)
}

// GetBackwardValue is an alias to `RecvBackwardValue`.
// Deprecated: for clarity, please use `RecvBackwardValue` instead.
func GetBackwardValue(ctx context.Context, key string) (val string, ok bool) {
	return RecvBackwardValue(ctx, key)
}

// GetAllBackwardValues is an alias to RecvAllBackwardValues.
// Deprecated: for clarity, please use `RecvAllBackwardValues` instead.
func GetAllBackwardValues(ctx context.Context) map[string]string {
	return RecvAllBackwardValues(ctx)
}
