// Copyright © 2026 Meroxa, Inc.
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

package bento

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/warpstreamlabs/bento/public/service"
)

// This file holds the Bento components the tests use. They are registered in
// the test binary only: the shipped connector cannot run them, because they
// have no entry in the production manifest.
//
// test_memory (input) is a broker with class A semantics: a message that is not
// acknowledged is redelivered, a message that is acknowledged is gone. When a
// new reader attaches to a queue, everything the previous reader held
// unacknowledged is redelivered and that reader's acks are ignored, which is
// what a real broker does when a consumer's connection dies. That is what lets
// the acceptance suite kill a source in-process.

// -- memory broker -----------------------------------------------------------

type memMsg struct {
	id   int64
	body []byte
	meta map[string]string
}

type memQueue struct {
	mu       sync.Mutex
	nextID   int64
	ready    []*memMsg // ascending id
	inflight map[int64]*memMsg
	gen      int64
	notify   chan struct{}
}

var memQueues sync.Map // name -> *memQueue

func getQueue(name string) *memQueue {
	q, _ := memQueues.LoadOrStore(name, &memQueue{inflight: map[int64]*memMsg{}, notify: make(chan struct{}, 1)})
	mq, _ := q.(*memQueue)
	return mq
}

func dropQueue(name string) { memQueues.Delete(name); memStores.Delete(name) }

func resetQueues() { memQueues = sync.Map{}; memStores = sync.Map{} }

func (q *memQueue) push(body []byte, meta map[string]string) {
	q.mu.Lock()
	q.nextID++
	q.ready = append(q.ready, &memMsg{id: q.nextID, body: bytes.Clone(body), meta: meta})
	q.mu.Unlock()
	q.wake()
}

func (q *memQueue) wake() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// requeueLocked puts messages back in id order.
func (q *memQueue) requeueLocked(ms ...*memMsg) {
	q.ready = append(q.ready, ms...)
	sort.Slice(q.ready, func(i, j int) bool { return q.ready[i].id < q.ready[j].id })
}

// attach starts a new consumer generation: unacked messages of the previous
// generation are redelivered and its acks no longer count.
func (q *memQueue) attach() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.gen++
	for id, m := range q.inflight {
		q.requeueLocked(m)
		delete(q.inflight, id)
	}
	q.wake()
	return q.gen
}

type memReader struct {
	q      *memQueue
	gen    int64
	closed chan struct{}
	once   sync.Once
}

func (r *memReader) Connect(context.Context) error { return nil }

func (r *memReader) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		r.q.mu.Lock()
		if r.q.gen == r.gen && len(r.q.ready) > 0 {
			m := r.q.ready[0]
			r.q.ready = r.q.ready[1:]
			r.q.inflight[m.id] = m
			r.q.mu.Unlock()
			msg := service.NewMessage(bytes.Clone(m.body))
			for k, v := range m.meta {
				msg.MetaSetMut(k, v)
			}
			return service.MessageBatch{msg}, r.ackFunc(m), nil
		}
		r.q.mu.Unlock()
		select {
		case <-r.q.notify:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-r.closed:
			return nil, nil, service.ErrEndOfInput
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (r *memReader) ackFunc(m *memMsg) service.AckFunc {
	return func(_ context.Context, err error) error {
		r.q.mu.Lock()
		defer r.q.mu.Unlock()
		if r.q.gen != r.gen {
			return nil // a dead consumer's ack: the broker ignores it
		}
		delete(r.q.inflight, m.id)
		if err != nil {
			r.q.requeueLocked(m) // nack: redeliver
			r.q.wake()
		}
		return nil
	}
}

func (r *memReader) Close(context.Context) error {
	r.once.Do(func() { close(r.closed) })
	r.q.mu.Lock()
	defer r.q.mu.Unlock()
	if r.q.gen == r.gen {
		// The connection closed: whatever it held is redelivered.
		for id, m := range r.q.inflight {
			r.q.requeueLocked(m)
			delete(r.q.inflight, id)
		}
		r.q.wake()
	}
	return nil
}

// -- memory store (output) ---------------------------------------------------

// poisonMetaKey marks a record the test_memory output refuses. The destination
// serializes records as OpenCDC JSON, where metadata appears as plain text.
const (
	poisonMetaKey = "test.poison"
	poisonMarker  = `"` + poisonMetaKey + `":"true"`
)

type memStore struct {
	mu   sync.Mutex
	msgs [][]byte
}

var memStores sync.Map // name -> *memStore

func getStore(name string) *memStore {
	s, _ := memStores.LoadOrStore(name, &memStore{})
	ms, _ := s.(*memStore)
	return ms
}

func (s *memStore) all() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.msgs))
	for i, m := range s.msgs {
		out[i] = bytes.Clone(m)
	}
	return out
}

type memWriter struct{ s *memStore }

func (w *memWriter) Connect(context.Context) error { return nil }

// WriteBatch stores every message that is not poison and reports the poison
// ones through a BatchError, like a broker that accepts part of a batch.
func (w *memWriter) WriteBatch(_ context.Context, b service.MessageBatch) error {
	var berr *service.BatchError
	for i, m := range b {
		body, err := m.AsBytes()
		if err != nil {
			return err
		}
		if bytes.Contains(body, []byte(poisonMarker)) {
			if berr == nil {
				berr = service.NewBatchError(b, errors.New("poison record"))
			}
			berr.Failed(i, errors.New("poison record"))
			continue
		}
		w.s.mu.Lock()
		w.s.msgs = append(w.s.msgs, bytes.Clone(body))
		w.s.mu.Unlock()
	}
	if berr != nil {
		return berr
	}
	return nil
}

func (w *memWriter) Close(context.Context) error { return nil }

// -- spool input -------------------------------------------------------------

// test_spool is a directory queue with class A semantics that survive a process
// kill: one file per message, removed when the message is acknowledged.
type spoolReader struct {
	dir      string
	mu       sync.Mutex
	inflight map[string]struct{}
	closed   chan struct{}
	once     sync.Once
}

func (r *spoolReader) Connect(context.Context) error { return nil }

func (r *spoolReader) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		names, err := filepath.Glob(filepath.Join(r.dir, "*.msg"))
		if err != nil {
			return nil, nil, err
		}
		sort.Strings(names)
		for _, name := range names {
			r.mu.Lock()
			_, busy := r.inflight[name]
			if !busy {
				r.inflight[name] = struct{}{}
			}
			r.mu.Unlock()
			if busy {
				continue
			}
			body, err := os.ReadFile(name)
			if err != nil {
				return nil, nil, err
			}
			return service.MessageBatch{service.NewMessage(body)}, func(_ context.Context, aerr error) error {
				var rerr error
				if aerr == nil {
					// Remove first: until the file is gone another read of the
					// directory would hand the message out a second time.
					rerr = os.Remove(name)
				}
				r.mu.Lock()
				delete(r.inflight, name)
				r.mu.Unlock()
				return rerr
			}, nil
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-r.closed:
			return nil, nil, service.ErrEndOfInput
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (r *spoolReader) Close(context.Context) error {
	r.once.Do(func() { close(r.closed) })
	return nil
}

func spoolPush(dir string, i int, body string) error {
	tmp := filepath.Join(dir, fmt.Sprintf("%08d.tmp", i))
	if err := os.WriteFile(tmp, []byte(body), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, fmt.Sprintf("%08d.msg", i)))
}

// -- registration ------------------------------------------------------------

func registerTestComponents() error {
	inSpec := func(field string) *service.ConfigSpec {
		return service.NewConfigSpec().
			Field(service.NewStringField(field)).
			Field(service.NewAutoRetryNacksToggleField())
	}
	if err := service.RegisterBatchInput("test_memory", inSpec("queue"),
		func(c *service.ParsedConfig, _ *service.Resources) (service.BatchInput, error) {
			name, err := c.FieldString("queue")
			if err != nil {
				return nil, err
			}
			q := getQueue(name)
			r := &memReader{q: q, closed: make(chan struct{})}
			r.gen = q.attach()
			return service.AutoRetryNacksBatchedToggled(c, r)
		}); err != nil {
		return err
	}
	if err := service.RegisterBatchInput("test_spool", inSpec("dir"),
		func(c *service.ParsedConfig, _ *service.Resources) (service.BatchInput, error) {
			dir, err := c.FieldString("dir")
			if err != nil {
				return nil, err
			}
			if strings.TrimSpace(dir) == "" {
				return nil, errors.New("dir is empty")
			}
			return service.AutoRetryNacksBatchedToggled(c, &spoolReader{dir: dir, inflight: map[string]struct{}{}, closed: make(chan struct{})})
		}); err != nil {
		return err
	}
	return service.RegisterBatchOutput("test_memory",
		service.NewConfigSpec().Field(service.NewStringField("store")).Field(service.NewOutputMaxInFlightField()),
		func(c *service.ParsedConfig, _ *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
			name, err := c.FieldString("store")
			if err != nil {
				return nil, service.BatchPolicy{}, 0, err
			}
			return &memWriter{s: getStore(name)}, service.BatchPolicy{}, 1, nil
		})
}

// testManifest is the production manifest plus the test components.
func testManifest() *manifest {
	m := productionManifest()
	m.inputs["amqp_1"] = amqp1EvidenceEntry() // evidence tests only; production refuses amqp_1
	m.inputs["nsq"] = nsqEvidenceEntry(false) // evidence tests only; production refuses nsq
	m.inputs["test_memory"] = &entry{
		Name: "test_memory", Class: ClassA,
		Fields:   map[string]fieldCheck{"queue": checkStaticString, "auto_replay_nacks": checkBoolFalse},
		Required: []string{"queue"}, Forced: map[string]any{"auto_replay_nacks": false}, Identity: []string{"queue"},
	}
	m.inputs["test_spool"] = &entry{
		Name: "test_spool", Class: ClassA,
		Fields:   map[string]fieldCheck{"dir": checkStaticString, "auto_replay_nacks": checkBoolFalse},
		Required: []string{"dir"}, Forced: map[string]any{"auto_replay_nacks": false}, Identity: []string{"dir"},
	}
	m.outputs["test_memory"] = &entry{
		Name: "test_memory", Class: ClassD,
		Fields:   map[string]fieldCheck{"store": checkStaticString},
		Required: []string{"store"},
	}
	return m
}
