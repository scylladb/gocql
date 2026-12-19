//go:build unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package gocql

import (
	"bytes"
	"context"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	frm "github.com/gocql/gocql/internal/frame"
)

// The buffer pool's safety rests on one invariant: a buffer is returned to
// marshalOutputPool only if a pooled fast path actually produced it. That is a
// property of the code path taken, not of the column's type: the reflect path
// and user Marshalers yield non-pooled buffers for columns whose TypeInfo says
// "poolable". (A pointer to a fast-path slice is dereferenced first, so it is
// still pooled.) Returning one of those would hand getMarshalOutput memory that
// is still referenced elsewhere, and in the Marshaler case memory the caller owns.
//
// marshalQueryValue sets the flag from the path it took, and the release loops in
// executeQuery and executeBatch recycle only flagged buffers, each exactly once.
//
// sync.Pool may drop a Put (always at random under -race), so the end-to-end tests
// repeat their Exec: a bug that releases a buffer wrongly is then missed only if
// every repetition's Put is dropped, which is vanishingly unlikely.

// listOfInt is a poolable column type: pooledMarshalType reports true for it,
// so a schema-driven release would try to recycle every value bound to it.
func listOfInt() CollectionType {
	return CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}
}

type marshalerInts []int32

func (m marshalerInts) MarshalCQL(info TypeInfo) ([]byte, error) {
	return Marshal(info, []int32(m))
}

// TestMarshalQueryValuePooledFlagMatchesPathTaken is the regression guard: for
// every value below the column type is poolable, so an implementation that
// predicted from TypeInfo would mark them all pooled. Only values that took a
// fast path are flagged. (These 3-element values are below marshalOutputMinPooled,
// so their buffers are not actually drawn from or returned to the pool; the flag
// is what is checked here.)
func TestMarshalQueryValuePooledFlagMatchesPathTaken(t *testing.T) {
	ints := []int32{1, 2, 3}

	cases := []struct {
		name       string
		value      any
		wantPooled bool
	}{
		{"fast path []int32", ints, true},
		{"fast path []int", []int{1, 2, 3}, true},
		// Reflect path: no fast path for []int8 elements.
		{"reflect path []int8", []int8{1, 2, 3}, false},
		// marshalQueryValue checks poolability against the dereferenced value.
		{"pointer to slice", &ints, true},
		// User-owned memory: must never be recycled.
		{"user Marshaler", marshalerInts(ints), false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst queryValues
			if err := marshalQueryValue(listOfInt(), tc.value, &dst); err != nil {
				t.Fatalf("marshalQueryValue: %v", err)
			}
			if dst.pooled != tc.wantPooled {
				t.Fatalf("pooled = %v, want %v (column type is poolable, so this "+
					"fails if poolability is predicted from TypeInfo)", dst.pooled, tc.wantPooled)
			}
		})
	}

	// The premise of the test: TypeInfo alone says "poolable" for all of them.
	if !pooledMarshalType(listOfInt()) {
		t.Fatal("list<int> is expected to be a poolable column type; test premise is stale")
	}
}

// drainOutputPool empties marshalOutputPool and returns what it held.
func drainOutputPool() [][]byte {
	var held [][]byte
	for i := 0; i < 1024; i++ {
		bp := marshalOutputPool.Get()
		if bp == nil {
			break
		}
		held = append(held, bp.([]byte))
	}
	return held
}

// releasedCount drains the pool and counts the copies of buf, by identity, so a
// buffer some other test or goroutine released is never counted.
func releasedCount(buf []byte) int {
	n := 0
	for _, b := range drainOutputPool() {
		if unsafe.SliceData(b) == unsafe.SliceData(buf) {
			n++
		}
	}
	return n
}

// poolProbeInts is above marshalOutputMinPooled once encoded, so it is pooled,
// and its values are distinctive enough that no other test encodes the same bytes.
func poolProbeInts() []int32 {
	ints := make([]int32, 2*marshalOutputMinPooled/4)
	for i := range ints {
		ints[i] = int32(i)*7919 + 0x5EED
	}
	return ints
}

// recordingMarshaler remembers every buffer MarshalCQL returned, so the test can
// look for exactly those arrays in the pool instead of an unrelated allocation.
type recordingMarshaler struct {
	ints []int32
	mu   *sync.Mutex
	outs *[]*byte
}

func (m recordingMarshaler) MarshalCQL(info TypeInfo) ([]byte, error) {
	b, err := Marshal(info, m.ints)
	if err == nil && len(b) > 0 {
		m.mu.Lock()
		*m.outs = append(*m.outs, unsafe.SliceData(b))
		m.mu.Unlock()
	}
	return b, err
}

// execRepetitions is how many times the end-to-end tests re-run their Exec; see
// the note on sync.Pool dropping Puts above.
const execRepetitions = 50

// TestExecReleasesPooledBufferOnce runs a pooled value through a real prepared
// EXECUTE and through a BATCH: each pooled buffer must be handed back exactly
// once (the explicit release and the deferred safety net must not both fire), and
// a user Marshaler's buffer must never reach the pool.
func TestExecReleasesPooledBufferOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := NewTestServer(t, protoVersion4, ctx)
	defer srv.Stop()
	srv.setBatchHook(func(_ *framer, stream int, resp *framer) {
		resp.writeHeader(0, frm.OpResult, stream)
		resp.writeInt(frm.ResultKindVoid)
	})
	db, err := testCluster(protoVersion4, srv.Address).CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	paths := []struct {
		name string
		exec func(value any) error
	}{
		{"query", func(v any) error { return db.Query("select listint", v).Exec() }},
		{"batch", func(v any) error {
			b := db.Batch(LoggedBatch)
			b.Query("select listint", v)
			return b.Exec()
		}},
	}
	for _, path := range paths {
		t.Run(path.name+"/pooled value is released once", func(t *testing.T) {
			// One P: Get cannot reach another P's private slot, so with more than
			// one a released copy could be missed by the drain below.
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
			ints := poolProbeInts()
			encoded, err := Marshal(listOfInt(), ints)
			if err != nil {
				t.Fatal(err)
			}
			released := 0
			for i := 0; i < execRepetitions; i++ {
				drainOutputPool()
				// Seed the pool with a buffer of exactly the encoded size, so the
				// request's buffer has a known identity when it is drawn from it.
				seed := make([]byte, 0, len(encoded))
				marshalOutputPool.Put(seed) //nolint:staticcheck // SA6002: as putMarshalOutput does
				if err := path.exec(ints); err != nil {
					t.Fatalf("exec: %v", err)
				}
				if !bytes.Equal(seed[:len(encoded)], encoded) {
					drainOutputPool()
					continue // the Put was dropped, so the request used another buffer
				}
				n := releasedCount(seed)
				if n > 1 {
					t.Fatalf("buffer released %d times", n)
				}
				released += n
			}
			if released == 0 {
				t.Fatal("this test's buffer was never released to the pool, so the check above was vacuous")
			}
		})

		t.Run(path.name+"/user Marshaler buffer is never released", func(t *testing.T) {
			var mu sync.Mutex
			var outs []*byte
			m := recordingMarshaler{ints: poolProbeInts(), mu: &mu, outs: &outs}
			for i := 0; i < execRepetitions; i++ {
				drainOutputPool()
				if err := path.exec(m); err != nil {
					t.Fatalf("exec: %v", err)
				}
				mu.Lock()
				produced := append([]*byte(nil), outs...)
				outs = outs[:0]
				mu.Unlock()
				if len(produced) == 0 {
					t.Fatal("the Marshaler was never called, so the check below would be vacuous")
				}
				inPool := map[*byte]bool{}
				for _, b := range drainOutputPool() {
					inPool[unsafe.SliceData(b)] = true
				}
				for _, p := range produced {
					if inPool[p] {
						t.Fatalf("user Marshaler buffer %p was released to the pool", p)
					}
				}
			}
		})
	}
}
