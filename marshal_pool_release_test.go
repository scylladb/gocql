//go:build all || unit

package gocql

import (
	"context"
	"sync"
	"testing"
	"unsafe"
)

// The buffer pool's safety rests on one invariant: a buffer is returned to
// marshalOutputPool only if a pooled fast path actually produced it. That is a
// property of the code path taken, not of the column's type — the reflect
// path, pointer values and user Marshalers all yield non-pooled buffers for
// columns whose TypeInfo says "poolable" (pointers are dereferenced first, so a
// pointer to a fast-path slice is still pooled). Returning one of those would hand
// getMarshalOutput memory that is still referenced elsewhere, and in the
// Marshaler case memory the caller owns.
//
// This test pins that marshalQueryValue sets the flag from the path it took;
// the release loops only recycle flagged buffers.
//
// sync.Pool may drop a Put (always at random under -race), so the end-to-end test
// repeats its Exec: a bug that releases a buffer wrongly is then missed only if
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
// predicted from TypeInfo would mark them all pooled. Only the concrete
// fast-path slice actually comes from the pool.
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

// drainOutputPool empties marshalOutputPool and returns the backing arrays it held.
func drainOutputPool() map[*byte]int {
	seen := map[*byte]int{}
	for i := 0; i < 1024; i++ {
		bp := marshalOutputPool.Get()
		if bp == nil {
			break
		}
		if b := bp.([]byte); cap(b) > 0 {
			seen[unsafe.SliceData(b)]++
		}
	}
	return seen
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

// execRepetitions is how many times the end-to-end test re-runs its Exec; see the
// note on sync.Pool dropping Puts above.
const execRepetitions = 50

// TestExecuteQueryReleasesPooledBufferOnce runs a pooled value through a real
// prepared EXECUTE: the buffer must be handed back at most once (the explicit
// release and the deferred safety net must not both fire), and a user
// Marshaler's buffer must never reach the pool.
func TestExecuteQueryReleasesPooledBufferOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := NewTestServer(t, protoVersion4, ctx)
	defer srv.Stop()
	db, err := testCluster(protoVersion4, srv.Address).CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	t.Run("pooled value is released at most once", func(t *testing.T) {
		// Large enough to be above marshalOutputMinPooled, or nothing is pooled.
		ints := make([]int32, 2*marshalOutputMinPooled/4)
		released := 0
		for i := 0; i < execRepetitions; i++ {
			drainOutputPool()
			if err := db.Query("select listint", ints).Exec(); err != nil {
				t.Fatalf("exec: %v", err)
			}
			for ptr, n := range drainOutputPool() {
				if n > 1 {
					t.Fatalf("buffer %p released %d times", ptr, n)
				}
				released++
			}
		}
		if released == 0 {
			t.Fatal("no buffer was ever released to the pool, so the check above was vacuous")
		}
	})

	t.Run("user Marshaler buffer is never released", func(t *testing.T) {
		var mu sync.Mutex
		var outs []*byte
		m := recordingMarshaler{ints: make([]int32, 2*marshalOutputMinPooled/4), mu: &mu, outs: &outs}
		for i := 0; i < execRepetitions; i++ {
			drainOutputPool()
			if err := db.Query("select listint", m).Exec(); err != nil {
				t.Fatalf("exec: %v", err)
			}
			mu.Lock()
			produced := append([]*byte(nil), outs...)
			outs = outs[:0]
			mu.Unlock()
			if len(produced) == 0 {
				t.Fatal("the Marshaler was never called, so the check below would be vacuous")
			}
			inPool := drainOutputPool()
			for _, p := range produced {
				if _, ok := inPool[p]; ok {
					t.Fatalf("user Marshaler buffer %p was released to the pool", p)
				}
			}
		}
	})
}
