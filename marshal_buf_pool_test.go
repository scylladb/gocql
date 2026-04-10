//go:build all || unit
// +build all unit

/*
 * Copyright (C) 2026 ScyllaDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// --- Pool infrastructure tests ---

func TestGetMarshalBuf_ReturnsNonNil(t *testing.T) {
	buf := getMarshalBuf(0)
	if buf == nil {
		t.Fatal("getMarshalBuf(0) returned nil")
	}
	putMarshalBuf(buf)
}

func TestGetMarshalBuf_RespectsSizeHint(t *testing.T) {
	buf := getMarshalBuf(1024)
	if buf.Cap() < 1024 {
		t.Fatalf("expected capacity >= 1024, got %d", buf.Cap())
	}
	putMarshalBuf(buf)
}

// poolRetryAttempts bounds loops that wait for sync.Pool to hand a specific
// buffer back. Get may legally ignore a Put (and does randomly under -race), so
// a single probe proves nothing; a miss on every attempt is vanishingly unlikely.
const poolRetryAttempts = 64

// poolReturns reports whether getMarshalBuf eventually hands back a buffer put
// into the pool, running check on it when it does. Each attempt puts a fresh
// buffer from mk exactly once: one whose Get missed may still be pooled (in
// another P's slot), and putting it again would let two later Gets share it.
func poolReturns(mk func() *bytes.Buffer, check func(*bytes.Buffer)) bool {
	for i := 0; i < poolRetryAttempts; i++ {
		buf := mk()
		putMarshalBuf(buf)
		if got := getMarshalBuf(0); got == buf {
			check(got)
			return true
		}
	}
	return false
}

func TestGetMarshalBuf_IsReset(t *testing.T) {
	dirty := func() *bytes.Buffer {
		b := bytes.NewBuffer(make([]byte, 0, 64))
		b.WriteString("leftover data")
		return b
	}
	ok := poolReturns(dirty, func(got *bytes.Buffer) {
		if got.Len() != 0 {
			t.Fatalf("expected reused buffer to be reset, got len=%d", got.Len())
		}
	})
	if !ok {
		t.Fatal("pool never handed back the dirty buffer, so the reset was not exercised")
	}
}

func TestPutMarshalBuf_NilSafe(t *testing.T) {
	// Should not panic.
	putMarshalBuf(nil)
}

func TestPutMarshalBuf_DiscardsOversized(t *testing.T) {
	// Control: a small buffer must come back, otherwise "not returned" below
	// would hold for any buffer and prove nothing.
	small := func() *bytes.Buffer { return bytes.NewBuffer(make([]byte, 0, 16)) }
	if !poolReturns(small, func(*bytes.Buffer) {}) {
		t.Fatal("pool never retained a small buffer; the oversized check would be vacuous")
	}

	for i := 0; i < poolRetryAttempts; i++ {
		big := bytes.NewBuffer(make([]byte, 0, marshalBufMaxCap+1))
		putMarshalBuf(big)
		if got := getMarshalBuf(0); got == big {
			t.Fatalf("buffer with cap %d > marshalBufMaxCap was retained by the pool", big.Cap())
		}
	}
}

func TestFinishMarshalBuf_CopiesData(t *testing.T) {
	buf := getMarshalBuf(0)
	buf.WriteString("hello world")
	orig := buf.Bytes() // the buffer's own storage

	result := finishMarshalBuf(buf)
	if string(result) != "hello world" {
		t.Fatalf("expected 'hello world', got %q", result)
	}

	// Scribble over the original storage directly. This does not depend on
	// which buffer sync.Pool hands out later: a result that aliased the pooled
	// storage would change too.
	for i := range orig {
		orig[i] = 'X'
	}
	if string(result) != "hello world" {
		t.Fatalf("result aliases the pooled buffer: got %q after overwriting its storage", result)
	}
}

func TestFinishMarshalBuf_TransfersOversized(t *testing.T) {
	buf := bytes.NewBuffer(make([]byte, 0, marshalBufMaxCap+1))
	buf.WriteString("payload")
	orig := buf.Bytes()

	result := finishMarshalBuf(buf)
	if string(result) != "payload" {
		t.Fatalf("got %q", result)
	}
	if &result[0] != &orig[0] {
		t.Fatal("oversized buffer should be handed over without a copy")
	}
	if cap(result) != len(result) {
		t.Fatalf("transferred slice must be capped to its length, cap=%d len=%d", cap(result), len(result))
	}
}

func TestFinishMarshalBuf_EmptyBuffer(t *testing.T) {
	buf := getMarshalBuf(0)
	result := finishMarshalBuf(buf)
	if result == nil {
		t.Fatal("expected non-nil empty slice, got nil")
	}
	if len(result) != 0 {
		t.Fatalf("expected empty slice, got len=%d", len(result))
	}
}

// TestFinishMarshalBuf_CapacityBoundary checks the copy/transfer split is on
// capacity: at marshalBufMaxCap the data is copied (and the buffer pooled), one
// byte above it the backing storage is handed over without a copy.
func TestFinishMarshalBuf_CapacityBoundary(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity int
		wantCopy bool
	}{
		{"at max", marshalBufMaxCap, true},
		{"above max", marshalBufMaxCap + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := bytes.NewBuffer(make([]byte, 0, tc.capacity))
			if buf.Cap() != tc.capacity {
				t.Fatalf("setup: cap=%d, want %d", buf.Cap(), tc.capacity)
			}
			buf.WriteString("payload")
			src := &buf.Bytes()[0]
			result := finishMarshalBuf(buf)
			if string(result) != "payload" {
				t.Fatalf("got %q", result)
			}
			if aliased := &result[0] == src; aliased == tc.wantCopy {
				t.Fatalf("aliased=%v, want copy=%v", aliased, tc.wantCopy)
			}
			if !tc.wantCopy && cap(result) != len(result) {
				t.Fatalf("transferred slice cap=%d, want %d", cap(result), len(result))
			}
		})
	}
}

// TestFinishMarshalBuf_OversizedCapShortOutput: a small output in an oversized
// buffer is transferred, not copied, because the split uses capacity.
func TestFinishMarshalBuf_OversizedCapShortOutput(t *testing.T) {
	buf := getMarshalBuf(marshalBufMaxCap * 2)
	buf.WriteString("x")
	src := &buf.Bytes()[0]
	result := finishMarshalBuf(buf)
	if string(result) != "x" || &result[0] != src {
		t.Fatalf("expected transferred storage with %q, got %q", "x", result)
	}
}

// TestFinishMarshalBuf_TransferredOutputStable: transferred storage is never
// pooled, so later marshal calls cannot overwrite it.
func TestFinishMarshalBuf_TransferredOutputStable(t *testing.T) {
	buf := getMarshalBuf(marshalBufMaxCap * 2)
	buf.WriteString("keep me")
	result := finishMarshalBuf(buf)
	for i := 0; i < 1000; i++ {
		b := getMarshalBuf(marshalBufMaxCap * 2)
		b.WriteString("OVERWRITE")
		finishMarshalBuf(b)
		s := getMarshalBuf(8)
		s.WriteString("OVERWRITE")
		putMarshalBuf(s)
	}
	if string(result) != "keep me" {
		t.Fatalf("transferred output changed: %q", result)
	}
}

// --- Concurrent safety test ---

func TestMarshalBufPool_ConcurrentSafety(t *testing.T) {
	const goroutines = 100
	const iterations = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				buf := getMarshalBuf(64)
				buf.WriteString("data from goroutine")
				result := finishMarshalBuf(buf)
				if string(result) != "data from goroutine" {
					t.Errorf("goroutine %d iteration %d: got %q", id, i, result)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// --- fixedElemSize tests ---

func TestFixedElemSize(t *testing.T) {
	tests := []struct {
		typ      Type
		expected int
	}{
		{TypeInt, 4},
		{TypeFloat, 4},
		{TypeDate, 4},
		{TypeBigInt, 8},
		{TypeDouble, 8},
		{TypeTimestamp, 8},
		{TypeCounter, 8},
		{TypeTime, 8},
		{TypeUUID, 16},
		{TypeTimeUUID, 16},
		// Small fixed types excluded intentionally (see fixedElemSize comment).
		{TypeBoolean, 0},
		{TypeTinyInt, 0},
		{TypeSmallInt, 0},
		// Variable-length types should return 0.
		{TypeVarchar, 0},
		{TypeBlob, 0},
		{TypeText, 0},
		{TypeVarint, 0},
		{TypeDecimal, 0},
		{TypeCustom, 0},
	}

	for _, tc := range tests {
		info := NativeType{proto: protoVersion4, typ: tc.typ}
		got := fixedElemSize(info)
		if got != tc.expected {
			t.Errorf("fixedElemSize(%v) = %d, want %d", tc.typ, got, tc.expected)
		}
	}
}

// --- Round-trip correctness: marshal with pooled buffers produces identical output ---

func TestMarshalList_PooledRoundTrip_IntSlice(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	input := []int32{1, 2, 3, -1, 0, math.MaxInt32, math.MinInt32}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatalf("unmarshalList: %v", err)
	}

	if len(output) != len(input) {
		t.Fatalf("len mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if input[i] != output[i] {
			t.Errorf("element %d: got %d, want %d", i, output[i], input[i])
		}
	}
}

func TestMarshalList_PooledRoundTrip_Float32Slice(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeFloat},
	}

	input := []float32{0.0, 1.5, -1.5, math.MaxFloat32, math.SmallestNonzeroFloat32, float32(math.NaN())}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatalf("unmarshalList: %v", err)
	}

	if len(output) != len(input) {
		t.Fatalf("len mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		// NaN != NaN, so compare bits.
		if math.Float32bits(input[i]) != math.Float32bits(output[i]) {
			t.Errorf("element %d: got bits %08x, want %08x", i, math.Float32bits(output[i]), math.Float32bits(input[i]))
		}
	}
}

func TestMarshalList_PooledRoundTrip_StringSlice(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}

	input := []string{"hello", "", "world", "a longer string with spaces"}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}

	var output []string
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatalf("unmarshalList: %v", err)
	}

	if len(output) != len(input) {
		t.Fatalf("len mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if input[i] != output[i] {
			t.Errorf("element %d: got %q, want %q", i, output[i], input[i])
		}
	}
}

func TestMarshalList_PooledRoundTrip_Empty(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	input := []int32{}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatalf("unmarshalList: %v", err)
	}

	if len(output) != 0 {
		t.Fatalf("expected empty slice, got len=%d", len(output))
	}
}

func TestMarshalList_PooledRoundTrip_Nil(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	data, err := marshalList(info, nil)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}
	if data != nil {
		t.Fatalf("expected nil for nil input, got %v", data)
	}
}

func TestMarshalMap_PooledRoundTrip(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	input := map[string]int{"alpha": 1, "beta": 2, "gamma": 3}
	data, err := marshalMap(info, input)
	if err != nil {
		t.Fatalf("marshalMap: %v", err)
	}

	var output map[string]int
	if err := unmarshalMap(info, data, &output); err != nil {
		t.Fatalf("unmarshalMap: %v", err)
	}

	if len(output) != len(input) {
		t.Fatalf("len mismatch: got %d, want %d", len(output), len(input))
	}
	for k, v := range input {
		if output[k] != v {
			t.Errorf("key %q: got %d, want %d", k, output[k], v)
		}
	}
}

func TestMarshalMap_PooledRoundTrip_Empty(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	input := map[string]int{}
	data, err := marshalMap(info, input)
	if err != nil {
		t.Fatalf("marshalMap: %v", err)
	}

	var output map[string]int
	if err := unmarshalMap(info, data, &output); err != nil {
		t.Fatalf("unmarshalMap: %v", err)
	}

	if len(output) != 0 {
		t.Fatalf("expected empty map, got len=%d", len(output))
	}
}

func TestMarshalVector_PooledRoundTrip(t *testing.T) {
	// Float32 would be handled by marshalVectorFloat32 before reaching the
	// pooled buffer, so use a subtype that only the generic encoder serves.
	info := VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + apacheCassandraTypePrefix + "UTF8Type, 3)",
		},
		SubType:    NativeType{proto: protoVersion4, typ: TypeVarchar},
		Dimensions: 3,
	}

	input := []string{"a", "bb", "ccc"}
	data, err := marshalVector(info, input)
	if err != nil {
		t.Fatalf("marshalVector: %v", err)
	}

	var output []string
	if err := unmarshalVector(info, data, &output); err != nil {
		t.Fatalf("unmarshalVector: %v", err)
	}

	if len(output) != len(input) {
		t.Fatalf("len mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if input[i] != output[i] {
			t.Errorf("element %d: got %q, want %q", i, output[i], input[i])
		}
	}
}

// remarshalLeavesOutput marshals first, then marshals second repeatedly so a
// pooled buffer gets reused, and fails if first's output changed meanwhile.
func remarshalLeavesOutput(t *testing.T, marshal func(any) ([]byte, error), first, second any) []byte {
	t.Helper()
	data, err := marshal(first)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := bytes.Clone(data)
	for range 10 {
		if _, err := marshal(second); err != nil {
			t.Fatalf("marshal: %v", err)
		}
	}
	if !bytes.Equal(data, want) {
		t.Fatalf("output changed after a later marshal:\n got %x\nwant %x", data, want)
	}
	return data
}

func TestMarshalMap_PooledOutputOwnership(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}
	marshal := func(v any) ([]byte, error) { return marshalMap(info, v) }
	build := func(n, base int) map[string]int {
		m := make(map[string]int, n)
		for i := range n {
			m[fmt.Sprintf("key-%03d", base+i)] = base + i
		}
		return m
	}
	// One entry takes the already-sorted branch of finishSortedMarshalBuf;
	// twenty entries in Go map order take the reordering branch.
	for _, n := range []int{1, 20} {
		t.Run(fmt.Sprintf("entries=%d", n), func(t *testing.T) {
			data := remarshalLeavesOutput(t, marshal, build(n, 0), build(n, 500))
			if got := int(binary.BigEndian.Uint32(data)); got != n {
				t.Fatalf("count = %d, want %d", got, n)
			}
			var entries [][]byte
			for rest := data[4:]; len(rest) > 0; {
				start := rest
				for range 2 { // key, then value
					size := int(binary.BigEndian.Uint32(rest))
					rest = rest[4+size:]
				}
				entries = append(entries, start[:len(start)-len(rest)])
			}
			if len(entries) != n || !slices.IsSortedFunc(entries, bytes.Compare) {
				t.Fatalf("entries not sorted: %q", entries)
			}
		})
	}
}

func TestMarshalVector_PooledOutputOwnership(t *testing.T) {
	info := VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + apacheCassandraTypePrefix + "UTF8Type, 3)",
		},
		SubType:    NativeType{proto: protoVersion4, typ: TypeVarchar},
		Dimensions: 3,
	}
	marshal := func(v any) ([]byte, error) { return marshalVector(info, v) }
	remarshalLeavesOutput(t, marshal, []string{"a", "bb", "ccc"}, []string{"xxx", "yy", "z"})
}

// --- Byte-compatibility: pooled output is identical to expected wire format ---

func TestMarshalList_ByteCompatibility(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	input := []int32{1, 2}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatalf("marshalList: %v", err)
	}

	// Build expected wire format manually:
	// 4 bytes: element count (2)
	// For each element: 4 bytes length (4) + 4 bytes data
	var expected bytes.Buffer
	binary.Write(&expected, binary.BigEndian, int32(2)) // count
	binary.Write(&expected, binary.BigEndian, int32(4)) // len(elem 0)
	binary.Write(&expected, binary.BigEndian, int32(1)) // elem 0
	binary.Write(&expected, binary.BigEndian, int32(4)) // len(elem 1)
	binary.Write(&expected, binary.BigEndian, int32(2)) // elem 1

	if !bytes.Equal(data, expected.Bytes()) {
		t.Fatalf("wire format mismatch:\ngot:  %x\nwant: %x", data, expected.Bytes())
	}
}

// --- Concurrent marshal correctness ---

func TestMarshalList_ConcurrentCorrectness(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	const goroutines = 50
	const size = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			input := make([]int32, size)
			for i := range input {
				input[i] = int32(i)
			}
			data, err := marshalList(info, input)
			if err != nil {
				t.Errorf("marshalList: %v", err)
				return
			}

			var output []int32
			if err := unmarshalList(info, data, &output); err != nil {
				t.Errorf("unmarshalList: %v", err)
				return
			}

			for i := range input {
				if input[i] != output[i] {
					t.Errorf("element %d: got %d, want %d", i, output[i], input[i])
					return
				}
			}
		}()
	}
	wg.Wait()
}

// --- Benchmarks for list marshal with pooled buffers ---

func BenchmarkMarshalListInt32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	for _, s := range sizes {
		input := make([]int32, s.n)
		for i := range input {
			input[i] = int32(i)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 4))
			for i := 0; i < b.N; i++ {
				_, err := marshalList(info, input)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListFloat32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeFloat},
	}

	for _, s := range sizes {
		input := make([]float32, s.n)
		for i := range input {
			input[i] = float32(i) * 0.1
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 4))
			for i := 0; i < b.N; i++ {
				_, err := marshalList(info, input)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListBigInt(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
	}

	for _, s := range sizes {
		input := make([]int64, s.n)
		for i := range input {
			input[i] = int64(i) * 1000
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 8))
			for i := 0; i < b.N; i++ {
				_, err := marshalList(info, input)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalMapStringInt(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	for _, s := range sizes {
		input := make(map[string]int, s.n)
		for i := 0; i < s.n; i++ {
			input[string(rune('a'+i%26))+string(rune('0'+i/26))] = i
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, err := marshalMap(info, input)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// An oversized count must be rejected before the presized buffer is grown: a
// zero-storage slice costs nothing to build, but Grow(n*(4+size)) would reserve
// gigabytes.
func TestMarshalList_OversizedCountRejectedBeforeAlloc(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("needs a 64-bit int to build a slice longer than MaxInt32")
	}
	type unit struct{}            // zero-size elements: the slice header is the only cost
	n := int64(math.MaxInt32) + 1 // a variable, so 32-bit builds still compile
	big := make([]unit, n)
	info := CollectionType{NativeType: NewNativeType(4, TypeList), Elem: NewNativeType(4, TypeInt)}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := marshalList(info, big)
	runtime.ReadMemStats(&after)

	if err == nil || !strings.Contains(err.Error(), "collection too large") {
		t.Fatalf("want collection-too-large error, got %v", err)
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
		t.Fatalf("allocated %d bytes before rejecting the count", grown)
	}
}

// reflectInt64s is a named slice type without a Marshaler method, so Marshal
// reaches the reflective list encoder rather than a concrete fast path.
type reflectInt64s []int64

// A large list on the reflective path is presized exactly, not regrown by
// doubling. The per-element encoding cost is measured separately and taken off,
// so what is left is the list buffer. Presized, that is 1x the output (2x under
// -race); doubling costs 3.5x (7x under -race).
func TestMarshalList_LargeReflectListPresizedExactly(t *testing.T) {
	info := CollectionType{NativeType: NewNativeType(4, TypeList), Elem: NewNativeType(4, TypeBigInt)}
	src := make(reflectInt64s, 200_000)
	for i := range src {
		src[i] = int64(i)*7 + 1000 // above the runtime's small-integer boxing cache
	}
	allocated := func(f func()) uint64 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		f()
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	rv := reflect.ValueOf(src)
	elems := allocated(func() {
		for i := range src {
			if _, err := Marshal(info.Elem, rv.Index(i).Interface()); err != nil {
				t.Fatal(err)
			}
		}
	})
	var data []byte
	var err error
	total := allocated(func() { data, err = marshalList(info, src) })
	if err != nil {
		t.Fatal(err)
	}
	if want := 4 + len(src)*(4+8); len(data) != want {
		t.Fatalf("encoded %d bytes, want %d", len(data), want)
	}
	if total < elems || total-elems > 5*uint64(len(data))/2 {
		t.Fatalf("list buffer cost %d bytes for a %d-byte list (total %d, elements %d): it was regrown",
			int64(total)-int64(elems), len(data), total, elems)
	}
	var got []int64
	if err := Unmarshal(info, data, &got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64(src)) {
		t.Fatal("decoded values differ")
	}
}

// A large collection whose first element cannot be encoded must fail before the
// buffer is sized from the count.
func TestMarshalCollection_FirstElementErrorBeforePresize(t *testing.T) {
	const n = 1 << 24 // 16 Mi zero-size elements; a count-sized hint would be 320 MiB
	type unit struct{}
	list := make([]unit, n)
	m := make(map[int]unit, 1<<18) // a count-sized hint would be 10 MiB; ints do not encode as uuid
	for i := range 1 << 18 {
		m[i] = unit{}
	}
	for _, tc := range []struct {
		name    string
		marshal func() ([]byte, error)
	}{
		{"list", func() ([]byte, error) {
			return marshalList(CollectionType{NativeType: NewNativeType(4, TypeList), Elem: NewNativeType(4, TypeUUID)}, list)
		}},
		{"map", func() ([]byte, error) {
			return marshalMap(CollectionType{NativeType: NewNativeType(4, TypeMap), Key: NewNativeType(4, TypeUUID), Elem: NewNativeType(4, TypeUUID)}, m)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := tc.marshal()
			runtime.ReadMemStats(&after)
			if err == nil {
				t.Fatal("want an element error")
			}
			if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
				t.Fatalf("allocated %d bytes before the first element failed", grown)
			}
		})
	}
}
