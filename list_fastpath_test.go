//go:build all || unit
// +build all unit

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
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

// --- Helper to create list CollectionType ---

func listTypeInfo(elemType Type) CollectionType {
	return CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: elemType},
	}
}

func setTypeInfo(elemType Type) CollectionType {
	return CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeSet},
		Elem:       NativeType{proto: protoVersion4, typ: elemType},
	}
}

// --- Round-trip correctness tests ---

func TestMarshalListFastPath_Float32_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	input := []float32{1.5, -2.5, 3.14, 0, math.MaxFloat32, math.SmallestNonzeroFloat32}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Float64_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeDouble)
	input := []float64{1.5, -2.5, math.Pi, 0, math.MaxFloat64, math.SmallestNonzeroFloat64}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int32_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int32{0, 1, -1, math.MaxInt32, math.MinInt32, 42}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int64_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	input := []int64{0, 1, -1, math.MaxInt64, math.MinInt64, 42}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int64Timestamp_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeTimestamp)
	input := []int64{0, 1714000000000, -1, math.MaxInt64}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

// --- Empty list tests ---

func TestMarshalListFastPath_Float32_Empty(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	input := []float32{}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != 0 {
		t.Fatalf("expected empty slice, got length %d", len(output))
	}
}

func TestMarshalListFastPath_Int32_Empty(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int32{}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != 0 {
		t.Fatalf("expected empty slice, got length %d", len(output))
	}
}

// --- Nil list tests ---

func TestMarshalListFastPath_Float32_Nil(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	var input []float32 // nil

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}
	if data != nil {
		t.Fatalf("expected nil data for nil input, got %v", data)
	}
}

func TestMarshalListFastPath_Int32_Nil(t *testing.T) {
	info := listTypeInfo(TypeInt)
	var input []int32 // nil

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}
	if data != nil {
		t.Fatalf("expected nil data for nil input, got %v", data)
	}
}

func TestUnmarshalListFastPath_Float32_NilData(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	var output []float32

	if err := unmarshalList(info, nil, &output); err != nil {
		t.Fatal(err)
	}
	if output != nil {
		t.Fatalf("expected nil output, got %v", output)
	}
}

func TestUnmarshalListFastPath_Int32_NilData(t *testing.T) {
	info := listTypeInfo(TypeInt)
	var output []int32

	if err := unmarshalList(info, nil, &output); err != nil {
		t.Fatal(err)
	}
	if output != nil {
		t.Fatalf("expected nil output, got %v", output)
	}
}

// --- Destination ownership tests ---

// A decoder must not write into the destination's existing backing array: callers
// keep the slice from each Scan, and the generic path always allocates a new one.
func TestUnmarshalListFastPath_DoesNotReuseDestination(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"float32", func(t *testing.T) {
			info := listTypeInfo(TypeFloat)
			first, _ := marshalList(info, []float32{1, 2, 3})
			second, _ := marshalList(info, []float32{4, 5})
			var dst []float32
			if err := unmarshalList(info, first, &dst); err != nil {
				t.Fatal(err)
			}
			kept := dst
			if err := unmarshalList(info, second, &dst); err != nil {
				t.Fatal(err)
			}
			if kept[0] != 1 || kept[1] != 2 || kept[2] != 3 {
				t.Fatalf("earlier result overwritten by a later decode: %v", kept)
			}
		}},
		{"int64", func(t *testing.T) {
			info := listTypeInfo(TypeBigInt)
			first, _ := marshalList(info, []int64{100, 200, 300})
			second, _ := marshalList(info, []int64{400, 500})
			var dst []int64
			if err := unmarshalList(info, first, &dst); err != nil {
				t.Fatal(err)
			}
			kept := dst
			if err := unmarshalList(info, second, &dst); err != nil {
				t.Fatal(err)
			}
			if kept[0] != 100 || kept[1] != 200 || kept[2] != 300 {
				t.Fatalf("earlier result overwritten by a later decode: %v", kept)
			}
		}},
		{"empty list is non-nil", func(t *testing.T) {
			info := listTypeInfo(TypeInt)
			data, _ := marshalList(info, []int32{})
			var dst []int32
			if err := unmarshalList(info, data, &dst); err != nil {
				t.Fatal(err)
			}
			if dst == nil || len(dst) != 0 {
				t.Fatalf("want empty non-nil slice, got %#v", dst)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

// A zero-length, non-null element is Cassandra's legacy empty value and decodes to
// the zero value on the generic path, so the fast paths must accept it too.
func TestUnmarshalListFastPath_ZeroLengthElementIsZero(t *testing.T) {
	data := []byte{0, 0, 0, 1, 0, 0, 0, 0} // one element of length 0
	for _, typ := range []Type{TypeFloat, TypeDouble, TypeInt, TypeBigInt} {
		info := listTypeInfo(typ)
		switch typ {
		case TypeFloat:
			var dst []float32
			if err := unmarshalList(info, data, &dst); err != nil || len(dst) != 1 || dst[0] != 0 {
				t.Errorf("float32: dst=%v err=%v", dst, err)
			}
		case TypeDouble:
			var dst []float64
			if err := unmarshalList(info, data, &dst); err != nil || len(dst) != 1 || dst[0] != 0 {
				t.Errorf("float64: dst=%v err=%v", dst, err)
			}
		case TypeInt:
			var dst []int32
			if err := unmarshalList(info, data, &dst); err != nil || len(dst) != 1 || dst[0] != 0 {
				t.Errorf("int32: dst=%v err=%v", dst, err)
			}
		case TypeBigInt:
			var dst []int64
			if err := unmarshalList(info, data, &dst); err != nil || len(dst) != 1 || dst[0] != 0 {
				t.Errorf("int64: dst=%v err=%v", dst, err)
			}
		}
	}
}

// --- Decoding into a pre-sized destination ---

func TestUnmarshalListFastPath_Float32_PreSizedDestination(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	input := []float32{1.0, 2.0, 3.0}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	// Pre-allocate a slice with extra capacity
	existing := make([]float32, 0, 10)
	if err := unmarshalList(info, data, &existing); err != nil {
		t.Fatal(err)
	}

	if len(existing) != 3 {
		t.Fatalf("length mismatch: got %d, want 3", len(existing))
	}
	for i := range input {
		if existing[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, existing[i], input[i])
		}
	}
}

func TestUnmarshalListFastPath_Int64_PreSizedDestination(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	input := []int64{100, 200, 300, 400}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	// Pre-allocate with exact capacity
	existing := make([]int64, 0, 4)
	if err := unmarshalList(info, data, &existing); err != nil {
		t.Fatal(err)
	}

	if len(existing) != 4 {
		t.Fatalf("length mismatch: got %d, want 4", len(existing))
	}
	for i := range input {
		if existing[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, existing[i], input[i])
		}
	}
}

// --- Wire format compatibility test ---
// Verify the fast-path produces identical bytes to the reflect path.

func TestMarshalListFastPath_WireCompatibility_Int32(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int32{1, 2, 3}

	// Expected wire format: [count=3] + 3 × ([len=4] + [big-endian int32])
	// Total = 4 + 3*8 = 28 bytes
	expected := make([]byte, 28)
	binary.BigEndian.PutUint32(expected[0:], 3)  // count
	binary.BigEndian.PutUint32(expected[4:], 4)  // elem 0 length
	binary.BigEndian.PutUint32(expected[8:], 1)  // elem 0 value
	binary.BigEndian.PutUint32(expected[12:], 4) // elem 1 length
	binary.BigEndian.PutUint32(expected[16:], 2) // elem 1 value
	binary.BigEndian.PutUint32(expected[20:], 4) // elem 2 length
	binary.BigEndian.PutUint32(expected[24:], 3) // elem 2 value

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	if len(data) != len(expected) {
		t.Fatalf("wire size mismatch: got %d, want %d", len(data), len(expected))
	}
	for i := range expected {
		if data[i] != expected[i] {
			t.Errorf("byte %d: got %02x, want %02x", i, data[i], expected[i])
		}
	}
}

func TestMarshalListFastPath_WireCompatibility_Float64(t *testing.T) {
	info := listTypeInfo(TypeDouble)
	input := []float64{1.5, -2.5}

	// Expected wire format: [count=2] + 2 × ([len=8] + [big-endian float64])
	// Total = 4 + 2*12 = 28 bytes
	expected := make([]byte, 28)
	binary.BigEndian.PutUint32(expected[0:], 2)                       // count
	binary.BigEndian.PutUint32(expected[4:], 8)                       // elem 0 length
	binary.BigEndian.PutUint64(expected[8:], math.Float64bits(1.5))   // elem 0 value
	binary.BigEndian.PutUint32(expected[16:], 8)                      // elem 1 length
	binary.BigEndian.PutUint64(expected[20:], math.Float64bits(-2.5)) // elem 1 value

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	if len(data) != len(expected) {
		t.Fatalf("wire size mismatch: got %d, want %d", len(data), len(expected))
	}
	for i := range expected {
		if data[i] != expected[i] {
			t.Errorf("byte %d: got %02x, want %02x", i, data[i], expected[i])
		}
	}
}

// --- Boundary value tests ---

func TestMarshalListFastPath_Float32_SpecialValues(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	nan := float32(math.NaN())
	inf := float32(math.Inf(1))
	negInf := float32(math.Inf(-1))
	negZero := math.Float32frombits(0x80000000)
	input := []float32{nan, inf, negInf, 0, negZero}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	// NaN != NaN, check bits
	if math.Float32bits(output[0]) != math.Float32bits(nan) {
		t.Errorf("NaN bits mismatch: got %08x, want %08x", math.Float32bits(output[0]), math.Float32bits(nan))
	}
	if output[1] != inf {
		t.Errorf("Inf: got %v, want %v", output[1], inf)
	}
	if output[2] != negInf {
		t.Errorf("-Inf: got %v, want %v", output[2], negInf)
	}
	if output[3] != 0 {
		t.Errorf("+0: got %v, want 0", output[3])
	}
	if math.Float32bits(output[4]) != 0x80000000 {
		t.Errorf("-0 bits mismatch: got %08x, want 80000000", math.Float32bits(output[4]))
	}
}

func TestMarshalListFastPath_Int32_BoundaryValues(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int32{math.MaxInt32, math.MinInt32, 0, 1, -1}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %d, want %d", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int64_BoundaryValues(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	input := []int64{math.MaxInt64, math.MinInt64, 0, 1, -1}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %d, want %d", i, output[i], input[i])
		}
	}
}

// --- Wrong-type fallback tests ---
// Verify that passing a genuinely non-matching Go type falls through to the
// reflect path. (Earlier revisions used []int for TypeInt, but Go's marshalList
// has an explicit []int fast-path branch for TypeInt, so []int is no longer a
// "wrong type" — it hits the fast path. Use a custom named type to actually
// exercise the reflect fallback.)

type namedInt32 int32

func TestMarshalListFastPath_NonMatchingType_FallsToReflect(t *testing.T) {
	info := listTypeInfo(TypeInt)
	// namedInt32 does not match any concrete-type fast path; falls through
	// to the reflect marshal/unmarshal.
	input := []namedInt32{namedInt32(1), namedInt32(2), namedInt32(3)}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []namedInt32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != 3 ||
		output[0] != namedInt32(1) || output[1] != namedInt32(2) || output[2] != namedInt32(3) {
		t.Errorf("reflect fallback: got %v, want [1 2 3]", output)
	}
}

// TestUnmarshalListFastPath_NonMatchingType_ReflectPath verifies that the
// reflect fallback path in unmarshalList handles unmarshal targets without a
// fast-path match. We use *[]any to force the reflect path even on the typed
// unmarshal side.
func TestUnmarshalListFastPath_NonMatchingType_ReflectPath(t *testing.T) {
	info := listTypeInfo(TypeVarchar)
	// Wire: [count=2][len=5][hello][len=5][world]
	data := buildCQLList([]byte("hello"), []byte("world"))
	var output []any
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}
	if len(output) != 2 {
		t.Fatalf("expected length 2, got %d", len(output))
	}
	// The reflect path decodes VARCHAR elements as []byte (not string) when
	// the destination is []any; verify the byte content matches.
	got0, ok := output[0].([]byte)
	if !ok || string(got0) != "hello" {
		t.Errorf("output[0]: got %v, want hello (as []byte)", output[0])
	}
	got1, ok := output[1].([]byte)
	if !ok || string(got1) != "world" {
		t.Errorf("output[1]: got %v, want world (as []byte)", output[1])
	}
}

// --- Set type tests (sets use the same code path as lists) ---

func TestMarshalSetFastPath_Int32_RoundTrip(t *testing.T) {
	info := setTypeInfo(TypeInt)
	input := []int32{10, 20, 30}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalSetFastPath_Float64_RoundTrip(t *testing.T) {
	info := setTypeInfo(TypeDouble)
	input := []float64{1.1, 2.2, 3.3}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

// --- Large list test ---

func TestMarshalListFastPath_Float32_Large(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	n := 10000
	input := make([]float32, n)
	for i := range input {
		input[i] = float32(i) * 0.1
	}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != n {
		t.Fatalf("length mismatch: got %d, want %d", len(output), n)
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %v, want %v", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int64_Large(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	n := 10000
	input := make([]int64, n)
	for i := range input {
		input[i] = int64(i) * 1000000
	}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != n {
		t.Fatalf("length mismatch: got %d, want %d", len(output), n)
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %d, want %d", i, output[i], input[i])
		}
	}
}

// --- Cross-path compatibility test ---
// Verify fast-path marshal produces data that the reflect-path unmarshal can read,
// and vice versa.

func TestMarshalListFastPath_CrossPathCompat_Int32(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int32{100, 200, 300}

	// Fast-path marshal
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	// Fast-path unmarshal: round-trip is consistent.
	var fast []int32
	if err := unmarshalList(info, data, &fast); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fast, input) {
		t.Errorf("round-trip mismatch: got %v, want %v", fast, input)
	}

	// Reverse: emit via the reflect marshal path, then consume via the fast
	// path. We build a []any to force the reflect marshal.
	anyOut := make([]any, len(input))
	for i, v := range input {
		anyOut[i] = v
	}
	wireBytes, err := Marshal(info, anyOut)
	if err != nil {
		t.Fatal(err)
	}
	var fastReflect []int32
	if err := unmarshalList(info, wireBytes, &fastReflect); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fastReflect, input) {
		t.Errorf("reflect→fast round-trip mismatch: got %v, want %v", fastReflect, input)
	}
}

// --- listByteSize overflow test ---

func TestListByteSize_Overflow(t *testing.T) {
	_, err := listByteSize(math.MaxInt/2, 8)
	if err == nil {
		t.Error("expected overflow error, got nil")
	}
}

func TestListByteSize_Zero(t *testing.T) {
	size, err := listByteSize(0, 4)
	if err != nil {
		t.Fatal(err)
	}
	if size != 4 {
		t.Errorf("expected 4 (header only), got %d", size)
	}
}

// --- Unmarshal error cases ---

func TestUnmarshalListFastPath_Float32_TruncatedData(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	// Valid header saying 3 elements, but not enough data
	data := make([]byte, 10) // needs 4 + 3*8 = 28 bytes
	binary.BigEndian.PutUint32(data, 3)

	var output []float32
	err := unmarshalList(info, data, &output)
	if err == nil {
		t.Error("expected error for truncated data, got nil")
	}
}

func TestUnmarshalListFastPath_Int32_TruncatedHeader(t *testing.T) {
	info := listTypeInfo(TypeInt)
	data := make([]byte, 2) // needs at least 4 bytes for header

	var output []int32
	err := unmarshalList(info, data, &output)
	if err == nil {
		t.Error("expected error for truncated header, got nil")
	}
}

func TestUnmarshalListFastPath_NegativeCount(t *testing.T) {
	info := listTypeInfo(TypeInt)
	// Craft a payload with high bit set in count (0x80000000 = -2147483648 as int32)
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, 0x80000000)

	var output []int32
	err := unmarshalList(info, data, &output)
	if err == nil {
		t.Error("expected error for negative count, got nil")
	}
}

// --- Null element tests ---
// CQL lists can contain null elements (represented by -1 length prefix).
// The fast path should handle these by writing the zero value, matching the slow path.

func TestUnmarshalListFastPath_Int32_NullElement(t *testing.T) {
	info := listTypeInfo(TypeInt)
	// Wire format: count=3, elem0=1, elem1=null, elem2=3
	// [count=3] [len=4][1] [len=-1] [len=4][3]
	// Total = 4 + 8 + 4 + 8 = 24 bytes
	data := make([]byte, 24)
	binary.BigEndian.PutUint32(data[0:], 3)           // count
	binary.BigEndian.PutUint32(data[4:], 4)           // elem 0 length
	binary.BigEndian.PutUint32(data[8:], 1)           // elem 0 value
	binary.BigEndian.PutUint32(data[12:], 0xFFFFFFFF) // elem 1 length = -1 (null)
	binary.BigEndian.PutUint32(data[16:], 4)          // elem 2 length
	binary.BigEndian.PutUint32(data[20:], 3)          // elem 2 value

	var output []int32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	expected := []int32{1, 0, 3}
	if len(output) != len(expected) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(expected))
	}
	for i := range expected {
		if output[i] != expected[i] {
			t.Errorf("index %d: got %d, want %d", i, output[i], expected[i])
		}
	}
}

func TestUnmarshalListFastPath_Float32_NullElement(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	// Wire format: count=2, elem0=null, elem1=1.5
	data := make([]byte, 16)
	binary.BigEndian.PutUint32(data[0:], 2)                      // count
	binary.BigEndian.PutUint32(data[4:], 0xFFFFFFFF)             // elem 0 = null
	binary.BigEndian.PutUint32(data[8:], 4)                      // elem 1 length
	binary.BigEndian.PutUint32(data[12:], math.Float32bits(1.5)) // elem 1 value

	var output []float32
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != 2 {
		t.Fatalf("length mismatch: got %d, want 2", len(output))
	}
	if output[0] != 0 {
		t.Errorf("null element: got %v, want 0", output[0])
	}
	if output[1] != 1.5 {
		t.Errorf("normal element: got %v, want 1.5", output[1])
	}
}

func TestUnmarshalListFastPath_Int64_NullElement(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	// Wire format: count=2, elem0=100, elem1=null
	data := make([]byte, 20)
	binary.BigEndian.PutUint32(data[0:], 2)           // count
	binary.BigEndian.PutUint32(data[4:], 8)           // elem 0 length
	binary.BigEndian.PutUint64(data[8:], 100)         // elem 0 value
	binary.BigEndian.PutUint32(data[16:], 0xFFFFFFFF) // elem 1 = null

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != 2 || output[0] != 100 || output[1] != 0 {
		t.Errorf("got %v, want [100 0]", output)
	}
}

// --- TypeCounter test ---

func TestMarshalListFastPath_Counter_RoundTrip(t *testing.T) {
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeCounter},
	}
	input := []int64{10, 20, 30}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}

	var output []int64
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}

	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("index %d: got %d, want %d", i, output[i], input[i])
		}
	}
}

// --- Benchmarks ---

func BenchmarkMarshalListFastPathInt32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeInt)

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

func BenchmarkUnmarshalListFastPathInt32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeInt)

	for _, s := range sizes {
		input := make([]int32, s.n)
		for i := range input {
			input[i] = int32(i)
		}
		data, err := marshalList(info, input)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 4))
			var output []int32
			for i := 0; i < b.N; i++ {
				err := unmarshalList(info, data, &output)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListFastPathFloat32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeFloat)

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

func BenchmarkUnmarshalListFastPathFloat32(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeFloat)

	for _, s := range sizes {
		input := make([]float32, s.n)
		for i := range input {
			input[i] = float32(i) * 0.1
		}
		data, err := marshalList(info, input)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 4))
			var output []float32
			for i := 0; i < b.N; i++ {
				err := unmarshalList(info, data, &output)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListFastPathFloat64(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeDouble)

	for _, s := range sizes {
		input := make([]float64, s.n)
		for i := range input {
			input[i] = float64(i) * 0.1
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

func BenchmarkUnmarshalListFastPathFloat64(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeDouble)

	for _, s := range sizes {
		input := make([]float64, s.n)
		for i := range input {
			input[i] = float64(i) * 0.1
		}
		data, err := marshalList(info, input)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 8))
			var output []float64
			for i := 0; i < b.N; i++ {
				err := unmarshalList(info, data, &output)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListFastPathInt64(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeBigInt)

	for _, s := range sizes {
		input := make([]int64, s.n)
		for i := range input {
			input[i] = int64(i) * 1000000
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

func BenchmarkUnmarshalListFastPathInt64(b *testing.B) {
	sizes := []struct {
		n    int
		name string
	}{
		{10, "n_10"},
		{100, "n_100"},
		{1000, "n_1000"},
	}

	info := listTypeInfo(TypeBigInt)

	for _, s := range sizes {
		input := make([]int64, s.n)
		for i := range input {
			input[i] = int64(i) * 1000000
		}
		data, err := marshalList(info, input)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(s.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(s.n * 8))
			var output []int64
			for i := 0; i < b.N; i++ {
				err := unmarshalList(info, data, &output)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// --- Fix: oversized count guard ---
// A malformed count that exceeds (len(data)-4)/4 must be rejected before make().

func TestUnmarshalListFastPath_Float32_OversizedCount(t *testing.T) {
	info := listTypeInfo(TypeFloat)
	// 4-byte header claiming 1 element, no element bytes follow.
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, 1)
	var out []float32
	if err := unmarshalList(info, data, &out); err == nil {
		t.Error("expected error for oversized count, got nil")
	}
}

func TestUnmarshalListFastPath_Float64_OversizedCount(t *testing.T) {
	info := listTypeInfo(TypeDouble)
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, 1)
	var out []float64
	if err := unmarshalList(info, data, &out); err == nil {
		t.Error("expected error for oversized count, got nil")
	}
}

func TestUnmarshalListFastPath_Int32_OversizedCount(t *testing.T) {
	info := listTypeInfo(TypeInt)
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, 1)
	var out []int32
	if err := unmarshalList(info, data, &out); err == nil {
		t.Error("expected error for oversized count, got nil")
	}
}

func TestUnmarshalListFastPath_Int64_OversizedCount(t *testing.T) {
	info := listTypeInfo(TypeBigInt)
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, 1)
	var out []int64
	if err := unmarshalList(info, data, &out); err == nil {
		t.Error("expected error for oversized count, got nil")
	}
}

// --- Fix: TypeInt []int / *[]int fast path ---

func TestMarshalListFastPath_Int_RoundTrip(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int{0, 1, -1, math.MaxInt32, math.MinInt32, 42}

	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}
	var output []int
	if err := unmarshalList(info, data, &output); err != nil {
		t.Fatal(err)
	}
	if len(output) != len(input) {
		t.Fatalf("length mismatch: got %d, want %d", len(output), len(input))
	}
	for i := range input {
		if output[i] != input[i] {
			t.Errorf("[%d]: got %d, want %d", i, output[i], input[i])
		}
	}
}

func TestMarshalListFastPath_Int_WireCompatibility(t *testing.T) {
	// []int and []int32 must produce identical wire bytes for values in int32 range.
	info := listTypeInfo(TypeInt)
	d32, err := marshalList(info, []int32{0, 1, -1, math.MaxInt32, math.MinInt32})
	if err != nil {
		t.Fatal(err)
	}
	dInt, err := marshalList(info, []int{0, 1, -1, math.MaxInt32, math.MinInt32})
	if err != nil {
		t.Fatal(err)
	}
	if len(d32) != len(dInt) {
		t.Fatalf("wire length mismatch: int32=%d int=%d", len(d32), len(dInt))
	}
	for i := range d32 {
		if d32[i] != dInt[i] {
			t.Errorf("byte[%d]: int32=0x%02x int=0x%02x", i, d32[i], dInt[i])
		}
	}
}

func TestMarshalListFastPath_Int_OutOfRange(t *testing.T) {
	if math.MaxInt <= math.MaxInt32 {
		t.Skip("int is 32-bit on this platform; no int value is out of int32 range")
	}
	info := listTypeInfo(TypeInt)
	// Compute at runtime: int(math.MaxInt32)+1 is a compile-time constant
	// that doesn't fit in a 32-bit int, which would fail to build there.
	outOfRange := int64(math.MaxInt32) + 1
	_, err := marshalList(info, []int{int(outOfRange)})
	if err == nil || !strings.Contains(err.Error(), "failed to marshal int") || errors.Unwrap(err) == nil {
		t.Errorf("want the generic int range error with its cause, got %v", err)
	}
}

func TestMarshalListFastPath_Int_Nil(t *testing.T) {
	info := listTypeInfo(TypeInt)
	data, err := marshalList(info, []int(nil))
	if err != nil {
		t.Fatal(err)
	}
	if data != nil {
		t.Errorf("expected nil for nil slice, got %v", data)
	}
}

func TestUnmarshalListFastPath_Int_NilData(t *testing.T) {
	info := listTypeInfo(TypeInt)
	dst := []int{1, 2, 3}
	if err := unmarshalList(info, nil, &dst); err != nil {
		t.Fatal(err)
	}
	if dst != nil {
		t.Errorf("expected nil after nil data, got %v", dst)
	}
}

func TestUnmarshalListFastPath_Int_PreSizedDestination(t *testing.T) {
	info := listTypeInfo(TypeInt)
	input := []int{10, 20, 30}
	data, err := marshalList(info, input)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]int, 0, 10)
	if err := unmarshalList(info, data, &dst); err != nil {
		t.Fatal(err)
	}
	for i, v := range input {
		if dst[i] != v {
			t.Errorf("[%d]: got %d, want %d", i, dst[i], v)
		}
	}
}

func TestUnmarshalListFastPath_Int_NullElement(t *testing.T) {
	info := listTypeInfo(TypeInt)
	// [count=2] [len=4][7] [len=-1(null)]
	data := make([]byte, 4+8+4)
	binary.BigEndian.PutUint32(data[0:], 2)
	binary.BigEndian.PutUint32(data[4:], 4)
	binary.BigEndian.PutUint32(data[8:], 7)
	binary.BigEndian.PutUint32(data[12:], 0xFFFFFFFF)
	var dst []int
	if err := unmarshalList(info, data, &dst); err != nil {
		t.Fatal(err)
	}
	if len(dst) != 2 || dst[0] != 7 || dst[1] != 0 {
		t.Errorf("got %v, want [7 0]", dst)
	}
}

func TestMarshalListFastPath_Int_CrossPathCompat(t *testing.T) {
	// Fast-path marshal bytes must be consumable by the reflect slow path.
	info := listTypeInfo(TypeInt)
	fast, err := marshalList(info, []int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	var iface any
	if err := unmarshalList(info, fast, &iface); err != nil {
		t.Fatalf("reflect unmarshal of fast-path bytes: %v", err)
	}
}

func TestUnmarshalListFastPath_Int_EmptyElement(t *testing.T) {
	// A zero-length (non-null) element is Cassandra's legacy empty-value
	// convention; it decodes to zero like a null does, on both paths.
	info := listTypeInfo(TypeInt)
	// [count=2] [len=0] [len=4][7]
	data := make([]byte, 4+4+8)
	binary.BigEndian.PutUint32(data[0:], 2)
	binary.BigEndian.PutUint32(data[4:], 0)
	binary.BigEndian.PutUint32(data[8:], 4)
	binary.BigEndian.PutUint32(data[12:], 7)

	var dst []int
	if err := unmarshalList(info, data, &dst); err != nil {
		t.Fatalf("fast path rejected an empty element the generic path accepts: %v", err)
	}
	if len(dst) != 2 || dst[0] != 0 || dst[1] != 7 {
		t.Errorf("got %v, want [0 7]", dst)
	}

	// The generic path (forced via a named type) must agree.
	type namedIntsEmptyElem []int
	var gen namedIntsEmptyElem
	if err := unmarshalList(info, data, &gen); err != nil {
		t.Fatalf("generic path: %v", err)
	}
	if len(gen) != 2 || gen[0] != 0 || gen[1] != 7 {
		t.Errorf("generic path got %v, want [0 7]", gen)
	}
}

// A frame that claims more elements than it carries must return an error, not
// panic: the shared string buffer is sized from the claimed count.
func TestUnmarshalListFastPath_String_InflatedCountReturnsError(t *testing.T) {
	info := listTypeInfo(TypeVarchar)
	data, err := marshalList(info, []string{"hello", "x"})
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(data[0:], 3) // header says three, two are present

	var out []string
	if err := unmarshalList(info, data, &out); err == nil {
		t.Fatalf("expected an error, got %v", out)
	}
}
