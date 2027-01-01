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
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// --- Helper constructors for vector type info ---

func makeFastVectorType(subType Type, dim int) VectorType {
	return VectorType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeCustom},
		SubType:    NativeType{proto: protoVersion4, typ: subType},
		Dimensions: dim,
	}
}

// Float32/float64 fast-path coverage (round-trip, special values, dimension
// mismatch, nil handling, slice reuse) lives in marshal_vector_test.go —
// those fast paths predate this file and are exercised there.

// --- marshalVectorInt32 / unmarshalVectorInt32 ---

func TestMarshalVectorInt32_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeInt, 4)
	vec := []int32{-2147483648, -1, 0, 2147483647}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 16 {
		t.Fatalf("expected 16 bytes, got %d", len(data))
	}

	var result []int32
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorInt32_WireFormat(t *testing.T) {
	info := makeFastVectorType(TypeInt, 2)
	vec := []int32{1, 256}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	// Verify big-endian encoding
	if binary.BigEndian.Uint32(data[0:]) != 1 {
		t.Fatalf("expected 1 at offset 0, got %d", binary.BigEndian.Uint32(data[0:]))
	}
	if binary.BigEndian.Uint32(data[4:]) != 256 {
		t.Fatalf("expected 256 at offset 4, got %d", binary.BigEndian.Uint32(data[4:]))
	}
}

// --- marshalVectorInt / unmarshalVectorInt ---
//
// TypeInt vectors have two valid Go destinations: []int32 (tested above) and
// []int (VectorType.NewWithError's default destination for TypeInt, see
// TestVectorTypeNewWithError_Int) — without this fast path, the driver's own
// default scan destination for vector<int> would always fall back to reflect.

func TestMarshalVectorInt_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeInt, 4)
	vec := []int{math.MinInt32, -1, 0, math.MaxInt32}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 16 {
		t.Fatalf("expected 16 bytes, got %d", len(data))
	}

	var result []int
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorInt_WireFormat(t *testing.T) {
	info := makeFastVectorType(TypeInt, 2)
	vec := []int{1, 256}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	if binary.BigEndian.Uint32(data[0:]) != 1 {
		t.Fatalf("expected 1 at offset 0, got %d", binary.BigEndian.Uint32(data[0:]))
	}
	if binary.BigEndian.Uint32(data[4:]) != 256 {
		t.Fatalf("expected 256 at offset 4, got %d", binary.BigEndian.Uint32(data[4:]))
	}
}

func TestMarshalVectorInt_OutOfInt32Range(t *testing.T) {
	// On a 32-bit platform an []int cannot hold a value outside int32 range,
	// so the scenario cannot be constructed; the non-constant conversion also
	// keeps this file compiling there (a constant would overflow at build).
	if strconv.IntSize == 32 {
		t.Skip("[]int cannot exceed int32 range on 32-bit platforms")
	}
	over := int64(math.MaxInt32) + 1
	info := makeFastVectorType(TypeInt, 1)
	vec := []int{int(over)}

	_, err := marshalVector(info, vec)
	if err == nil || !strings.Contains(err.Error(), "failed to marshal int") || errors.Unwrap(err) == nil {
		t.Fatalf("want the generic int range error with its cause, got %v", err)
	}
}

func TestUnmarshalVectorInt_PreSizedDestination(t *testing.T) {
	info := makeFastVectorType(TypeInt, 3)
	data := make([]byte, 12)
	binary.BigEndian.PutUint32(data[0:], 1)
	binary.BigEndian.PutUint32(data[4:], 2)
	binary.BigEndian.PutUint32(data[8:], 3)

	result := make([]int, 0, 10)
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if !reflect.DeepEqual(result, []int{1, 2, 3}) {
		t.Fatalf("got %v, want [1 2 3]", result)
	}
}

// TestVectorTypeNewWithError_Int_RoundTrip closes the loop that
// TestVectorTypeNewWithError_Int only half-covers: not only does
// NewWithError() hand back a *[]int for a TypeInt vector, that destination
// must actually be usable by unmarshalVector's fast path rather than silently
// falling through to reflection.
func TestVectorTypeNewWithError_Int_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeInt, 2)
	dst, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	ptr, ok := dst.(*[]int)
	if !ok {
		t.Fatalf("expected *[]int, got %T", dst)
	}

	data, err := marshalVector(info, []int{7, 9})
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if err := unmarshalVector(info, data, ptr); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if !reflect.DeepEqual(*ptr, []int{7, 9}) {
		t.Fatalf("got %v, want [7 9]", *ptr)
	}
}

// --- marshalVectorInt64 / unmarshalVectorInt64 ---

func TestMarshalVectorInt64_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeBigInt, 3)
	vec := []int64{-9223372036854775808, 0, 9223372036854775807}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 24 {
		t.Fatalf("expected 24 bytes, got %d", len(data))
	}

	var result []int64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorInt64_Timestamp(t *testing.T) {
	// TypeTimestamp also maps to int64 on the wire (millis since epoch)
	info := makeFastVectorType(TypeTimestamp, 2)
	vec := []int64{1609459200000, 1640995200000} // 2021-01-01, 2022-01-01 in millis

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	var result []int64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorCounter_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 3)
	vec := []int64{-9223372036854775808, 0, 9223372036854775807}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 27 {
		t.Fatalf("expected 27 bytes, got %d", len(data))
	}

	var result []int64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorCounter_WireFormat(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 2)
	vec := []int64{1, 256}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	if len(data) != 18 {
		t.Fatalf("expected 18 bytes, got %d", len(data))
	}
	if data[0] != 8 {
		t.Fatalf("expected first length prefix 8, got %d", data[0])
	}
	if binary.BigEndian.Uint64(data[1:9]) != 1 {
		t.Fatalf("expected first value 1, got %d", binary.BigEndian.Uint64(data[1:9]))
	}
	if data[9] != 8 {
		t.Fatalf("expected second length prefix 8, got %d", data[9])
	}
	if binary.BigEndian.Uint64(data[10:18]) != 256 {
		t.Fatalf("expected second value 256, got %d", binary.BigEndian.Uint64(data[10:18]))
	}

	var result []int64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if len(result) != 2 || result[0] != 1 || result[1] != 256 {
		t.Fatalf("unexpected round-trip result: %v", result)
	}
}

func TestUnmarshalVectorCounter_WrongElementLength(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 1)
	// Length prefix says 7 bytes, followed by 8: only the element-length check,
	// not the dimension bound or an EOF, can reject it.
	data := []byte{7, 0, 0, 0, 0, 0, 0, 0, 1}

	var result []int64
	err := unmarshalVector(info, data, &result)
	if err == nil || !strings.Contains(err.Error(), "8-byte counter element, got 7 bytes") {
		t.Fatalf("want a wrong-element-length error, got %v (result %v)", err, result)
	}
}

// An empty element decodes to 0, matching counter.DecInt64 on the generic path.
func TestUnmarshalVectorCounter_EmptyElement(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 2)
	data := []byte{0, 8, 0, 0, 0, 0, 0, 0, 0, 5}
	var result []int64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if len(result) != 2 || result[0] != 0 || result[1] != 5 {
		t.Fatalf("unexpected result: %v", result)
	}
}

func TestUnmarshalVectorCounter_NilData(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 3)
	var result []int64
	if err := unmarshalVector(info, nil, &result); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != nil {
		t.Fatalf("expected nil result, got %v", result)
	}
}

func TestUnmarshalVectorCounter_PreSizedDestination(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 2)
	data := make([]byte, 18)
	data[0] = 8
	binary.BigEndian.PutUint64(data[1:9], 1)
	data[9] = 8
	binary.BigEndian.PutUint64(data[10:18], 2)

	result := make([]int64, 0, 10)
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if len(result) != 2 || result[0] != 1 || result[1] != 2 {
		t.Fatalf("unexpected result: %v", result)
	}
}

// --- marshalVectorUUID / unmarshalVectorUUID ---

func TestMarshalVectorUUID_RoundTrip(t *testing.T) {
	info := makeFastVectorType(TypeUUID, 3)
	vec := []UUID{
		{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10},
		{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20},
		{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8, 0xf7, 0xf6, 0xf5, 0xf4, 0xf3, 0xf2, 0xf1, 0xf0},
	}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 48 {
		t.Fatalf("expected 48 bytes, got %d", len(data))
	}

	var result []UUID
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

func TestMarshalVectorUUID_TimeUUID(t *testing.T) {
	info := makeFastVectorType(TypeTimeUUID, 2)
	vec := []UUID{
		TimeUUID(),
		TimeUUID(),
	}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	var result []UUID
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	for i := range vec {
		if result[i] != vec[i] {
			t.Fatalf("result[%d] = %v, want %v", i, result[i], vec[i])
		}
	}
}

// --- Fast path vs slow path consistency ---

func TestVectorFastPath_ConsistentWithReflectPath(t *testing.T) {
	// Ensure fast path produces identical wire format to reflect path.
	// We use []float32 (fast path) and compare to reflect-based marshal
	// that would be used for a non-matching type.
	info := makeFastVectorType(TypeFloat, 3)
	vec := []float32{1.0, 2.0, 3.0}

	// Fast path result
	fastData, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("fast path marshal error: %v", err)
	}

	// An array is not a []float32, so it takes the reflect path.
	reflectData, err := marshalVector(info, [3]float32{1.0, 2.0, 3.0})
	if err != nil {
		t.Fatalf("reflect path marshal error: %v", err)
	}

	// Manually construct expected wire format
	expected := make([]byte, 12)
	binary.BigEndian.PutUint32(expected[0:], math.Float32bits(1.0))
	binary.BigEndian.PutUint32(expected[4:], math.Float32bits(2.0))
	binary.BigEndian.PutUint32(expected[8:], math.Float32bits(3.0))

	if !bytes.Equal(fastData, expected) || !bytes.Equal(reflectData, expected) {
		t.Fatalf("fast % x, reflect % x, want % x", fastData, reflectData, expected)
	}
}

// --- VectorType.NewWithError() ---

func TestVectorTypeNewWithError_Float32(t *testing.T) {
	info := makeFastVectorType(TypeFloat, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]float32); !ok {
		t.Fatalf("expected *[]float32, got %T", v)
	}
}

func TestVectorTypeNewWithError_Float64(t *testing.T) {
	info := makeFastVectorType(TypeDouble, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]float64); !ok {
		t.Fatalf("expected *[]float64, got %T", v)
	}
}

func TestVectorTypeNewWithError_Int(t *testing.T) {
	info := makeFastVectorType(TypeInt, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]int); !ok {
		t.Fatalf("expected *[]int, got %T", v)
	}
}

func TestVectorTypeNewWithError_BigInt(t *testing.T) {
	info := makeFastVectorType(TypeBigInt, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]int64); !ok {
		t.Fatalf("expected *[]int64, got %T", v)
	}
}

func TestVectorTypeNewWithError_UUID(t *testing.T) {
	info := makeFastVectorType(TypeUUID, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]UUID); !ok {
		t.Fatalf("expected *[]UUID, got %T", v)
	}
}

func TestVectorTypeNewWithError_Text(t *testing.T) {
	info := makeFastVectorType(TypeText, 3)
	v, err := info.NewWithError()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := v.(*[]string); !ok {
		t.Fatalf("expected *[]string, got %T", v)
	}
}

// --- vectorByteSize overflow ---

func TestVectorByteSize_Overflow(t *testing.T) {
	// Should fail for very large dimensions
	_, err := vectorByteSize(math.MaxInt32, 4)
	if err == nil {
		t.Fatal("expected overflow error")
	}
}

func TestVectorByteSize_Normal(t *testing.T) {
	size, err := vectorByteSize(1536, 4)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if size != 6144 {
		t.Fatalf("expected 6144, got %d", size)
	}
}

func TestVectorByteSize_Zero(t *testing.T) {
	size, err := vectorByteSize(0, 4)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if size != 0 {
		t.Fatalf("expected 0, got %d", size)
	}
}

// --- Zero-dimension fast path ---

func TestVectorFastPath_ZeroDimFloat32(t *testing.T) {
	info := makeFastVectorType(TypeFloat, 0)

	// Marshal: empty float32 slice with 0 dimensions should work
	vec := []float32{}
	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 0 {
		t.Fatalf("expected 0 bytes, got %d", len(data))
	}

	// Unmarshal: empty data into float32 slice
	var result []float32
	if err := unmarshalVector(info, []byte{}, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil empty slice")
	}
	if len(result) != 0 {
		t.Fatalf("expected len 0, got %d", len(result))
	}
}

func TestVectorFastPath_ZeroDimFloat64(t *testing.T) {
	info := makeFastVectorType(TypeDouble, 0)
	var result []float64
	if err := unmarshalVector(info, []byte{}, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil empty slice")
	}
}

func TestVectorFastPath_ZeroDimUUID(t *testing.T) {
	info := makeFastVectorType(TypeUUID, 0)
	var result []UUID
	if err := unmarshalVector(info, []byte{}, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil empty slice")
	}
}

func TestVectorFastPath_ZeroDimCounter(t *testing.T) {
	info := makeFastVectorType(TypeCounter, 0)

	vec := []int64{}
	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 0 {
		t.Fatalf("expected 0 bytes, got %d", len(data))
	}

	var result []int64
	if err := unmarshalVector(info, []byte{}, &result); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil empty slice")
	}
	if len(result) != 0 {
		t.Fatalf("expected len 0, got %d", len(result))
	}
}

// --- Non-matching types fall through to reflect path ---

func TestVectorFastPath_FallsThrough(t *testing.T) {
	// Passing []int (not []int32) for TypeInt should fall through to
	// reflect path and still work via Marshal/Unmarshal
	info := makeFastVectorType(TypeFloat, 3)
	type myFloat float32
	vec := []myFloat{1.0, 2.0, 3.0}

	// Should fall through to reflect path (no fast path for custom types)
	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}
	if len(data) != 12 {
		t.Fatalf("expected 12 bytes, got %d", len(data))
	}
}

// --- Benchmarks for all fast-path types ---

func BenchmarkMarshalVectorFloat64(b *testing.B) {
	dims := []int{128, 768, 1536}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeDouble, dim)
			vec := make([]float64, dim)
			for i := range vec {
				vec[i] = float64(i) * 0.01
			}
			b.SetBytes(int64(dim * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := marshalVector(info, vec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmarshalVectorFloat64(b *testing.B) {
	dims := []int{128, 768, 1536}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeDouble, dim)
			data := make([]byte, dim*8)
			for i := 0; i < dim; i++ {
				binary.BigEndian.PutUint64(data[i*8:], math.Float64bits(float64(i)*0.01))
			}
			var result []float64
			b.SetBytes(int64(dim * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unmarshalVector(info, data, &result); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalVectorInt32(b *testing.B) {
	dims := []int{128, 768, 1536}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeInt, dim)
			vec := make([]int32, dim)
			for i := range vec {
				vec[i] = int32(i)
			}
			b.SetBytes(int64(dim * 4))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := marshalVector(info, vec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmarshalVectorInt32(b *testing.B) {
	dims := []int{128, 768, 1536}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeInt, dim)
			data := make([]byte, dim*4)
			for i := 0; i < dim; i++ {
				binary.BigEndian.PutUint32(data[i*4:], uint32(i))
			}
			var result []int32
			b.SetBytes(int64(dim * 4))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unmarshalVector(info, data, &result); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalVectorUUID(b *testing.B) {
	dims := []int{128, 768}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeUUID, dim)
			vec := make([]UUID, dim)
			for i := range vec {
				vec[i] = TimeUUID()
			}
			b.SetBytes(int64(dim * 16))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := marshalVector(info, vec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmarshalVectorUUID(b *testing.B) {
	dims := []int{128, 768}
	for _, dim := range dims {
		b.Run(dimStr(dim), func(b *testing.B) {
			b.ReportAllocs()
			info := makeFastVectorType(TypeUUID, dim)
			data := make([]byte, dim*16)
			for i := 0; i < dim; i++ {
				u := TimeUUID()
				copy(data[i*16:], u[:])
			}
			var result []UUID
			b.SetBytes(int64(dim * 16))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unmarshalVector(info, data, &result); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func dimStr(dim int) string {
	switch dim {
	case 128:
		return "dim_128"
	case 384:
		return "dim_384"
	case 768:
		return "dim_768"
	case 1536:
		return "dim_1536"
	default:
		return "dim_other"
	}
}

// TestUnmarshalVectorTrailingBytesRejected pins the fast paths' deliberate
// strictness: a fixed-width vector payload with trailing bytes is rejected,
// where the generic reflect path derives the element size as len(data)/dim
// and silently ignores the excess. Trailing bytes mean a corrupt or misframed
// value; see the convention note above unmarshalVectorFloat32.
func TestUnmarshalVectorTrailingBytesRejected(t *testing.T) {
	info := makeFastVectorType(TypeFloat, 2)
	data := make([]byte, 9) // 2 float32s = 8 bytes, plus one trailing byte
	binary.BigEndian.PutUint32(data[0:], math.Float32bits(1.0))
	binary.BigEndian.PutUint32(data[4:], math.Float32bits(2.0))

	var dst []float32
	if err := unmarshalVector(info, data, &dst); err == nil {
		t.Fatal("expected the fast path to reject 9 bytes for vector<float,2>")
	}
}

func TestVectorTypeNewWithErrorNilSubType(t *testing.T) {
	if _, err := (VectorType{Dimensions: 3}).NewWithError(); err == nil {
		t.Fatal("expected an error for a vector type with no subtype")
	}
}

// A hand-built vector type may leave SubType nil: every entry point must
// return an error, not panic, and null must still round-trip.
func TestVectorNilSubTypeReturnsError(t *testing.T) {
	top := VectorType{NativeType: NativeType{proto: protoVersion4, typ: TypeCustom}, Dimensions: 3}
	nested := VectorType{NativeType: top.NativeType, SubType: VectorType{NativeType: top.NativeType, Dimensions: 2}, Dimensions: 3}
	data := make([]byte, 24)
	for _, value := range []any{[]float32{1, 2, 3}, []int32{1, 2, 3}, []string{"a", "b", "c"}} {
		if _, err := Marshal(top, value); err == nil {
			t.Errorf("Marshal(%T) with no element type: expected an error", value)
		}
	}
	if _, err := Marshal(nested, [][]float32{{1, 2}, {3, 4}, {5, 6}}); err == nil {
		t.Error("Marshal of a nested vector with no element type: expected an error")
	}
	for _, dst := range []any{new([]float32), new([]int32), new([]string), new(any)} {
		if err := Unmarshal(top, data, dst); err == nil {
			t.Errorf("Unmarshal into %T with no element type: expected an error", dst)
		}
	}
	if err := Unmarshal(nested, data, new([][]float32)); err == nil {
		t.Error("Unmarshal of a nested vector with no element type: expected an error")
	}
	if b, err := Marshal(top, nil); err != nil || b != nil {
		t.Errorf("Marshal(nil) = %v, %v; want nil, nil", b, err)
	}
	if err := Unmarshal(top, nil, new([]float32)); err != nil {
		t.Errorf("Unmarshal(null) = %v; want nil", err)
	}
	if z := top.Zero(); z != nil {
		t.Errorf("Zero() = %v; want nil", z)
	}
	if _, err := goType(top); err == nil {
		t.Error("goType: expected an error for a vector with no element type")
	}
}

// Named slice types skip the concrete-type fast paths and take the generic encoder.
type (
	genericInt32s []int32
	genericInts   []int
	genericInt64s []int64
	genericUUIDs  []UUID
)

// The fast paths must produce the generic path's bytes, in big-endian wire order,
// decode them to the same values, and reject a trailing byte.
func TestVectorFastPathMatchesGenericPath(t *testing.T) {
	be32 := func(vs ...int32) []byte {
		var b []byte
		for _, v := range vs {
			b = binary.BigEndian.AppendUint32(b, uint32(v))
		}
		return b
	}
	be64 := func(vs ...int64) []byte {
		var b []byte
		for _, v := range vs {
			b = binary.BigEndian.AppendUint64(b, uint64(v))
		}
		return b
	}
	u1 := UUID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	u2 := UUID{0xf0, 0xe1, 0xd2, 0xc3, 0xb4, 0xa5, 0x96, 0x87, 0x78, 0x69, 0x5a, 0x4b, 0x3c, 0x2d, 0x1e, 0x0f}
	for _, tc := range []struct {
		name          string
		typ           Type
		fast, generic any
		want          []byte
	}{
		{"int32", TypeInt, []int32{1, -2}, genericInt32s{1, -2}, be32(1, -2)},
		{"int", TypeInt, []int{1, -2}, genericInts{1, -2}, be32(1, -2)},
		{"bigint", TypeBigInt, []int64{1, -2}, genericInt64s{1, -2}, be64(1, -2)},
		{"timestamp", TypeTimestamp, []int64{1609459200000, -1}, genericInt64s{1609459200000, -1}, be64(1609459200000, -1)},
		{"uuid", TypeUUID, []UUID{u1, u2}, genericUUIDs{u1, u2}, append(u1.Bytes(), u2.Bytes()...)},
		{"timeuuid", TypeTimeUUID, []UUID{u1, u2}, genericUUIDs{u1, u2}, append(u1.Bytes(), u2.Bytes()...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := makeFastVectorType(tc.typ, 2)
			fast, err := marshalVector(info, tc.fast)
			if err != nil {
				t.Fatal(err)
			}
			generic, err := marshalVector(info, tc.generic)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(fast, tc.want) || !bytes.Equal(generic, tc.want) {
				t.Fatalf("fast %x, generic %x, want %x", fast, generic, tc.want)
			}

			fastOut := reflect.New(reflect.TypeOf(tc.fast))
			genericOut := reflect.New(reflect.TypeOf(tc.generic))
			if err := unmarshalVector(info, tc.want, fastOut.Interface()); err != nil {
				t.Fatal(err)
			}
			if err := unmarshalVector(info, tc.want, genericOut.Interface()); err != nil {
				t.Fatal(err)
			}
			if got := fastOut.Elem().Interface(); !reflect.DeepEqual(got, tc.fast) ||
				!reflect.DeepEqual(genericOut.Elem().Convert(reflect.TypeOf(tc.fast)).Interface(), tc.fast) {
				t.Fatalf("decoded fast %v, generic %v, want %v", got, genericOut.Elem().Interface(), tc.fast)
			}

			// Stricter than the generic path, which ignores bytes past the last element.
			trailing := append(bytes.Clone(tc.want), 0)
			if err := unmarshalVector(info, trailing, reflect.New(reflect.TypeOf(tc.fast)).Interface()); err == nil {
				t.Fatal("the fast path must reject a trailing byte")
			}
		})
	}
}

// Nested vectors behave as on master: NewWithError (MapScan, RowData) rejects
// them, and Zero (Scan into an interface) resolves one only from the inner
// type's custom string, which a parsed type lacks and a hand-built one may carry.
func TestVectorTypeNewWithErrorNestedVector(t *testing.T) {
	p := apacheCassandraTypePrefix
	inner := p + "VectorType(" + p + "FloatType, 2)"
	outer := p + "VectorType(" + inner + ", 2)"
	parsed, ok := getCassandraLongType(outer, protoVersion4, nopLogger{}).(VectorType)
	if !ok {
		t.Fatal("parsed type is not a VectorType")
	}
	withCustom := VectorType{
		NativeType: NewCustomType(protoVersion4, TypeCustom, outer),
		SubType: VectorType{
			NativeType: NewCustomType(protoVersion4, TypeCustom, inner),
			SubType:    NewNativeType(protoVersion4, TypeFloat),
			Dimensions: 2,
		},
		Dimensions: 2,
	}
	noCustom := withCustom
	noCustom.SubType = VectorType{NativeType: NewNativeType(protoVersion4, TypeCustom), SubType: NewNativeType(protoVersion4, TypeFloat), Dimensions: 2}
	data := []byte{0x3f, 0x80, 0, 0, 0x40, 0, 0, 0, 0x40, 0x40, 0, 0, 0x40, 0x80, 0, 0} // 1, 2, 3, 4

	for name, info := range map[string]VectorType{"parsed": parsed, "hand-built": withCustom, "hand-built without custom": noCustom} {
		if v, err := info.NewWithError(); err == nil {
			t.Errorf("%s: NewWithError = %T, want an error", name, v)
		}
	}
	for name, info := range map[string]VectorType{"parsed": parsed, "hand-built without custom": noCustom} {
		var dst any
		if z := info.Zero(); z != nil {
			t.Errorf("%s: Zero = %T, want nil", name, z)
		}
		if err := Unmarshal(info, data, &dst); err == nil {
			t.Errorf("%s: Unmarshal into *any = %#v, want an error", name, dst)
		}
	}
	var dst any
	if err := Unmarshal(withCustom, data, &dst); err != nil {
		t.Fatalf("hand-built: Unmarshal into *any: %v", err)
	}
	if got, ok := dst.([]*[]float32); !ok || len(got) != 2 || !reflect.DeepEqual(*got[1], []float32{3, 4}) {
		t.Fatalf("hand-built: decoded %#v into *any, want 2 x []float32", dst)
	}
}
