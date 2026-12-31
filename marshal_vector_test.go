//go:build unit
// +build unit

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
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// makeDoubleVectorType creates a VectorType for vector<double> with the given dimension.
func makeDoubleVectorType(dim int) VectorType {
	return VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + apacheCassandraTypePrefix + "DoubleType, " + strconv.Itoa(dim) + ")",
		},
		SubType:    NativeType{proto: protoVersion4, typ: TypeDouble},
		Dimensions: dim,
	}
}

// makeFloat32VectorType creates a VectorType for vector<float> with the given dimension.
func makeFloat32VectorType(dim int) VectorType {
	return VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + apacheCassandraTypePrefix + "FloatType, " + strconv.Itoa(dim) + ")",
		},
		SubType:    NativeType{proto: protoVersion4, typ: TypeFloat},
		Dimensions: dim,
	}
}

func TestMarshalVectorFloat64_RoundTrip(t *testing.T) {
	dim := 5
	info := makeDoubleVectorType(dim)
	vec := []float64{1.1, 2.2, 3.3, 4.4, 5.5}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshalVector: %v", err)
	}
	if len(data) != dim*8 {
		t.Fatalf("expected %d bytes, got %d", dim*8, len(data))
	}

	var result []float64
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshalVector: %v", err)
	}
	if !reflect.DeepEqual(vec, result) {
		t.Errorf("round-trip mismatch: got %v, want %v", result, vec)
	}
}

func TestMarshalVectorFloat32_RoundTrip(t *testing.T) {
	dim := 5
	info := makeFloat32VectorType(dim)
	vec := []float32{1.1, 2.2, 3.3, 4.4, 5.5}

	data, err := marshalVector(info, vec)
	if err != nil {
		t.Fatalf("marshalVector: %v", err)
	}
	if len(data) != dim*4 {
		t.Fatalf("expected %d bytes, got %d", dim*4, len(data))
	}

	var result []float32
	if err := unmarshalVector(info, data, &result); err != nil {
		t.Fatalf("unmarshalVector: %v", err)
	}
	if !reflect.DeepEqual(vec, result) {
		t.Errorf("round-trip mismatch: got %v, want %v", result, vec)
	}
}

// TestVectorFloat_ByteCompatibility verifies that the fast path produces
// identical bytes to what the generic reflect-based path would produce.
func TestVectorFloat_ByteCompatibility(t *testing.T) {
	t.Run("float64", func(t *testing.T) {
		dim := 3
		vec := []float64{-1.5, 0, 42.125}
		// Build expected bytes manually using the same encoding the generic path uses.
		expected := make([]byte, dim*8)
		for i, v := range vec {
			binary.BigEndian.PutUint64(expected[i*8:], math.Float64bits(v))
		}

		info := makeDoubleVectorType(dim)
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		if !reflect.DeepEqual(data, expected) {
			t.Errorf("byte mismatch:\n  got:  %x\n  want: %x", data, expected)
		}
	})
	t.Run("float32", func(t *testing.T) {
		dim := 3
		vec := []float32{-1.5, 0, 42.125}
		expected := make([]byte, dim*4)
		for i, v := range vec {
			binary.BigEndian.PutUint32(expected[i*4:], math.Float32bits(v))
		}

		info := makeFloat32VectorType(dim)
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		if !reflect.DeepEqual(data, expected) {
			t.Errorf("byte mismatch:\n  got:  %x\n  want: %x", data, expected)
		}
	})
}

func TestVectorFloat_SliceReuse(t *testing.T) {
	t.Run("float64", func(t *testing.T) {
		dim := 4
		info := makeDoubleVectorType(dim)
		data := make([]byte, dim*8)
		for i := 0; i < dim; i++ {
			binary.BigEndian.PutUint64(data[i*8:], math.Float64bits(float64(i)))
		}

		// First unmarshal allocates.
		var result []float64
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector (first): %v", err)
		}
		if len(result) != dim {
			t.Fatalf("expected len %d, got %d", dim, len(result))
		}

		// Save the underlying array pointer.
		ptr := &result[0]

		// Second unmarshal should reuse the same backing array.
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector (second): %v", err)
		}
		if &result[0] != ptr {
			t.Error("expected slice reuse, but a new backing array was allocated")
		}
	})
	t.Run("float32", func(t *testing.T) {
		dim := 4
		info := makeFloat32VectorType(dim)
		data := make([]byte, dim*4)
		for i := 0; i < dim; i++ {
			binary.BigEndian.PutUint32(data[i*4:], math.Float32bits(float32(i)))
		}

		var result []float32
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector (first): %v", err)
		}
		ptr := &result[0]

		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector (second): %v", err)
		}
		if &result[0] != ptr {
			t.Error("expected slice reuse, but a new backing array was allocated")
		}
	})
	t.Run("float64_excess_cap", func(t *testing.T) {
		dim := 4
		info := makeDoubleVectorType(dim)
		data := make([]byte, dim*8)
		for i := 0; i < dim; i++ {
			binary.BigEndian.PutUint64(data[i*8:], math.Float64bits(float64(i)+0.5))
		}

		// Pre-allocate with excess capacity.
		result := make([]float64, 0, dim+10)
		ptr := &result[:1][0] // get pointer to backing array
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != dim {
			t.Fatalf("expected len %d, got %d", dim, len(result))
		}
		if &result[0] != ptr {
			t.Error("expected reuse of pre-allocated backing array with excess capacity")
		}
	})
	t.Run("float32_excess_cap", func(t *testing.T) {
		dim := 4
		info := makeFloat32VectorType(dim)
		data := make([]byte, dim*4)
		for i := 0; i < dim; i++ {
			binary.BigEndian.PutUint32(data[i*4:], math.Float32bits(float32(i)+0.5))
		}

		result := make([]float32, 0, dim+10)
		ptr := &result[:1][0]
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != dim {
			t.Fatalf("expected len %d, got %d", dim, len(result))
		}
		if &result[0] != ptr {
			t.Error("expected reuse of pre-allocated backing array with excess capacity")
		}
	})
}

func TestVectorFloat_NilData(t *testing.T) {
	t.Run("float64_nil_data_nil_dst", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		var result []float64
		if err := unmarshalVector(info, nil, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if result != nil {
			t.Errorf("expected nil result, got %v", result)
		}
	})
	t.Run("float64_nil_data_non_nil_dst", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		result := []float64{1, 2, 3}
		if err := unmarshalVector(info, nil, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if result != nil {
			t.Errorf("expected nil result after nil data, got %v", result)
		}
	})
	t.Run("float32_nil_data_nil_dst", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		var result []float32
		if err := unmarshalVector(info, nil, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if result != nil {
			t.Errorf("expected nil result, got %v", result)
		}
	})
	t.Run("float32_nil_data_non_nil_dst", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		result := []float32{1, 2, 3}
		if err := unmarshalVector(info, nil, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if result != nil {
			t.Errorf("expected nil result after nil data, got %v", result)
		}
	})
}

func TestVectorFloat_NilSliceMarshal(t *testing.T) {
	t.Run("float64_nil_slice", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		var vec []float64
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for nil slice, got %v", data)
		}
	})
	t.Run("float32_nil_slice", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		var vec []float32
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for nil slice, got %v", data)
		}
	})
	t.Run("float64_nil_ptr", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		var ptr *[]float64
		// Nil pointer handling is Marshal()'s responsibility, not marshalVector's.
		data, err := Marshal(info, ptr)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for nil ptr, got %v", data)
		}
	})
	t.Run("float32_nil_ptr", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		var ptr *[]float32
		data, err := Marshal(info, ptr)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for nil ptr, got %v", data)
		}
	})
	t.Run("float64_non_nil_ptr_nil_slice", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		var s []float64 // nil slice
		// Non-nil pointer to nil slice — Marshal() dereferences, marshalVector sees nil slice.
		data, err := Marshal(info, &s)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for non-nil ptr to nil slice, got %v", data)
		}
	})
	t.Run("float32_non_nil_ptr_nil_slice", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		var s []float32 // nil slice
		data, err := Marshal(info, &s)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for non-nil ptr to nil slice, got %v", data)
		}
	})
}

func TestVectorFloat_DimensionMismatch(t *testing.T) {
	t.Run("float64_marshal", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		vec := []float64{1, 2} // wrong dimension
		_, err := marshalVector(info, vec)
		if err == nil {
			t.Fatal("expected error for dimension mismatch, got nil")
		}
	})
	t.Run("float32_marshal", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		vec := []float32{1, 2} // wrong dimension
		_, err := marshalVector(info, vec)
		if err == nil {
			t.Fatal("expected error for dimension mismatch, got nil")
		}
	})
	t.Run("float64_unmarshal_wrong_data_len", func(t *testing.T) {
		info := makeDoubleVectorType(3)
		data := make([]byte, 10) // not divisible by 8*3=24
		var result []float64
		err := unmarshalVector(info, data, &result)
		if err == nil {
			t.Fatal("expected error for wrong data length, got nil")
		}
	})
	t.Run("float32_unmarshal_wrong_data_len", func(t *testing.T) {
		info := makeFloat32VectorType(3)
		data := make([]byte, 10) // not 4*3=12
		var result []float32
		err := unmarshalVector(info, data, &result)
		if err == nil {
			t.Fatal("expected error for wrong data length, got nil")
		}
	})
}

func TestVectorFloat_EmptyVector(t *testing.T) {
	t.Run("float64_dim0", func(t *testing.T) {
		info := makeDoubleVectorType(0)
		vec := []float64{}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		// A 0-dimension vector must marshal to CQL null (nil), matching the
		// generic reflect path; the float fast path must not produce a non-nil
		// zero-length slice here.
		if data != nil {
			t.Errorf("expected nil data for 0-dim vector, got %d bytes (% x)", len(data), data)
		}

		var result []float64
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty result, got len %d", len(result))
		}
	})
	t.Run("float32_dim0", func(t *testing.T) {
		info := makeFloat32VectorType(0)
		vec := []float32{}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}
		if data != nil {
			t.Errorf("expected nil data for 0-dim vector, got %d bytes (% x)", len(data), data)
		}

		var result []float32
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != 0 {
			t.Errorf("expected empty result, got len %d", len(result))
		}
	})
}

func TestVectorFloat_PointerToSlice(t *testing.T) {
	t.Run("float64_ptr_marshal", func(t *testing.T) {
		info := makeDoubleVectorType(2)
		vec := []float64{1.5, 2.5}
		// Marshal() dereferences the pointer, then marshalVector hits the []float64 fast path.
		data, err := Marshal(info, &vec)
		if err != nil {
			t.Fatalf("Marshal with *[]float64: %v", err)
		}

		// Verify the data is correct by unmarshaling.
		var result []float64
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if !reflect.DeepEqual(vec, result) {
			t.Errorf("round-trip mismatch: got %v, want %v", result, vec)
		}
	})
	t.Run("float32_ptr_marshal", func(t *testing.T) {
		info := makeFloat32VectorType(2)
		vec := []float32{1.5, 2.5}
		data, err := Marshal(info, &vec)
		if err != nil {
			t.Fatalf("Marshal with *[]float32: %v", err)
		}

		var result []float32
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if !reflect.DeepEqual(vec, result) {
			t.Errorf("round-trip mismatch: got %v, want %v", result, vec)
		}
	})
}

func TestVectorFloat_SpecialValues(t *testing.T) {
	t.Run("float64", func(t *testing.T) {
		negZero := math.Float64frombits(0x8000000000000000) // -0.0
		info := makeDoubleVectorType(5)
		vec := []float64{math.Inf(1), math.Inf(-1), math.MaxFloat64, math.SmallestNonzeroFloat64, negZero}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}

		var result []float64
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		// Compare bit patterns: reflect.DeepEqual uses == for floats, where
		// -0.0 == 0.0, so it would not catch a flipped sign bit on negative
		// zero. Float64bits makes the negZero element actually verifiable.
		if len(result) != len(vec) {
			t.Fatalf("special values length mismatch: got %d, want %d", len(result), len(vec))
		}
		for i := range vec {
			if math.Float64bits(result[i]) != math.Float64bits(vec[i]) {
				t.Errorf("special values mismatch at %d: got %x, want %x",
					i, math.Float64bits(result[i]), math.Float64bits(vec[i]))
			}
		}
	})
	t.Run("float64_nan", func(t *testing.T) {
		info := makeDoubleVectorType(1)
		vec := []float64{math.NaN()}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}

		var result []float64
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != 1 || !math.IsNaN(result[0]) {
			t.Errorf("expected NaN, got %v", result)
		}
	})
	t.Run("float32", func(t *testing.T) {
		negZero := math.Float32frombits(0x80000000) // -0.0
		info := makeFloat32VectorType(5)
		vec := []float32{float32(math.Inf(1)), float32(math.Inf(-1)), math.MaxFloat32, math.SmallestNonzeroFloat32, negZero}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}

		var result []float32
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		// Bitwise compare so the negative-zero element is actually verified
		// (reflect.DeepEqual treats -0.0 and 0.0 as equal for floats).
		if len(result) != len(vec) {
			t.Fatalf("special values length mismatch: got %d, want %d", len(result), len(vec))
		}
		for i := range vec {
			if math.Float32bits(result[i]) != math.Float32bits(vec[i]) {
				t.Errorf("special values mismatch at %d: got %x, want %x",
					i, math.Float32bits(result[i]), math.Float32bits(vec[i]))
			}
		}
	})
	t.Run("float32_nan", func(t *testing.T) {
		info := makeFloat32VectorType(1)
		vec := []float32{float32(math.NaN())}
		data, err := marshalVector(info, vec)
		if err != nil {
			t.Fatalf("marshalVector: %v", err)
		}

		var result []float32
		if err := unmarshalVector(info, data, &result); err != nil {
			t.Fatalf("unmarshalVector: %v", err)
		}
		if len(result) != 1 || !math.IsNaN(float64(result[0])) {
			t.Errorf("expected NaN, got %v", result)
		}
	})
}

// makeVectorType creates a VectorType with the given element type and dimension.
func makeVectorType(elem Type, elemName string, dim int) VectorType {
	return VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + apacheCassandraTypePrefix + elemName + ", " + strconv.Itoa(dim) + ")",
		},
		SubType:    NativeType{proto: protoVersion4, typ: elem},
		Dimensions: dim,
	}
}

// makeNestedVectorType creates a VectorType whose elements are themselves vectors.
func makeNestedVectorType(inner VectorType, dim int) VectorType {
	return VectorType{
		NativeType: NativeType{
			proto:  protoVersion4,
			typ:    TypeCustom,
			custom: apacheCassandraTypePrefix + "VectorType(" + inner.custom + ", " + strconv.Itoa(dim) + ")",
		},
		SubType:    inner,
		Dimensions: dim,
	}
}

// TestUnmarshalVectorRejectsUnfittableDimensions covers the dimension count as the
// peer's number, turned into an allocation before the payload is looked at. The
// overflow cases are why the bound sits ahead of the float fast paths: 1<<61+1
// wraps Dimensions*8 to exactly 8. They use the word size so the wrap lands on a
// 32-bit target too.
func TestUnmarshalVectorRejectsUnfittableDimensions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		info VectorType
		data []byte
		dst  func() any
		want string
	}{
		{
			name: "negative dimensions",
			info: makeFloat32VectorType(-3),
			data: make([]byte, 4),
			dst:  func() any { return new([]float32) },
			want: "negative dimensions",
		},
		{
			name: "negative dimensions into an interface",
			info: makeFloat32VectorType(-3),
			data: make([]byte, 4),
			dst:  func() any { return new(any) },
			want: "negative dimensions",
		},
		{
			// A null value cannot excuse a vector of -3 elements.
			name: "negative dimensions with a null value",
			info: makeFloat32VectorType(-3),
			data: nil,
			dst:  func() any { return new([]float32) },
			want: "negative dimensions",
		},
		{
			name: "dimensions that wrap the float64 length check",
			info: makeDoubleVectorType(1<<(bits.UintSize-3) + 1),
			data: make([]byte, 8),
			dst:  func() any { return new([]float64) },
			want: "do not fit in 8 bytes",
		},
		{
			name: "dimensions that wrap the float32 length check",
			info: makeFloat32VectorType(1<<(bits.UintSize-2) + 1),
			data: make([]byte, 4),
			dst:  func() any { return new([]float32) },
			want: "do not fit in 4 bytes",
		},
		{
			// Rejected on the count, so nothing is ever handed to the allocator.
			name: "more dimensions than the address space",
			info: makeVectorType(TypeInt, "Int32Type", 1<<(bits.UintSize-2)),
			data: make([]byte, 4),
			dst:  func() any { return new([]int32) },
			want: "do not fit in 4 bytes",
		},
		{
			name: "short payload into a slice",
			info: makeVectorType(TypeInt, "Int32Type", 3),
			data: []byte{0x01, 0x02},
			dst:  func() any { return new([]int32) },
			want: "do not fit in 2 bytes",
		},
		{
			// An array allocates nothing, but the loop derives its element size
			// from len(data)/Dimensions, so a short payload decoded as zeroes.
			name: "short payload into an array",
			info: makeVectorType(TypeInt, "Int32Type", 3),
			data: []byte{0x01, 0x02},
			dst:  func() any { return new([3]int32) },
			want: "do not fit in 2 bytes",
		},
		{
			// A nested element has no fixed size of its own, so a one-byte floor
			// let a count the payload cannot hold reach reflect.MakeSlice. The
			// outer byte count is what pins the rejection to this bound: the
			// inner decoder reaches the same verdict, but only after allocating.
			name: "nested fixed vector beyond the payload",
			info: makeNestedVectorType(makeVectorType(TypeFloat, "FloatType", 3), 3),
			data: make([]byte, 24),
			dst:  func() any { return new([][]float32) },
			want: "3 dimensions do not fit in 24 bytes",
		},
		{
			name: "nested variable-length vector beyond the payload",
			info: makeNestedVectorType(makeVectorType(TypeText, "UTF8Type", 3), 3),
			data: make([]byte, 8),
			dst:  func() any { return new([][]string) },
			want: "3 dimensions do not fit in 8 bytes",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := unmarshalVector(test.info, test.data, test.dst())
			if err == nil {
				t.Fatalf("unmarshalVector(dim=%d, %d bytes) returned no error", test.info.Dimensions, len(test.data))
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Errorf("unmarshalVector(dim=%d) error = %q, want it to contain %q", test.info.Dimensions, err, test.want)
			}
		})
	}
}

// TestUnmarshalVectorAcceptsWellFormedPayloads pins the bound as non-narrowing: a
// vector of N elements is never encoded in fewer than N bytes, so each of these
// sits on or above the boundary.
func TestUnmarshalVectorAcceptsWellFormedPayloads(t *testing.T) {
	t.Parallel()

	t.Run("float vector at the exact size", func(t *testing.T) {
		t.Parallel()

		var dst []float32
		if err := unmarshalVector(makeFloat32VectorType(3), make([]byte, 12), &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(dst) != 3 {
			t.Errorf("len = %d, want 3", len(dst))
		}
	})

	t.Run("text vector of empty elements", func(t *testing.T) {
		t.Parallel()

		// Three elements, each a vint length of zero: the smallest payload a
		// three-dimension vector can have.
		var dst []string
		if err := unmarshalVector(makeVectorType(TypeText, "UTF8Type", 3), []byte{0x00, 0x00, 0x00}, &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(dst, []string{"", "", ""}) {
			t.Errorf("dst = %q, want three empty strings", dst)
		}
	})

	t.Run("payload with a trailing byte", func(t *testing.T) {
		t.Parallel()

		var dst []int32
		if err := unmarshalVector(makeVectorType(TypeInt, "Int32Type", 3), make([]byte, 13), &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(dst) != 3 {
			t.Errorf("len = %d, want 3", len(dst))
		}
	})

	t.Run("null value", func(t *testing.T) {
		t.Parallel()

		var dst []float32
		if err := unmarshalVector(makeFloat32VectorType(3), nil, &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if dst != nil {
			t.Errorf("dst = %v, want nil", dst)
		}
	})

	t.Run("nested fixed vector at the exact size", func(t *testing.T) {
		t.Parallel()

		want := [][]float32{{1, 2, 3}, {4, 5, 6}}
		info := makeNestedVectorType(makeVectorType(TypeFloat, "FloatType", 3), 2)
		data, err := Marshal(info, want)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if len(data) != 24 {
			t.Fatalf("encoded %d bytes, want the 24 the bound calls the minimum", len(data))
		}
		var dst [][]float32
		if err := unmarshalVector(info, data, &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(dst, want) {
			t.Errorf("dst = %v, want %v", dst, want)
		}
	})

	t.Run("nested variable-length vector at the exact size", func(t *testing.T) {
		t.Parallel()

		// Each inner vector is a vint length followed by three vint lengths of
		// zero: eight bytes, the smallest this shape can be.
		want := [][]string{{"", "", ""}, {"", "", ""}}
		info := makeNestedVectorType(makeVectorType(TypeText, "UTF8Type", 3), 2)
		data, err := Marshal(info, want)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if len(data) != 8 {
			t.Fatalf("encoded %d bytes, want the 8 the bound calls the minimum", len(data))
		}
		var dst [][]string
		if err := unmarshalVector(info, data, &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(dst, want) {
			t.Errorf("dst = %v, want %v", dst, want)
		}
	})
}

// TestVectorElemMinSize covers the floor the dimension bound divides by. The
// nested rows are the ones fixedElemSize cannot answer: a vector carries no
// fixed size of its own, and its element's floor includes the length prefix the
// outer vector writes for a variable-length element.
func TestVectorElemMinSize(t *testing.T) {
	t.Parallel()

	native := func(typ Type) NativeType { return NativeType{proto: protoVersion4, typ: typ} }

	tests := []struct {
		name string
		elem TypeInfo
		want int
	}{
		{"float", native(TypeFloat), 4},
		{"uuid", native(TypeUUID), 16},
		{"text", native(TypeText), 1},
		{"vector<float,3>", makeVectorType(TypeFloat, "FloatType", 3), 12},
		{"vector<text,3>", makeVectorType(TypeText, "UTF8Type", 3), 4},
		{"vector<vector<float,3>,4>", makeNestedVectorType(makeVectorType(TypeFloat, "FloatType", 3), 4), 48},
		// Neither can describe an element in zero bytes, and the caller divides.
		{"vector<float,0>", makeVectorType(TypeFloat, "FloatType", 0), 1},
		{"vector<float,-3>", makeVectorType(TypeFloat, "FloatType", -3), 1},
		{"unknown custom", NewCustomType(protoVersion4, TypeCustom, "FooType"), 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if got := vectorElemMinSize(test.elem); got != test.want {
				t.Errorf("vectorElemMinSize(%s) = %d, want %d", test.name, got, test.want)
			}
		})
	}
}

// TestUnmarshalVectorRejectsNestedCountBeforeAllocating pins where the rejection
// happens, not just that it happens. The error alone proves nothing: a one-byte
// floor reaches the same error, after reflect.MakeSlice has taken the peer's whole
// count -- one slice header per claimed element, 25 MB for the megabyte below.
//
// Not parallel: TotalAlloc is the process's, and a parallel sibling would pollute it.
func TestUnmarshalVectorRejectsNestedCountBeforeAllocating(t *testing.T) {
	const payload = 1 << 20

	info := makeNestedVectorType(makeVectorType(TypeFloat, "FloatType", 3), payload)
	data := make([]byte, payload)
	var dst [][]float32

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := unmarshalVector(info, data, &dst)
	runtime.ReadMemStats(&after)

	if err == nil || !strings.Contains(err.Error(), "do not fit in") {
		t.Fatalf("expected the count to be rejected on the bound, got %v", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > payload/8 {
		t.Errorf("rejecting %d claimed elements allocated %d bytes, want well under %d",
			info.Dimensions, allocated, payload/8)
	}
}

// wireVectorType builds the TypeInfo readTypeInfo resolves a custom column of this
// name to, so the type under test is one a server can actually install.
func wireVectorType(custom string) TypeInfo {
	f := &framer{proto: protoVersion4}
	f.writeShort(uint16(TypeCustom))
	f.writeString(custom)
	return f.readTypeInfo()
}

// TestUnmarshalVectorRejectsAnElementTypeWithNoGoType covers the empty-interface
// destination, the one the generic path resolves through info.Zero(). Both cases
// are reachable from the wire with no malformed metadata: a nested vector's inner
// type resolves from the bare prefix, and an unknown element type degrades to an
// opaque custom one. The concrete destinations pin that the guard narrowed nothing.
func TestUnmarshalVectorRejectsAnElementTypeWithNoGoType(t *testing.T) {
	t.Parallel()

	const p = apacheCassandraTypePrefix
	const vp = p + "VectorType"

	nested := wireVectorType(vp + "(" + vp + "(" + p + "FloatType, 3), 2)")
	unknown := wireVectorType(vp + "(" + p + "FooType, 2)")

	t.Run("nested vector into an interface", func(t *testing.T) {
		t.Parallel()

		var dst any
		err := Unmarshal(nested, make([]byte, 24), &dst)
		if err == nil {
			t.Fatalf("expected an error, got %#v", dst)
		}
		if !strings.Contains(err.Error(), "no Go type for element type") {
			t.Errorf("error = %q, want it to name the missing Go type", err)
		}
	})

	t.Run("unknown element type into an interface", func(t *testing.T) {
		t.Parallel()

		var dst any
		err := Unmarshal(unknown, make([]byte, 24), &dst)
		if err == nil {
			t.Fatalf("expected an error, got %#v", dst)
		}
		// The name matters: it is all a caller has to identify the column.
		if !strings.Contains(err.Error(), p+"FooType") {
			t.Errorf("error = %q, want it to name %q", err, p+"FooType")
		}
	})

	t.Run("nested vector into a concrete slice still decodes", func(t *testing.T) {
		t.Parallel()

		var dst [][]float32
		if err := Unmarshal(nested, make([]byte, 24), &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(dst) != 2 || len(dst[0]) != 3 {
			t.Errorf("decoded %#v, want 2 vectors of 3", dst)
		}
	})

	t.Run("a resolvable element type into an interface still decodes", func(t *testing.T) {
		t.Parallel()

		var dst any
		if err := Unmarshal(wireVectorType(vp+"("+p+"FloatType, 3)"), make([]byte, 12), &dst); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, ok := dst.([]*float32); !ok || len(got) != 3 {
			t.Errorf("decoded %#v, want a 3-element []*float32", dst)
		}
	})
}

// VectorType, SubType and Dimensions are all exported, so a caller of Unmarshal can
// hand us a zero VectorType. Nothing allocates at zero dimensions, so the dimension
// bound must not run there -- it would dereference the nil SubType and panic on the
// very goroutine the bound exists to keep alive.
func TestUnmarshalVectorZeroDimensionsDoesNotTouchSubType(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		data []byte
	}{
		{name: "empty payload", data: []byte{}},
		{name: "nil payload", data: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var dst []float64
			if err := unmarshalVector(VectorType{}, test.data, &dst); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(dst) != 0 {
				t.Errorf("decoded %#v, want an empty slice", dst)
			}
		})
	}
}

func TestUnmarshalVectorRejectsInvalidElementLengths(t *testing.T) {
	for _, length := range []uint64{math.MaxUint64, 1 << 63, 1 << 32, 1 << 31, 2} {
		var payload bytes.Buffer
		writeUnsignedVInt(&payload, length)
		payload.WriteByte('x')
		for _, dst := range []any{new([]string), new([1]string), new(any)} {
			t.Run(fmt.Sprintf("%d/%T", length, dst), func(t *testing.T) {
				err := unmarshalVector(makeVectorType(TypeText, "UTF8Type", 1), payload.Bytes(), dst)
				if want := unmarshalErrorf("unmarshal vector: unexpected eof"); err != want {
					t.Fatalf("element length %d: got %v, want %v", length, err, want)
				}
			})
		}
	}
}

func TestUnmarshalVectorTextLengthsRoundTrip(t *testing.T) {
	for _, want := range [][]string{{"", "", ""}, {"a", "", "last"}, {strings.Repeat("x", 128)}} {
		info := makeVectorType(TypeText, "UTF8Type", len(want))
		data, err := marshalVector(info, want)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		if err := unmarshalVector(info, data, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

// date, time and counter have a fixed size in collections but carry a vint length
// prefix inside a vector, so a vector of empty elements is as short as one byte per
// dimension. The payload bound must not assume the collection size.
func TestUnmarshalVectorEmptyElementsOfVectorVariableLengthTypes(t *testing.T) {
	for _, typ := range []Type{TypeDate, TypeTime, TypeCounter} {
		t.Run(typ.String(), func(t *testing.T) {
			info := VectorType{
				NativeType: NativeType{proto: protoVersion4, typ: TypeCustom},
				SubType:    NativeType{proto: protoVersion4, typ: typ},
				Dimensions: 3,
			}
			var out []int64
			if typ == TypeDate {
				var dates []int32
				if err := unmarshalVector(info, []byte{0, 0, 0}, &dates); err != nil {
					t.Fatalf("three empty elements rejected: %v", err)
				}
				return
			}
			if err := unmarshalVector(info, []byte{0, 0, 0}, &out); err != nil {
				t.Fatalf("three empty elements rejected: %v", err)
			}
		})
	}
}

// counter has a fixed collection size but is variable-length inside a vector, so
// each element must carry a vint length prefix.
func TestMarshalVectorCounterHasLengthPrefixes(t *testing.T) {
	info := VectorType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeCustom},
		SubType:    NativeType{proto: protoVersion4, typ: TypeCounter},
		Dimensions: 2,
	}
	data, err := marshalVector(info, []int64{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{8, 0, 0, 0, 0, 0, 0, 0, 1, 8, 0, 0, 0, 0, 0, 0, 0, 2}
	if !bytes.Equal(data, want) {
		t.Fatalf("got %x, want %x", data, want)
	}
}
