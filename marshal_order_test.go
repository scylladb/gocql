//go:build unit

package gocql

import (
	"bytes"
	"fmt"
	"math"
	"testing"
)

func TestMarshalUnorderedCollectionsStable(t *testing.T) {
	t.Parallel()
	text := NewNativeType(4, TypeText)
	integer := NewNativeType(4, TypeInt)
	mapType := CollectionType{NativeType: NewNativeType(4, TypeMap), Key: text, Elem: integer}
	setType := CollectionType{NativeType: NewNativeType(4, TypeSet), Elem: text}
	for _, tc := range []struct {
		name  string
		info  TypeInfo
		value any
	}{
		{"map", mapType, map[string]int{"a": 1, "b": 2, "c": 3, "d": 4}},
		{"set", setType, map[string]struct{}{"a": {}, "b": {}, "c": {}, "d": {}}},
		{"nested_map", CollectionType{NativeType: NewNativeType(4, TypeList), Elem: mapType},
			[]map[string]int{{"a": 1, "b": 2, "c": 3}}},
		{"nested_set", CollectionType{NativeType: NewNativeType(4, TypeMap), Key: text, Elem: setType},
			map[string]map[string]struct{}{"x": {"a": {}, "b": {}, "c": {}}, "y": {"d": {}, "e": {}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := Marshal(tc.info, tc.value)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 128; i++ {
				got, err := Marshal(tc.info, tc.value)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("equivalent collection changed encoding on attempt %d", i)
				}
			}
		})
	}
}

func TestMarshalMapPreservesNaNKeyValue(t *testing.T) {
	// A map lookup cannot retrieve a NaN key, so iteration must retain its value.
	key := math.NaN()
	info := CollectionType{NativeType: NewNativeType(4, TypeMap),
		Key: NewNativeType(4, TypeDouble), Elem: NewNativeType(4, TypeInt)}
	data, err := Marshal(info, map[float64]int{key: 42})
	if err != nil {
		t.Fatal(err)
	}
	var got map[float64]int
	if err := Unmarshal(info, data, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("decoded %d entries, want 1", len(got))
	}
	for _, value := range got {
		if value != 42 {
			t.Fatalf("NaN key's value = %d, want 42", value)
		}
	}
}

func BenchmarkMarshalUnorderedCollections(b *testing.B) {
	for _, size := range []int{1, 8, 128} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			info := CollectionType{NativeType: NewNativeType(4, TypeMap),
				Key: NewNativeType(4, TypeText), Elem: NewNativeType(4, TypeInt)}
			value := make(map[string]int, size)
			for i := 0; i < size; i++ {
				value[fmt.Sprint(i)] = i
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// fastMapMatchesGeneric encodes m through its fast path and, as the named type N,
// through the generic encoder, which sorts entries; the bytes must match.
func fastMapMatchesGeneric[N ~map[K]V, K comparable, V any](t *testing.T, info TypeInfo, m map[K]V) {
	t.Helper()
	got, err := Marshal(info, m)
	if err != nil {
		t.Fatal(err)
	}
	want, err := Marshal(info, N(m))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("fast path encoding differs from the sorted generic encoding")
	}
}

// Every map fast path sorts its entries. With 32 entries an unsorted encoding
// matches the sorted one by chance only once in 32! runs.
func TestMarshalMapFastPathsSortEntries(t *testing.T) {
	t.Parallel()
	const n = 32
	nt := func(typ Type) NativeType { return NewNativeType(4, typ) }
	mapOf := func(k, v Type) CollectionType {
		return CollectionType{NativeType: nt(TypeMap), Key: nt(k), Elem: nt(v)}
	}
	type (
		ss  map[string]string
		si6 map[string]int64
		si  map[string]int
		sf6 map[string]float64
		sf3 map[string]float32
		sb  map[string]bool
		sby map[string][]byte
		si1 map[string]int16
		is  map[int64]string
		ii  map[int64]int64
		if6 map[int64]float64
	)
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%02d", i)
	}
	build := func(f func(k string, i int)) {
		for i, k := range keys {
			f(k, i)
		}
	}
	mSS, mSI6, mSI, mSF6, mSF3, mSB, mSBy, mSI1 := map[string]string{}, map[string]int64{}, map[string]int{}, map[string]float64{}, map[string]float32{}, map[string]bool{}, map[string][]byte{}, map[string]int16{}
	build(func(k string, i int) {
		mSS[k], mSI6[k], mSI[k], mSF6[k], mSF3[k], mSB[k], mSBy[k], mSI1[k] = k, int64(i), i, float64(i), float32(i), i%2 == 0, []byte(k), int16(i)
	})
	mIS, mII, mIF6 := map[int64]string{}, map[int64]int64{}, map[int64]float64{}
	for i := range n {
		k := int64(i*7919 - 100000)
		mIS[k], mII[k], mIF6[k] = fmt.Sprint(i), int64(i), float64(i)
	}

	t.Run("string/text", func(t *testing.T) { fastMapMatchesGeneric[ss](t, mapOf(TypeVarchar, TypeVarchar), mSS) })
	t.Run("string/bigint", func(t *testing.T) { fastMapMatchesGeneric[si6](t, mapOf(TypeVarchar, TypeBigInt), mSI6) })
	t.Run("string/int", func(t *testing.T) { fastMapMatchesGeneric[si](t, mapOf(TypeVarchar, TypeInt), mSI) })
	t.Run("string/double", func(t *testing.T) { fastMapMatchesGeneric[sf6](t, mapOf(TypeVarchar, TypeDouble), mSF6) })
	t.Run("string/float", func(t *testing.T) { fastMapMatchesGeneric[sf3](t, mapOf(TypeVarchar, TypeFloat), mSF3) })
	t.Run("string/boolean", func(t *testing.T) { fastMapMatchesGeneric[sb](t, mapOf(TypeVarchar, TypeBoolean), mSB) })
	t.Run("string/blob", func(t *testing.T) { fastMapMatchesGeneric[sby](t, mapOf(TypeVarchar, TypeBlob), mSBy) })
	t.Run("string/smallint", func(t *testing.T) { fastMapMatchesGeneric[si1](t, mapOf(TypeVarchar, TypeSmallInt), mSI1) })
	t.Run("bigint/text", func(t *testing.T) { fastMapMatchesGeneric[is](t, mapOf(TypeBigInt, TypeVarchar), mIS) })
	t.Run("bigint/bigint", func(t *testing.T) { fastMapMatchesGeneric[ii](t, mapOf(TypeBigInt, TypeBigInt), mII) })
	t.Run("bigint/double", func(t *testing.T) { fastMapMatchesGeneric[if6](t, mapOf(TypeBigInt, TypeDouble), mIF6) })
}
