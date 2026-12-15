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
