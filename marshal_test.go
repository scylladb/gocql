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
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/inf.v0"
)

type AliasInt int
type AliasUint uint
type AliasUint8 uint8
type AliasUint16 uint16
type AliasUint32 uint32
type AliasUint64 uint64

var marshalTests = []struct {
	Info           TypeInfo
	Data           []byte
	Value          any
	MarshalError   error
	UnmarshalError error
}{
	{
		CollectionType{
			NativeType: NativeType{proto: protoVersion3, typ: TypeList},
			Elem:       NativeType{proto: protoVersion3, typ: TypeInt},
		},
		[]byte("\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02"),
		func() *[]int {
			l := []int{1, 2}
			return &l
		}(),
		nil,
		nil,
	},
}

var unmarshalTests = []struct {
	Info           TypeInfo
	Data           []byte
	Value          any
	UnmarshalError error
}{
	{
		CollectionType{
			NativeType: NativeType{proto: protoVersion3, typ: TypeList},
			Elem:       NativeType{proto: protoVersion3, typ: TypeInt},
		},
		[]byte("\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00"), // truncated data
		func() *[]int {
			l := []int{1, 2}
			return &l
		}(),
		// A count of 2 needs at least 2*4=8 remaining bytes (one 4-byte
		// length prefix per element); only 6 remain, so this is rejected up
		// front rather than hitting the old "unexpected eof". []int takes
		// the unmarshalListInt fast path, hence its wording of the guard.
		unmarshalErrorf("unmarshal list: count 2 exceeds available data"),
	},
}

func decimalize(s string) *inf.Dec {
	i, _ := new(inf.Dec).SetString(s)
	return i
}

func bigintize(s string) *big.Int {
	i, _ := new(big.Int).SetString(s, 10)
	return i
}

func TestMarshal_Encode(t *testing.T) {
	t.Parallel()

	for i, test := range marshalTests {
		if test.MarshalError == nil {
			data, err := Marshal(test.Info, test.Value)
			if err != nil {
				t.Errorf("marshalTest[%d]: %v", i, err)
				continue
			}
			if !bytes.Equal(data, test.Data) {
				t.Errorf("marshalTest[%d]: expected %q, got %q (%#v)", i, test.Data, data, test.Value)
			}
		} else {
			if _, err := Marshal(test.Info, test.Value); err != test.MarshalError {
				t.Errorf("unmarshalTest[%d] (%v=>%t): %#v returned error %#v, want %#v.", i, test.Info, test.Value, test.Value, err, test.MarshalError)
			}
		}
	}
}

func TestMarshal_Decode(t *testing.T) {
	t.Parallel()

	for i, test := range marshalTests {
		if test.UnmarshalError == nil {
			v := reflect.New(reflect.TypeOf(test.Value))
			err := Unmarshal(test.Info, test.Data, v.Interface())
			if err != nil {
				t.Errorf("unmarshalTest[%d] (%v=>%T): %v", i, test.Info, test.Value, err)
				continue
			}
			if !reflect.DeepEqual(v.Elem().Interface(), test.Value) {
				t.Errorf("unmarshalTest[%d] (%v=>%T): expected %#v, got %#v.", i, test.Info, test.Value, test.Value, v.Elem().Interface())
			}
		} else {
			if err := Unmarshal(test.Info, test.Data, test.Value); err != test.UnmarshalError {
				t.Errorf("unmarshalTest[%d] (%v=>%T): %#v returned error %#v, want %#v.", i, test.Info, test.Value, test.Value, err, test.UnmarshalError)
			}
		}
	}
	for i, test := range unmarshalTests {
		v := reflect.New(reflect.TypeOf(test.Value))
		if test.UnmarshalError == nil {
			err := Unmarshal(test.Info, test.Data, v.Interface())
			if err != nil {
				t.Errorf("unmarshalTest[%d] (%v=>%T): %v", i, test.Info, test.Value, err)
				continue
			}
			if !reflect.DeepEqual(v.Elem().Interface(), test.Value) {
				t.Errorf("unmarshalTest[%d] (%v=>%T): expected %#v, got %#v.", i, test.Info, test.Value, test.Value, v.Elem().Interface())
			}
		} else {
			if err := Unmarshal(test.Info, test.Data, v.Interface()); err != test.UnmarshalError {
				t.Errorf("unmarshalTest[%d] (%v=>%T): %#v returned error %#v, want %#v.", i, test.Info, test.Value, test.Value, err, test.UnmarshalError)
			}
		}
	}
}

func equalStringPointerSlice(leftList, rightList []*string) bool {
	if len(leftList) != len(rightList) {
		return false
	}
	for index := range leftList {
		if !reflect.DeepEqual(rightList[index], leftList[index]) {
			return false
		}
	}
	return true
}

// --- Collection marshal benchmarks ---

func makeListType(elemTyp Type) CollectionType {
	return CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: elemTyp},
	}
}

func BenchmarkMarshalListString(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeVarchar)
			list := make([]string, n)
			for i := range list {
				list[i] = "value-" + fmt.Sprint(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListBool(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeBoolean)
			list := make([]bool, n)
			for i := range list {
				list[i] = i%2 == 0
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListBytes(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeBlob)
			list := make([][]byte, n)
			for i := range list {
				list[i] = []byte("blob-" + fmt.Sprint(i))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListInt16(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeSmallInt)
			list := make([]int16, n)
			for i := range list {
				list[i] = int16(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListInt8(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeTinyInt)
			list := make([]int8, n)
			for i := range list {
				list[i] = int8(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalListUUID(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeListType(TypeUUID)
			list := make([]UUID, n)
			for i := range list {
				list[i] = UUID{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, byte(i >> 8), byte(i)}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, list); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func makeMapType(keyTyp, valTyp Type) CollectionType {
	return CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: keyTyp},
		Elem:       NativeType{proto: protoVersion4, typ: valTyp},
	}
}

func BenchmarkMarshalMapStringString(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeMapType(TypeVarchar, TypeVarchar)
			m := make(map[string]string, n)
			for i := 0; i < n; i++ {
				m[fmt.Sprintf("key-%d", i)] = "value-" + fmt.Sprint(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalMapStringInt64(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeMapType(TypeVarchar, TypeBigInt)
			m := make(map[string]int64, n)
			for i := 0; i < n; i++ {
				m[fmt.Sprintf("key-%d", i)] = int64(i * 100)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalMapStringBool(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeMapType(TypeVarchar, TypeBoolean)
			m := make(map[string]bool, n)
			for i := 0; i < n; i++ {
				m[fmt.Sprintf("key-%d", i)] = i%2 == 0
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalMapStringFloat64(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeMapType(TypeVarchar, TypeDouble)
			m := make(map[string]float64, n)
			for i := 0; i < n; i++ {
				m[fmt.Sprintf("key-%d", i)] = float64(i) * 1.5
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalMapInt64Int64(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			info := makeMapType(TypeBigInt, TypeBigInt)
			m := make(map[int64]int64, n)
			for i := 0; i < n; i++ {
				m[int64(i)] = int64(i * 100)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Marshal(info, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// --- Collection marshal differential tests ---
// Verify that the fast path produces byte-identical output to the generic path.

// namedStrings, namedBools, namedInt16s and namedUUIDs are declared with the
// unmarshal differential tests below.
type namedBytes [][]byte
type namedInt8s []int8

func TestMarshalListDifferential(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		info    TypeInfo
		fastVal any
		genVal  any
	}{
		{
			name:    "string/varchar",
			info:    makeListType(TypeVarchar),
			fastVal: []string{"hello", "world", "", "a", "bb", "ccc"},
			genVal:  namedStrings{"hello", "world", "", "a", "bb", "ccc"},
		},
		{
			name:    "string/text",
			info:    makeListType(TypeText),
			fastVal: []string{"hello", "world"},
			genVal:  namedStrings{"hello", "world"},
		},
		{
			name:    "string/ascii",
			info:    makeListType(TypeAscii),
			fastVal: []string{"hello", "world"},
			genVal:  namedStrings{"hello", "world"},
		},
		{
			name:    "bool",
			info:    makeListType(TypeBoolean),
			fastVal: []bool{true, false, true},
			genVal:  namedBools{true, false, true},
		},
		{
			name:    "blob",
			info:    makeListType(TypeBlob),
			fastVal: [][]byte{nil, {}, {0x01, 0x02}, {0xff}},
			genVal:  namedBytes{nil, {}, {0x01, 0x02}, {0xff}},
		},
		{
			name:    "int16",
			info:    makeListType(TypeSmallInt),
			fastVal: []int16{0, 1, -1, 32767, -32768},
			genVal:  namedInt16s{0, 1, -1, 32767, -32768},
		},
		{
			name:    "int8",
			info:    makeListType(TypeTinyInt),
			fastVal: []int8{0, 1, -1, 127, -128},
			genVal:  namedInt8s{0, 1, -1, 127, -128},
		},
		{
			name:    "uuid",
			info:    makeListType(TypeUUID),
			fastVal: []UUID{{}, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
			genVal:  namedUUIDs{{}, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}},
		},
		{
			name:    "empty list",
			info:    makeListType(TypeVarchar),
			fastVal: []string{},
			genVal:  namedStrings{},
		},
		{
			name:    "nil list",
			info:    makeListType(TypeVarchar),
			fastVal: []string(nil),
			genVal:  namedStrings(nil),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fastData, fastErr := Marshal(tc.info, tc.fastVal)
			genData, genErr := Marshal(tc.info, tc.genVal)

			if fastErr != nil || genErr != nil {
				t.Fatalf("fast err=%v gen err=%v", fastErr, genErr)
			}
			if !bytes.Equal(fastData, genData) {
				t.Errorf("fast path output differs from generic path\nfast: %v\ngen:  %v", fastData, genData)
			}
		})
	}
}

type namedMapStringString map[string]string
type namedMapStringInt64 map[string]int64
type namedMapStringInt map[string]int
type namedMapStringFloat64 map[string]float64
type namedMapStringFloat32 map[string]float32
type namedMapStringBool map[string]bool
type namedMapStringBytes map[string][]byte
type namedMapStringInt16 map[string]int16
type namedMapInt64String map[int64]string
type namedMapInt64Int64 map[int64]int64
type namedMapInt64Float64 map[int64]float64

func TestMarshalMapDifferential(t *testing.T) {
	t.Parallel()

	// Each case creates ONE map and passes it via both fast (exact type) and
	// generic (named/alias type) Marshal paths. Output comparison is via
	// Unmarshal round-trip because map iteration order varies between
	// the fast path (direct for range) and the generic reflect path.
	run := func(t *testing.T, name string, info TypeInfo, fastVal, genVal any) {
		t.Run(name, func(t *testing.T) {
			fastData, fastErr := Marshal(info, fastVal)
			genData, genErr := Marshal(info, genVal)
			if fastErr != nil || genErr != nil {
				t.Fatalf("fast err=%v gen err=%v", fastErr, genErr)
			}
			keyGoType, err := goType(info.(CollectionType).Key)
			if err != nil {
				t.Fatalf("goType(key): %v", err)
			}
			valGoType, err := goType(info.(CollectionType).Elem)
			if err != nil {
				t.Fatalf("goType(value): %v", err)
			}
			mapType := reflect.MapOf(keyGoType, valGoType)
			fastResult := reflect.New(mapType).Interface()
			genResult := reflect.New(mapType).Interface()
			if err := Unmarshal(info, fastData, fastResult); err != nil {
				t.Fatalf("Unmarshal fast result: %v", err)
			}
			if err := Unmarshal(info, genData, genResult); err != nil {
				t.Fatalf("Unmarshal gen result: %v", err)
			}
			if !reflect.DeepEqual(reflect.ValueOf(fastResult).Elem().Interface(), reflect.ValueOf(genResult).Elem().Interface()) {
				t.Errorf("round-trip results differ\nfast: %v\ngen:  %v", fastResult, genResult)
			}
		})
	}

	mSS := map[string]string{"k1": "v1", "k2": "v2"}
	run(t, "string→string", makeMapType(TypeVarchar, TypeVarchar), mSS, namedMapStringString(mSS))

	mSI64 := map[string]int64{"k1": 100, "k2": -200}
	run(t, "string→bigint", makeMapType(TypeVarchar, TypeBigInt), mSI64, namedMapStringInt64(mSI64))

	mSI := map[string]int{"k1": 42, "k2": -1}
	run(t, "string→int", makeMapType(TypeVarchar, TypeInt), mSI, namedMapStringInt(mSI))

	if strconv.IntSize == 64 {
		var overflow int64 = math.MaxInt32
		overflow++
		mSIOverflow := map[string]int{"k": int(overflow)}
		info := makeMapType(TypeVarchar, TypeInt)
		if _, err := Marshal(info, mSIOverflow); err == nil {
			t.Fatalf("fast path expected overflow error for map[string]int")
		}
		if _, err := Marshal(info, namedMapStringInt(mSIOverflow)); err == nil {
			t.Fatalf("generic path expected overflow error for map[string]int")
		}
	}

	mSF64 := map[string]float64{"k1": 3.14, "k2": -2.5}
	run(t, "string→double", makeMapType(TypeVarchar, TypeDouble), mSF64, namedMapStringFloat64(mSF64))

	mSF32 := map[string]float32{"k1": 1.5, "k2": -3.0}
	run(t, "string→float", makeMapType(TypeVarchar, TypeFloat), mSF32, namedMapStringFloat32(mSF32))

	mSB := map[string]bool{"k1": true, "k2": false}
	run(t, "string→bool", makeMapType(TypeVarchar, TypeBoolean), mSB, namedMapStringBool(mSB))

	mSBlob := map[string][]byte{"k1": {0x01, 0x02}, "k2": {}, "k3": nil}
	run(t, "string→blob", makeMapType(TypeVarchar, TypeBlob), mSBlob, namedMapStringBytes(mSBlob))

	mSI16 := map[string]int16{"k1": 100, "k2": -1}
	run(t, "string→smallint", makeMapType(TypeVarchar, TypeSmallInt), mSI16, namedMapStringInt16(mSI16))

	mI64S := map[int64]string{1: "a", 2: "b"}
	run(t, "bigint→string", makeMapType(TypeBigInt, TypeVarchar), mI64S, namedMapInt64String(mI64S))

	mI64I64 := map[int64]int64{1: 100, 2: -200}
	run(t, "bigint→bigint", makeMapType(TypeBigInt, TypeBigInt), mI64I64, namedMapInt64Int64(mI64I64))

	mI64F64 := map[int64]float64{1: 3.14, 2: -2.5}
	run(t, "bigint→double", makeMapType(TypeBigInt, TypeDouble), mI64F64, namedMapInt64Float64(mI64F64))

	mEmpty := map[string]string{}
	run(t, "empty map", makeMapType(TypeVarchar, TypeVarchar), mEmpty, namedMapStringString(mEmpty))

	var mNil map[string]string = nil
	run(t, "nil map", makeMapType(TypeVarchar, TypeVarchar), mNil, namedMapStringString(mNil))
}

func TestMarshalList(t *testing.T) {
	t.Parallel()

	typeInfoV3 := CollectionType{
		NativeType: NativeType{proto: protoVersion3, typ: TypeList},
		Elem:       NativeType{proto: protoVersion3, typ: TypeVarchar},
	}

	type tc struct {
		typeInfo CollectionType
		input    []*string
		expected []*string
	}

	valueA := "valueA"
	valueB := "valueB"
	valueEmpty := ""
	testCases := []tc{
		{
			typeInfo: typeInfoV3,
			input:    []*string{&valueEmpty},
			expected: []*string{&valueEmpty},
		},
		{
			typeInfo: typeInfoV3,
			input:    []*string{nil},
			expected: []*string{nil},
		},
		{
			typeInfo: typeInfoV3,
			input:    []*string{&valueA, nil, &valueB},
			expected: []*string{&valueA, nil, &valueB},
		},
	}

	listDatas := [][]byte{}
	for _, c := range testCases {
		listData, marshalErr := Marshal(c.typeInfo, c.input)
		if nil != marshalErr {
			t.Errorf("Error marshal %+v of type %+v: %s", c.input, c.typeInfo, marshalErr)
		}
		listDatas = append(listDatas, listData)
	}

	outputLists := [][]*string{}

	var outputList []*string

	for i, listData := range listDatas {
		if unmarshalErr := Unmarshal(testCases[i].typeInfo, listData, &outputList); nil != unmarshalErr {
			t.Error(unmarshalErr)
		}
		resultList := []any{}
		for i := range outputList {
			if outputList[i] != nil {
				resultList = append(resultList, *outputList[i])
			} else {
				resultList = append(resultList, nil)
			}
		}
		outputLists = append(outputLists, outputList)
	}

	for index, c := range testCases {
		outputList := outputLists[index]
		if !equalStringPointerSlice(c.expected, outputList) {
			t.Errorf("Lists %+v not equal to lists %+v, but should", c.expected, outputList)
		}
	}
}

type CustomString string

func (c CustomString) MarshalCQL(info TypeInfo) ([]byte, error) {
	return []byte(strings.ToUpper(string(c))), nil
}
func (c *CustomString) UnmarshalCQL(info TypeInfo, data []byte) error {
	*c = CustomString(strings.ToLower(string(data)))
	return nil
}

type MyString string

var typeLookupTest = []struct {
	TypeName     string
	ExpectedType Type
}{
	{"AsciiType", TypeAscii},
	{"LongType", TypeBigInt},
	{"BytesType", TypeBlob},
	{"BooleanType", TypeBoolean},
	{"CounterColumnType", TypeCounter},
	{"DecimalType", TypeDecimal},
	{"DoubleType", TypeDouble},
	{"FloatType", TypeFloat},
	{"Int32Type", TypeInt},
	{"DateType", TypeTimestamp},
	{"TimestampType", TypeTimestamp},
	{"UUIDType", TypeUUID},
	{"UTF8Type", TypeVarchar},
	{"IntegerType", TypeVarint},
	{"TimeUUIDType", TypeTimeUUID},
	{"InetAddressType", TypeInet},
	{"MapType", TypeMap},
	{"ListType", TypeList},
	{"SetType", TypeSet},
	{"unknown", TypeCustom},
	{"ShortType", TypeSmallInt},
	{"ByteType", TypeTinyInt},
}

func testType(t *testing.T, cassType string, expectedType Type) {
	if computedType := getApacheCassandraType(apacheCassandraTypePrefix + cassType); computedType != expectedType {
		t.Errorf("Cassandra custom type lookup for %s failed. Expected %s, got %s.", cassType, expectedType.String(), computedType.String())
	}
}

func TestLookupCassType(t *testing.T) {
	t.Parallel()

	for _, lookupTest := range typeLookupTest {
		testType(t, lookupTest.TypeName, lookupTest.ExpectedType)
	}
}

type MyPointerMarshaler struct{}

func (m *MyPointerMarshaler) MarshalCQL(_ TypeInfo) ([]byte, error) {
	return []byte{42}, nil
}

func TestMarshalTuple(t *testing.T) {
	t.Parallel()

	info := TupleTypeInfo{
		NativeType: NativeType{proto: protoVersion3, typ: TypeTuple},
		Elems: []TypeInfo{
			NativeType{proto: protoVersion3, typ: TypeVarchar},
			NativeType{proto: protoVersion3, typ: TypeVarchar},
		},
	}

	stringToPtr := func(s string) *string { return &s }
	checkString := func(t *testing.T, exp string, got string) {
		if got != exp {
			t.Errorf("expected string to be %v, got %v", exp, got)
		}
	}

	type tupleStruct struct {
		A string
		B *string
	}
	var (
		s1 *string
		s2 *string
	)

	testCases := []struct {
		name       string
		expected   []byte
		value      any
		checkValue any
		check      func(*testing.T, any)
	}{
		{
			name:       "interface-slice:two-strings",
			expected:   []byte("\x00\x00\x00\x03foo\x00\x00\x00\x03bar"),
			value:      []any{"foo", "bar"},
			checkValue: []any{&s1, &s2},
			check: func(t *testing.T, v any) {
				checkString(t, "foo", *s1)
				checkString(t, "bar", *s2)
			},
		},
		{
			name:       "interface-slice:one-string-one-nil-string",
			expected:   []byte("\x00\x00\x00\x03foo\xff\xff\xff\xff"),
			value:      []any{"foo", nil},
			checkValue: []any{&s1, &s2},
			check: func(t *testing.T, v any) {
				checkString(t, "foo", *s1)
				if s2 != nil {
					t.Errorf("expected string to be nil, got %v", *s2)
				}
			},
		},
		{
			name:     "struct:two-strings",
			expected: []byte("\x00\x00\x00\x03foo\x00\x00\x00\x03bar"),
			value: tupleStruct{
				A: "foo",
				B: stringToPtr("bar"),
			},
			checkValue: &tupleStruct{},
			check: func(t *testing.T, v any) {
				got := v.(*tupleStruct)
				if got.A != "foo" {
					t.Errorf("expected A string to be %v, got %v", "foo", got.A)
				}
				if got.B == nil {
					t.Errorf("expected B string to be %v, got nil", "bar")
				}
				if *got.B != "bar" {
					t.Errorf("expected B string to be %v, got %v", "bar", got.B)
				}
			},
		},
		{
			name:       "struct:one-string-one-nil-string",
			expected:   []byte("\x00\x00\x00\x03foo\xff\xff\xff\xff"),
			value:      tupleStruct{A: "foo", B: nil},
			checkValue: &tupleStruct{},
			check: func(t *testing.T, v any) {
				got := v.(*tupleStruct)
				if got.A != "foo" {
					t.Errorf("expected A string to be %v, got %v", "foo", got.A)
				}
				if got.B != nil {
					t.Errorf("expected B string to be nil, got %v", *got.B)
				}
			},
		},
		{
			name:     "arrayslice:two-strings",
			expected: []byte("\x00\x00\x00\x03foo\x00\x00\x00\x03bar"),
			value: [2]*string{
				stringToPtr("foo"),
				stringToPtr("bar"),
			},
			checkValue: &[2]*string{},
			check: func(t *testing.T, v any) {
				got := v.(*[2]*string)
				checkString(t, "foo", *(got[0]))
				checkString(t, "bar", *(got[1]))
			},
		},
		{
			name:     "arrayslice:one-string-one-nil-string",
			expected: []byte("\x00\x00\x00\x03foo\xff\xff\xff\xff"),
			value: [2]*string{
				stringToPtr("foo"),
				nil,
			},
			checkValue: &[2]*string{},
			check: func(t *testing.T, v any) {
				got := v.(*[2]*string)
				checkString(t, "foo", *(got[0]))
				if got[1] != nil {
					t.Errorf("expected string to be nil, got %v", *got[1])
				}
			},
		},
	}

	for i, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Marshal(info, tc.value)
			if err != nil {
				t.Errorf("marshalTest[%d]: %v", i, err)
				return
			}
			if !bytes.Equal(data, tc.expected) {
				t.Errorf("marshalTest[%d]: expected %x, got %x",
					i, tc.expected, data)
				return
			}

			err = Unmarshal(info, data, tc.checkValue)
			if err != nil {
				t.Errorf("unmarshalTest[%d]: %v", i, err)
				return
			}

			tc.check(t, tc.checkValue)
		})
	}
}

func TestUnmarshalTuple(t *testing.T) {
	t.Parallel()

	info := TupleTypeInfo{
		NativeType: NativeType{proto: protoVersion3, typ: TypeTuple},
		Elems: []TypeInfo{
			NativeType{proto: protoVersion3, typ: TypeVarchar},
			NativeType{proto: protoVersion3, typ: TypeVarchar},
		},
	}

	// As per the CQL spec, a tuple is a sequence of "bytes" values.
	// Here we encode a null value (length -1) and the "foo" string (length 3)

	data := []byte("\xff\xff\xff\xff\x00\x00\x00\x03foo")

	t.Run("struct-ptr", func(t *testing.T) {
		var tmp struct {
			A *string
			B *string
		}

		err := Unmarshal(info, data, &tmp)
		if err != nil {
			t.Errorf("unmarshalTest: %v", err)
			return
		}

		if tmp.A != nil || *tmp.B != "foo" {
			t.Errorf("unmarshalTest: expected [nil, foo], got [%v, %v]", *tmp.A, *tmp.B)
		}
	})
	t.Run("struct-nonptr", func(t *testing.T) {
		var tmp struct {
			A string
			B string
		}

		err := Unmarshal(info, data, &tmp)
		if err != nil {
			t.Errorf("unmarshalTest: %v", err)
			return
		}

		if tmp.A != "" || tmp.B != "foo" {
			t.Errorf("unmarshalTest: expected [nil, foo], got [%v, %v]", tmp.A, tmp.B)
		}
	})

	t.Run("array", func(t *testing.T) {
		var tmp [2]*string

		err := Unmarshal(info, data, &tmp)
		if err != nil {
			t.Errorf("unmarshalTest: %v", err)
			return
		}

		if tmp[0] != nil || *tmp[1] != "foo" {
			t.Errorf("unmarshalTest: expected [nil, foo], got [%v, %v]", *tmp[0], *tmp[1])
		}
	})
	t.Run("array-nonptr", func(t *testing.T) {
		var tmp [2]string

		err := Unmarshal(info, data, &tmp)
		if err != nil {
			t.Errorf("unmarshalTest: %v", err)
			return
		}

		if tmp[0] != "" || tmp[1] != "foo" {
			t.Errorf("unmarshalTest: expected [nil, foo], got [%v, %v]", tmp[0], tmp[1])
		}
	})
}

func TestMarshalUDTMap(t *testing.T) {
	t.Parallel()

	typeInfo := UDTTypeInfo{
		KeySpace: "",
		Name:     "xyz",
		Elements: []UDTField{
			{Name: "x", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
			{Name: "y", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
			{Name: "z", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
		},
		NativeType: NativeType{proto: protoVersion3, typ: TypeUDT},
	}

	t.Run("partially bound", func(t *testing.T) {
		value := map[string]any{
			"y": 2,
			"z": 3,
		}
		expected := []byte("\xff\xff\xff\xff\x00\x00\x00\x04\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x03")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
	t.Run("partially bound from the beginning", func(t *testing.T) {
		value := map[string]any{
			"x": 1,
			"y": 2,
		}
		expected := []byte("\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02\xff\xff\xff\xff")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
	t.Run("fully bound", func(t *testing.T) {
		value := map[string]any{
			"x": 1,
			"y": 2,
			"z": 3,
		}
		expected := []byte("\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x03")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
}

func TestMarshalUDTStruct(t *testing.T) {
	t.Parallel()

	typeInfo := UDTTypeInfo{
		KeySpace: "",
		Name:     "xyz",
		Elements: []UDTField{
			{Name: "x", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
			{Name: "y", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
			{Name: "z", Type: NativeType{proto: protoVersion3, typ: TypeInt}},
		},
		NativeType: NativeType{proto: protoVersion3, typ: TypeUDT},
	}

	type xyzStruct struct {
		X int32 `cql:"x"`
		Y int32 `cql:"y"`
		Z int32 `cql:"z"`
	}
	type xyStruct struct {
		X int32 `cql:"x"`
		Y int32 `cql:"y"`
	}
	type yzStruct struct {
		Y int32 `cql:"y"`
		Z int32 `cql:"z"`
	}

	t.Run("partially bound", func(t *testing.T) {
		value := yzStruct{
			Y: 2,
			Z: 3,
		}
		expected := []byte("\xff\xff\xff\xff\x00\x00\x00\x04\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x03")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
	t.Run("partially bound from the beginning", func(t *testing.T) {
		value := xyStruct{
			X: 1,
			Y: 2,
		}
		expected := []byte("\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02\xff\xff\xff\xff")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
	t.Run("fully bound", func(t *testing.T) {
		value := xyzStruct{
			X: 1,
			Y: 2,
			Z: 3,
		}
		expected := []byte("\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x03")

		data, err := Marshal(typeInfo, value)
		if err != nil {
			t.Errorf("got error %#v", err)
		}
		if !bytes.Equal(data, expected) {
			t.Errorf("got value %x", data)
		}
	})
}

func TestMarshalNil(t *testing.T) {
	t.Parallel()

	types := []Type{
		TypeAscii,
		TypeBlob,
		TypeBoolean,
		TypeBigInt,
		TypeCounter,
		TypeDecimal,
		TypeDouble,
		TypeFloat,
		TypeInt,
		TypeTimestamp,
		TypeUUID,
		TypeVarchar,
		TypeVarint,
		TypeTimeUUID,
		TypeInet,
	}

	for _, typ := range types {
		data, err := Marshal(NativeType{proto: protoVersion3, typ: typ}, nil)
		if err != nil {
			t.Errorf("unable to marshal nil %v: %v\n", typ, err)
		} else if data != nil {
			t.Errorf("expected to get nil byte for nil %v got % X", typ, data)
		}
	}
}

func TestUnmarshalInetCopyBytes(t *testing.T) {
	t.Parallel()

	data := []byte{127, 0, 0, 1}
	var ip net.IP
	if err := unmarshalInet(data, &ip); err != nil {
		t.Fatal(err)
	}

	copy(data, []byte{0xFF, 0xFF, 0xFF, 0xFF})
	ip2 := net.IP(data)
	if !ip.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Fatalf("IP memory shared with data: ip=%v ip2=%v", ip, ip2)
	}
}

func BenchmarkUnmarshalVarchar(b *testing.B) {
	b.ReportAllocs()
	src := make([]byte, 1024)
	dst := make([]byte, len(src))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := unmarshalVarchar(src, &dst); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReadCollectionSize(t *testing.T) {
	t.Parallel()

	listV3 := CollectionType{
		NativeType: NativeType{proto: protoVersion3, typ: TypeList},
		Elem:       NativeType{proto: protoVersion3, typ: TypeVarchar},
	}

	tests := []struct {
		name         string
		info         CollectionType
		data         []byte
		isError      bool
		expectedSize int
	}{
		{
			name:    "short read 0 proto 3",
			info:    listV3,
			data:    []byte{},
			isError: true,
		},
		{
			name:    "short read 1 proto 3",
			info:    listV3,
			data:    []byte{0x01},
			isError: true,
		},
		{
			name:    "short read 2 proto 3",
			info:    listV3,
			data:    []byte{0x01, 0x38},
			isError: true,
		},
		{
			name:    "short read 3 proto 3",
			info:    listV3,
			data:    []byte{0x01, 0x38, 0x42},
			isError: true,
		},
		{
			name:         "good read proto 3",
			info:         listV3,
			data:         []byte{0x01, 0x38, 0x42, 0x22},
			expectedSize: 0x01384222,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			size, _, err := readCollectionSize(test.data)
			if test.isError {
				if err == nil {
					t.Fatal("Expected error, but it was nil")
				}
			} else {
				if err != nil {
					t.Fatalf("Expected no error, got %v", err)
				}
				if size != test.expectedSize {
					t.Fatalf("Expected size of %d, but got %d", test.expectedSize, size)
				}
			}
		})
	}
}

func TestReadUnsignedVInt(t *testing.T) {
	tests := []struct {
		decodedInt  uint64
		encodedVint []byte
	}{
		{
			decodedInt:  0,
			encodedVint: []byte{0},
		},
		{
			decodedInt:  100,
			encodedVint: []byte{100},
		},
		{
			decodedInt:  256000,
			encodedVint: []byte{195, 232, 0},
		},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d", test.decodedInt), func(t *testing.T) {
			actual, _, err := readUnsignedVInt(test.encodedVint)
			if err != nil {
				t.Fatalf("Expected no error, got %v", err)
			}
			if actual != test.decodedInt {
				t.Fatalf("Expected %d, but got %d", test.decodedInt, actual)
			}
		})
	}
}

func BenchmarkUnmarshalUUID(b *testing.B) {
	b.ReportAllocs()
	src := make([]byte, 16)
	dst := UUID{}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := unmarshalUUID(src, &dst); err != nil {
			b.Fatal(err)
		}
	}
}

func TestUnmarshalUDT(t *testing.T) {
	t.Parallel()

	info := UDTTypeInfo{
		NativeType: NativeType{proto: protoVersion4, typ: TypeUDT},
		Name:       "myudt",
		KeySpace:   "myks",
		Elements: []UDTField{
			{
				Name: "first",
				Type: NativeType{proto: protoVersion4, typ: TypeAscii},
			},
			{
				Name: "second",
				Type: NativeType{proto: protoVersion4, typ: TypeSmallInt},
			},
		},
	}
	data := bytesWithLength( // UDT
		bytesWithLength([]byte("Hello")),    // first
		bytesWithLength([]byte("\x00\x2a")), // second
	)
	value := map[string]any{}
	expectedErr := unmarshalErrorf("can not unmarshal into non-pointer map[string]interface {}")

	if err := Unmarshal(info, data, value); err != expectedErr {
		t.Errorf("(%v=>%T): %#v returned error %#v, want %#v.",
			info, value, value, err, expectedErr)
	}
}

// TestUnmarshalUDTIntoInterface tests that UDTs can be unmarshaled into *any.
// This is used by MapScan when the destination map has a pre-existing entry
// for a UDT column (the value is an any, so Scan receives *any).
func TestUnmarshalUDTIntoInterface(t *testing.T) {
	t.Parallel()

	info := UDTTypeInfo{
		NativeType: NativeType{proto: protoVersion4, typ: TypeUDT},
		Name:       "myudt",
		KeySpace:   "myks",
		Elements: []UDTField{
			{
				Name: "first",
				Type: NativeType{proto: protoVersion4, typ: TypeAscii},
			},
			{
				Name: "second",
				Type: NativeType{proto: protoVersion4, typ: TypeSmallInt},
			},
		},
	}
	data := append(
		bytesWithLength([]byte("Hello")),       // first
		bytesWithLength([]byte("\x00\x2a"))..., // second
	)

	var dest any
	if err := Unmarshal(info, data, &dest); err != nil {
		t.Fatalf("Unmarshal into *any failed: %v", err)
	}

	result, ok := dest.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", dest)
	}
	if result["first"] != "Hello" {
		t.Errorf("expected first=Hello, got %v", result["first"])
	}
	if result["second"] != int16(42) {
		t.Errorf("expected second=42, got %v (%T)", result["second"], result["second"])
	}

	// nil data should produce nil
	var dest2 any
	if err := Unmarshal(info, nil, &dest2); err != nil {
		t.Fatalf("Unmarshal nil into *any failed: %v", err)
	}
	if dest2 != nil {
		t.Errorf("expected nil for nil data, got %v", dest2)
	}
}

// TestUnmarshalListIntoInterface tests that lists can be unmarshaled into *any
// This is used by MapScan and SliceMap functions.
func TestUnmarshalListIntoInterface(t *testing.T) {
	t.Parallel()

	// Create a list of ints: [1, 2]
	// Format: [list_size (4 bytes), element_length (4 bytes), element_data, ...]
	// Reference: line 63 shows format: \x00\x00\x00\x02\x00\x00\x00\x04\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\x02
	data := []byte{
		0, 0, 0, 2, // list size: 2 elements
		0, 0, 0, 4, // element 0 length: 4 bytes
		0, 0, 0, 1, // element 0 value: 1
		0, 0, 0, 4, // element 1 length: 4 bytes
		0, 0, 0, 2, // element 1 value: 2
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	var result any
	if err := Unmarshal(info, data, &result); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	// Verify the result is a []int
	slice, ok := result.([]int)
	if !ok {
		t.Fatalf("Expected []int, got %T", result)
	}
	if len(slice) != 2 {
		t.Fatalf("Expected 2 elements, got %d", len(slice))
	}
	expected := []int{1, 2}
	for i, v := range expected {
		if slice[i] != v {
			t.Errorf("Element %d: expected %d, got %d", i, v, slice[i])
		}
	}
}

// TestUnmarshalMapIntoInterface tests that maps can be unmarshaled into *any
// This is used by MapScan and SliceMap functions.
func TestUnmarshalMapIntoInterface(t *testing.T) {
	t.Parallel()

	// Create a map: {"a": 1, "b": 2}
	// Format: [map_size (4 bytes), key_length, key_data, value_length, value_data, ...]
	data := []byte{
		0, 0, 0, 2, // map size: 2 entries
		0, 0, 0, 1, // key 0 length: 1 byte
		'a',        // key 0 value: "a"
		0, 0, 0, 4, // value 0 length: 4 bytes
		0, 0, 0, 1, // value 0: 1
		0, 0, 0, 1, // key 1 length: 1 byte
		'b',        // key 1 value: "b"
		0, 0, 0, 4, // value 1 length: 4 bytes
		0, 0, 0, 2, // value 1: 2
	}

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}

	var result any
	if err := Unmarshal(info, data, &result); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	// Verify the result is a map[string]int
	m, ok := result.(map[string]int)
	if !ok {
		t.Fatalf("Expected map[string]int, got %T", result)
	}
	if len(m) != 2 {
		t.Fatalf("Expected 2 entries, got %d", len(m))
	}
	if m["a"] != 1 {
		t.Errorf("Expected m[\"a\"] = 1, got %d", m["a"])
	}
	if m["b"] != 2 {
		t.Errorf("Expected m[\"b\"] = 2, got %d", m["b"])
	}
}

// TestUnmarshalListWithVectorIntoInterface tests that lists containing vectors
// can be unmarshaled into *any (issue #692)
func TestUnmarshalListWithVectorIntoInterface(t *testing.T) {
	t.Parallel()

	// Create a list of vectors: [[1.0, 2.0], [3.0, 4.0]]
	// Vector elements are fixed-size floats (4 bytes each)
	// Format: [list_size (4 bytes), element_length, element_data (vector), ...]
	// Each vector is 8 bytes (2 floats * 4 bytes)
	var data []byte

	// List size: 2 vectors
	data = append(data, 0, 0, 0, 2)

	// Vector 1: [1.0, 2.0]
	data = append(data, 0, 0, 0, 8) // vector length: 8 bytes
	float1Bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(float1Bytes, math.Float32bits(1.0))
	data = append(data, float1Bytes...)
	float2Bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(float2Bytes, math.Float32bits(2.0))
	data = append(data, float2Bytes...)

	// Vector 2: [3.0, 4.0]
	data = append(data, 0, 0, 0, 8) // vector length: 8 bytes
	float3Bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(float3Bytes, math.Float32bits(3.0))
	data = append(data, float3Bytes...)
	float4Bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(float4Bytes, math.Float32bits(4.0))
	data = append(data, float4Bytes...)

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem: VectorType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeCustom, custom: apacheCassandraTypePrefix + "VectorType"},
			SubType:    NativeType{proto: protoVersion4, typ: TypeFloat},
			Dimensions: 2,
		},
	}

	var result any
	if err := Unmarshal(info, data, &result); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	// Verify the result is a [][]float32
	slice, ok := result.([][]float32)
	if !ok {
		t.Fatalf("Expected [][]float32, got %T", result)
	}
	if len(slice) != 2 {
		t.Fatalf("Expected 2 elements, got %d", len(slice))
	}
	if len(slice[0]) != 2 || slice[0][0] != 1.0 || slice[0][1] != 2.0 {
		t.Errorf("Expected slice[0] = [1.0, 2.0], got %v", slice[0])
	}
	if len(slice[1]) != 2 || slice[1][0] != 3.0 || slice[1][1] != 4.0 {
		t.Errorf("Expected slice[1] = [3.0, 4.0], got %v", slice[1])
	}
}

// bytesWithLength concatenates all data slices and prepends the total length as uint32.
// The length does not count the size of the uint32 used for writing the size.
func bytesWithLength(data ...[]byte) []byte {
	totalLen := 0
	for i := range data {
		totalLen += len(data[i])
	}
	if totalLen > math.MaxUint32 {
		panic("total length overflows")
	}
	ret := make([]byte, totalLen+4)
	binary.BigEndian.PutUint32(ret[:4], uint32(totalLen))
	buf := ret[4:]
	for i := range data {
		n := copy(buf, data[i])
		buf = buf[n:]
	}
	return ret
}

func TestUnmarshalVectorZeroDimensions(t *testing.T) {
	info := VectorType{
		NativeType: NewCustomType(protoVersion4, TypeCustom, apacheCassandraTypePrefix+"VectorType"),
		SubType:    NativeType{proto: protoVersion4, typ: TypeFloat},
		Dimensions: 0,
	}

	t.Run("nil_data", func(t *testing.T) {
		var result []float32
		if err := unmarshalVector(info, nil, &result); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("empty_data", func(t *testing.T) {
		var result []float32
		if err := unmarshalVector(info, []byte{}, &result); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result == nil {
			t.Fatal("expected non-nil empty slice")
		}
		if len(result) != 0 {
			t.Fatalf("expected len 0, got %d", len(result))
		}
	})

	t.Run("nonempty_data_errors", func(t *testing.T) {
		var result []float32
		err := unmarshalVector(info, []byte{0x01, 0x02}, &result)
		if err == nil {
			t.Fatal("expected error for non-empty data with 0 dimensions")
		}
		if !strings.Contains(err.Error(), "0-dimension") {
			t.Fatalf("expected error mentioning 0-dimension, got: %v", err)
		}
	})

	t.Run("empty_data_into_zero_length_array", func(t *testing.T) {
		var result [0]float32
		if err := unmarshalVector(info, []byte{}, &result); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("empty_data_into_nonzero_length_array_errors", func(t *testing.T) {
		var result [5]float32
		err := unmarshalVector(info, []byte{}, &result)
		if err == nil {
			t.Fatal("expected error for 0-dimension vector into non-zero-length array")
		}
		if !strings.Contains(err.Error(), "array of size 5") {
			t.Fatalf("expected error mentioning array size, got: %v", err)
		}
	})

	t.Run("empty_data_into_interface", func(t *testing.T) {
		var result any
		if err := unmarshalVector(info, []byte{}, &result); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

// TestNativeNewWithErrorConsistentWithGoType verifies that the fast-path type mapping
// in NativeType.NewWithError() stays consistent with the canonical goType() mapping.
// This guards against future changes to one mapping that forget to update the other.
func TestNativeNewWithErrorConsistentWithGoType(t *testing.T) {
	// All NativeType type codes that goType handles (excluding collection/tuple/UDT
	// which are separate TypeInfo implementations).
	nativeTypes := []Type{
		TypeVarchar, TypeAscii, TypeText, TypeInet,
		TypeBigInt, TypeCounter,
		TypeTime,
		TypeTimestamp,
		TypeBlob,
		TypeBoolean,
		TypeFloat,
		TypeDouble,
		TypeInt,
		TypeSmallInt,
		TypeTinyInt,
		TypeDecimal,
		TypeUUID, TypeTimeUUID,
		TypeVarint,
		TypeDate,
		TypeDuration,
	}

	for _, typ := range nativeTypes {
		nt := NativeType{typ: typ, proto: protoVersion4}

		// Get the fast-path result from NewWithError
		fastVal, err := nt.NewWithError()
		if err != nil {
			t.Errorf("NewWithError(%s): unexpected error: %v", typ, err)
			continue
		}

		// Get the canonical type from goType
		canonicalType, err := goType(nt)
		if err != nil {
			t.Errorf("goType(%s): unexpected error: %v", typ, err)
			continue
		}

		// NewWithError returns a pointer (reflect.New(typ).Interface()), so the
		// underlying type is reflect.TypeOf(val).Elem()
		fastType := reflect.TypeOf(fastVal)
		if fastType.Kind() != reflect.Ptr {
			t.Errorf("NewWithError(%s): expected pointer, got %s", typ, fastType.Kind())
			continue
		}
		fastElemType := fastType.Elem()

		if fastElemType != canonicalType {
			t.Errorf("NewWithError(%s) fast-path type %s does not match goType() canonical type %s",
				typ, fastElemType, canonicalType)
		}
	}
}

// TestCollectionNewWithErrorConsistentWithGoType verifies that the fast-path type mapping
// in CollectionType.NewWithError() stays consistent with the canonical goType() mapping.
func TestCollectionNewWithErrorConsistentWithGoType(t *testing.T) {
	elemTypes := []Type{
		TypeInt, TypeBigInt, TypeCounter,
		TypeText, TypeVarchar, TypeAscii,
		TypeBoolean,
		TypeFloat, TypeDouble,
		TypeUUID, TypeTimeUUID,
		TypeTimestamp, TypeDate,
		TypeSmallInt, TypeTinyInt,
		TypeBlob,
	}

	// Test list and set types
	for _, collTyp := range []Type{TypeList, TypeSet} {
		for _, elemTyp := range elemTypes {
			ct := CollectionType{
				NativeType: NativeType{typ: collTyp, proto: protoVersion4},
				Elem:       NativeType{typ: elemTyp, proto: protoVersion4},
			}

			fastVal, err := ct.NewWithError()
			if err != nil {
				t.Errorf("NewWithError(%s<%s>): unexpected error: %v", collTyp, elemTyp, err)
				continue
			}

			canonicalType, err := goType(ct)
			if err != nil {
				t.Errorf("goType(%s<%s>): unexpected error: %v", collTyp, elemTyp, err)
				continue
			}

			fastType := reflect.TypeOf(fastVal)
			if fastType.Kind() != reflect.Ptr {
				t.Errorf("NewWithError(%s<%s>): expected pointer, got %s", collTyp, elemTyp, fastType.Kind())
				continue
			}

			if fastType.Elem() != canonicalType {
				t.Errorf("NewWithError(%s<%s>) fast-path type %s does not match goType() canonical type %s",
					collTyp, elemTyp, fastType.Elem(), canonicalType)
			}
		}
	}

	// Test map types with common key/value combinations
	keyTypes := []Type{TypeText, TypeVarchar, TypeInt}
	valTypes := []Type{
		TypeInt, TypeBigInt,
		TypeText, TypeVarchar,
		TypeBoolean,
		TypeFloat, TypeDouble,
		TypeUUID,
	}

	for _, keyTyp := range keyTypes {
		for _, valTyp := range valTypes {
			ct := CollectionType{
				NativeType: NativeType{typ: TypeMap, proto: protoVersion4},
				Key:        NativeType{typ: keyTyp, proto: protoVersion4},
				Elem:       NativeType{typ: valTyp, proto: protoVersion4},
			}

			fastVal, err := ct.NewWithError()
			if err != nil {
				t.Errorf("NewWithError(map<%s, %s>): unexpected error: %v", keyTyp, valTyp, err)
				continue
			}

			canonicalType, err := goType(ct)
			if err != nil {
				t.Errorf("goType(map<%s, %s>): unexpected error: %v", keyTyp, valTyp, err)
				continue
			}

			fastType := reflect.TypeOf(fastVal)
			if fastType.Kind() != reflect.Ptr {
				t.Errorf("NewWithError(map<%s, %s>): expected pointer, got %s", keyTyp, valTyp, fastType.Kind())
				continue
			}

			if fastType.Elem() != canonicalType {
				t.Errorf("NewWithError(map<%s, %s>) fast-path type %s does not match goType() canonical type %s",
					keyTyp, valTyp, fastType.Elem(), canonicalType)
			}
		}
	}
}

// TestUnmarshalListReflect_NegativeSize_ReturnsError guards against a
// malformed frame with a negative list-count header reaching
// reflect.MakeSlice, which panics on negative len. Uses a named slice type
// to force the generic reflect path (the fast path's readListHeader already
// rejects negative counts before this point).
func TestUnmarshalListReflect_NegativeSize_ReturnsError(t *testing.T) {
	t.Parallel()

	type Strings []string
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	data := []byte{0xFF, 0xFF, 0xFF, 0xFF} // count = -1, no elements follow

	var dst Strings
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unmarshalList panicked on negative size instead of returning an error: %v", r)
		}
	}()
	if err := unmarshalList(info, data, &dst); err == nil {
		t.Fatal("expected error for negative list size, got nil")
	}
}

// TestUnmarshalListReflect_OversizedCount_RejectedBeforeAlloc verifies a list
// header claiming far more elements than the buffer could contain is
// rejected before reflect.MakeSlice attempts a huge allocation.
func TestUnmarshalListReflect_OversizedCount_RejectedBeforeAlloc(t *testing.T) {
	t.Parallel()

	type Strings []string
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	// count = 1, but no element bytes follow: even a small count is rejected
	// up front once it exceeds what the remaining buffer could hold, instead
	// of risking a large allocation attempt if this test ever used a huge
	// count and the guard regressed.
	data := []byte{0x00, 0x00, 0x00, 0x01}

	var dst Strings
	err := unmarshalList(info, data, &dst)
	if err == nil {
		t.Fatal("expected error for oversized list count, got nil")
	}
	if err.Error() != "unmarshal list: invalid size 1" {
		t.Fatalf("unexpected error: %v", err)
	}
	if dst != nil {
		t.Fatalf("expected dst to remain nil, got %#v", dst)
	}
}

// TestUnmarshalMapReflect_OversizedCount_RejectedBeforeAlloc verifies a map
// header claiming far more entries than the buffer could contain is rejected
// before reflect.MakeMapWithSize attempts a huge allocation. Uses a named map
// type to force the generic reflect path.
func TestUnmarshalMapReflect_OversizedCount_RejectedBeforeAlloc(t *testing.T) {
	t.Parallel()

	type StringMap map[string]string
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	// count = 1, but no entry bytes follow (same rationale as the list case).
	data := []byte{0x00, 0x00, 0x00, 0x01}

	var dst StringMap
	err := unmarshalMap(info, data, &dst)
	if err == nil {
		t.Fatal("expected error for oversized map count, got nil")
	}
	if err.Error() != "unmarshal map: invalid size 1" {
		t.Fatalf("unexpected error: %v", err)
	}
	if dst != nil {
		t.Fatalf("expected dst to remain nil, got %#v", dst)
	}
}

// TestVectorNewWithErrorConsistentWithGoType verifies that the fast-path type mapping
// in VectorType.NewWithError() stays consistent with the canonical goType() mapping.
func TestVectorNewWithErrorConsistentWithGoType(t *testing.T) {
	subTypes := []Type{
		TypeInt,
		TypeBigInt, TypeCounter,
		TypeText, TypeVarchar, TypeAscii,
		TypeBoolean,
		TypeFloat, TypeDouble,
		TypeUUID, TypeTimeUUID,
		TypeTimestamp, TypeDate,
		TypeSmallInt, TypeTinyInt,
		TypeBlob,
		TypeTime,
	}

	for _, subTyp := range subTypes {
		vt := VectorType{
			NativeType: NewCustomType(protoVersion4, TypeCustom, apacheCassandraTypePrefix+"VectorType"),
			SubType:    NativeType{typ: subTyp, proto: protoVersion4},
			Dimensions: 3,
		}

		fastVal, err := vt.NewWithError()
		if err != nil {
			t.Errorf("NewWithError(vector<%s>): unexpected error: %v", subTyp, err)
			continue
		}

		canonicalType, err := goType(vt)
		if err != nil {
			t.Errorf("goType(vector<%s>): unexpected error: %v", subTyp, err)
			continue
		}

		fastType := reflect.TypeOf(fastVal)
		if fastType.Kind() != reflect.Ptr {
			t.Errorf("NewWithError(vector<%s>): expected pointer, got %s", subTyp, fastType.Kind())
			continue
		}

		if fastType.Elem() != canonicalType {
			t.Errorf("NewWithError(vector<%s>) fast-path type %s does not match goType() canonical type %s",
				subTyp, fastType.Elem(), canonicalType)
		}
	}
}

// buildMapBytes builds the CQL binary wire format for a map with n entries.
// keyFn and valFn produce the raw bytes for each key and value given the entry index.
func buildMapBytes(n int, keyFn, valFn func(i int) []byte) []byte {
	// 4 bytes for the entry count
	size := 4
	for i := 0; i < n; i++ {
		size += 4 + len(keyFn(i)) + 4 + len(valFn(i))
	}
	buf := make([]byte, 0, size)
	buf = append(buf, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	for i := 0; i < n; i++ {
		k := keyFn(i)
		buf = append(buf, byte(len(k)>>24), byte(len(k)>>16), byte(len(k)>>8), byte(len(k)))
		buf = append(buf, k...)
		v := valFn(i)
		buf = append(buf, byte(len(v)>>24), byte(len(v)>>16), byte(len(v)>>8), byte(len(v)))
		buf = append(buf, v...)
	}
	return buf
}

func int64Bytes(v int64) []byte {
	return []byte{byte(v >> 56), byte(v >> 48), byte(v >> 40), byte(v >> 32),
		byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)}
}

func TestUnmarshalMapFastPath(t *testing.T) {
	t.Parallel()

	infoSS := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	infoSI := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
	}
	infoII := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeBigInt},
		Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
	}

	t.Run("nil data sets nil map", func(t *testing.T) {
		var m map[string]string
		if err := unmarshalMap(infoSS, nil, &m); err != nil {
			t.Fatal(err)
		}
		if m != nil {
			t.Fatalf("expected nil map, got %v", m)
		}
	})

	t.Run("empty map", func(t *testing.T) {
		data := buildMapBytes(0, nil, nil)
		var m map[string]string
		if err := unmarshalMap(infoSS, data, &m); err != nil {
			t.Fatal(err)
		}
		if len(m) != 0 {
			t.Fatalf("expected empty map, got %v", m)
		}
	})

	t.Run("map[string]string correctness", func(t *testing.T) {
		data := buildMapBytes(3,
			func(i int) []byte { return []byte(fmt.Sprintf("k%d", i)) },
			func(i int) []byte { return []byte(fmt.Sprintf("v%d", i)) },
		)
		var fast map[string]string
		if err := unmarshalMap(infoSS, data, &fast); err != nil {
			t.Fatal(err)
		}
		expected := map[string]string{"k0": "v0", "k1": "v1", "k2": "v2"}
		if !reflect.DeepEqual(fast, expected) {
			t.Fatalf("got %v, want %v", fast, expected)
		}
	})

	t.Run("map[string]int64 correctness", func(t *testing.T) {
		data := buildMapBytes(3,
			func(i int) []byte { return []byte(fmt.Sprintf("k%d", i)) },
			func(i int) []byte { return int64Bytes(int64(i * 10)) },
		)
		var fast map[string]int64
		if err := unmarshalMap(infoSI, data, &fast); err != nil {
			t.Fatal(err)
		}
		expected := map[string]int64{"k0": 0, "k1": 10, "k2": 20}
		if !reflect.DeepEqual(fast, expected) {
			t.Fatalf("got %v, want %v", fast, expected)
		}
	})

	t.Run("map[int64]int64 correctness", func(t *testing.T) {
		data := buildMapBytes(3,
			func(i int) []byte { return int64Bytes(int64(i)) },
			func(i int) []byte { return int64Bytes(int64(i * 100)) },
		)
		var fast map[int64]int64
		if err := unmarshalMap(infoII, data, &fast); err != nil {
			t.Fatal(err)
		}
		expected := map[int64]int64{0: 0, 1: 100, 2: 200}
		if !reflect.DeepEqual(fast, expected) {
			t.Fatalf("got %v, want %v", fast, expected)
		}
	})

	t.Run("null value decoded as zero", func(t *testing.T) {
		// Build a map with one entry where value is null (size = -1)
		buf := []byte{
			0, 0, 0, 1, // n=1
			0, 0, 0, 3, 'k', 'e', 'y', // key = "key"
			0xff, 0xff, 0xff, 0xff, // value size = -1 (null)
		}
		var m map[string]int64
		if err := unmarshalMap(infoSI, buf, &m); err != nil {
			t.Fatal(err)
		}
		if v, ok := m["key"]; !ok || v != 0 {
			t.Fatalf("expected key→0, got key→%d (ok=%v)", v, ok)
		}
	})

	t.Run("truncated data returns error", func(t *testing.T) {
		buf := []byte{0, 0, 0, 1, 0, 0} // n=1 but truncated key
		var m map[string]string
		err := unmarshalMap(infoSS, buf, &m)
		if err == nil {
			t.Fatal("expected error on truncated data")
		}
	})

	t.Run("fallthrough to reflect for mismatched types", func(t *testing.T) {
		// *map[string]string with TypeBigInt elem should fall through to reflect
		data := buildMapBytes(1,
			func(i int) []byte { return []byte("key") },
			func(i int) []byte { return int64Bytes(42) },
		)
		infoMismatch := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
			Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
			Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
		}
		// The fast path must NOT claim this mismatched elem type (BigInt, not a
		// string), so it has to report handled == false and let the generic
		// reflect path take over. Asserting this protects the dispatch logic.
		var m map[string]string
		handled, err := unmarshalMapFast(infoMismatch, data, &m)
		if err != nil {
			t.Fatalf("unexpected fast-path error: %v", err)
		}
		if handled {
			t.Fatal("expected mismatched elem type to skip the fast path")
		}

		_ = unmarshalMap(infoMismatch, data, &m) // keep the panic-smoke test
	})

	t.Run("ascii map keys/values are validated via generic path", func(t *testing.T) {
		// A byte > 127 is invalid ASCII. With TypeAscii excluded from the
		// raw-string fast path, this must be rejected by serialization/ascii
		// instead of being silently accepted.
		data := buildMapBytes(1,
			func(i int) []byte { return []byte{0x80} }, // invalid ascii key
			func(i int) []byte { return []byte("v") },
		)
		infoAscii := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
			Key:        NativeType{proto: protoVersion4, typ: TypeAscii},
			Elem:       NativeType{proto: protoVersion4, typ: TypeAscii},
		}

		// Fast path must not claim ascii-typed maps.
		var fm map[string]string
		if handled, _ := unmarshalMapFast(infoAscii, data, &fm); handled {
			t.Fatal("expected ascii map to skip the raw-string fast path")
		}

		// Full Unmarshal (generic path) must reject the invalid byte.
		var m map[string]string
		if err := Unmarshal(infoAscii, data, &m); err == nil {
			t.Fatal("expected error unmarshaling invalid ascii, got nil")
		}
	})
}

// TestUnmarshalMapFastPath_OversizedCount_RejectedBeforeAlloc verifies
// readMapHeader rejects a bogus huge count before make(map[K]V, n) attempts
// a huge allocation.
func TestUnmarshalMapFastPath_OversizedCount_RejectedBeforeAlloc(t *testing.T) {
	t.Parallel()

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	data := []byte{0x3F, 0xFF, 0xFF, 0xFF} // count ~1 billion, no data follows

	var dst map[string]string
	if err := unmarshalMap(info, data, &dst); err == nil {
		t.Fatal("expected error for oversized map count, got nil")
	}
}

// namedStrStrMap is a named map type. Because Go type switches match concrete
// types exactly, unmarshalMapFast does NOT recognise it, so unmarshaling into
// it exercises the generic reflect path. This lets us assert that the fast
// path and the generic path agree byte-for-byte on identical wire data.
type namedStrStrMap map[string]string
type namedStrI64Map map[string]int64
type namedI64I64Map map[int64]int64

// TestUnmarshalMapFastVsReflect is a differential test: for the same wire
// bytes it unmarshals via the fast path (concrete map type) and via the
// generic reflect path (named map type) and requires identical results.
// The fast path must report the same type in decode diagnostics as the generic
// path and keep the scalar decoder error reachable through the error chain.
func TestUnmarshalMapFastPath_DiagnosticsMatchGeneric(t *testing.T) {
	t.Parallel()

	type myInt64 int64
	short := func(i int) []byte { return []byte{1, 2, 3, 4} } // 4 bytes: invalid for bigint/counter, int32 needs 4 but not 3
	key := func(i int) []byte { return []byte("k") }

	t.Run("counter value keeps counter diagnostic", func(t *testing.T) {
		info := CollectionType{NativeType: NewNativeType(4, TypeMap), Key: NewNativeType(4, TypeVarchar), Elem: NewNativeType(4, TypeCounter)}
		data := buildMapBytes(1, key, short)

		var fast map[string]int64
		fastErr := Unmarshal(info, data, &fast)
		var generic map[string]myInt64
		genericErr := Unmarshal(info, data, &generic)
		if fastErr == nil || genericErr == nil {
			t.Fatalf("expected errors, got fast=%v generic=%v", fastErr, genericErr)
		}
		if !strings.Contains(fastErr.Error(), "failed to unmarshal counter") {
			t.Errorf("fast path error %q should mention counter", fastErr)
		}
		if !strings.Contains(genericErr.Error(), "failed to unmarshal counter") {
			t.Errorf("generic path error %q should mention counter", genericErr)
		}
	})

	t.Run("decoder error is the UnmarshalError cause", func(t *testing.T) {
		info := CollectionType{NativeType: NewNativeType(4, TypeMap), Key: NewNativeType(4, TypeVarchar), Elem: NewNativeType(4, TypeInt)}
		data := buildMapBytes(1, key, func(int) []byte { return []byte{1, 2, 3} })

		var m map[string]int32
		err := Unmarshal(info, data, &m)
		var ue UnmarshalError
		if !errors.As(err, &ue) || ue.Cause() == nil {
			t.Fatalf("want UnmarshalError with non-nil cause, got %#v", err)
		}
	})
}

func TestUnmarshalMapFastVsReflect(t *testing.T) {
	t.Parallel()

	infoSS := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	infoSI := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
		Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
	}
	infoII := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
		Key:        NativeType{proto: protoVersion4, typ: TypeBigInt},
		Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
	}

	// nullVal returns a -1 (null) length prefix.
	nullPrefix := []byte{0xff, 0xff, 0xff, 0xff}
	withLen := func(b []byte) []byte {
		out := []byte{byte(len(b) >> 24), byte(len(b) >> 16), byte(len(b) >> 8), byte(len(b))}
		return append(out, b...)
	}
	count := func(n int) []byte {
		return []byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}
	}

	t.Run("string/string with null key and null value", func(t *testing.T) {
		// entry0: key "" (len 0), value null
		// entry1: key null, value "v"
		var data []byte
		data = append(data, count(2)...)
		data = append(data, withLen([]byte{})...) // key ""
		data = append(data, nullPrefix...)        // value null
		data = append(data, nullPrefix...)        // key null
		data = append(data, withLen([]byte("v"))...)

		var fast map[string]string
		if err := unmarshalMap(infoSS, data, &fast); err != nil {
			t.Fatalf("fast path: %v", err)
		}
		var slow namedStrStrMap
		if err := unmarshalMap(infoSS, data, &slow); err != nil {
			t.Fatalf("reflect path: %v", err)
		}
		if !reflect.DeepEqual(map[string]string(fast), map[string]string(slow)) {
			t.Fatalf("fast=%v reflect=%v differ", fast, slow)
		}
	})

	t.Run("string/int64 with null value vs reflect", func(t *testing.T) {
		var data []byte
		data = append(data, count(2)...)
		data = append(data, withLen([]byte("a"))...)
		data = append(data, nullPrefix...) // null int64 value
		data = append(data, withLen([]byte("b"))...)
		data = append(data, withLen(int64Bytes(7))...)

		var fast map[string]int64
		if err := unmarshalMap(infoSI, data, &fast); err != nil {
			t.Fatalf("fast: %v", err)
		}
		var slow namedStrI64Map
		if err := unmarshalMap(infoSI, data, &slow); err != nil {
			t.Fatalf("reflect: %v", err)
		}
		if !reflect.DeepEqual(map[string]int64(fast), map[string]int64(slow)) {
			t.Fatalf("fast=%v reflect=%v differ", fast, slow)
		}
	})

	t.Run("int64/int64 duplicate keys keep last vs reflect", func(t *testing.T) {
		// Duplicate key 5 appears twice; map semantics keep the last write.
		var data []byte
		data = append(data, count(2)...)
		data = append(data, withLen(int64Bytes(5))...)
		data = append(data, withLen(int64Bytes(1))...)
		data = append(data, withLen(int64Bytes(5))...)
		data = append(data, withLen(int64Bytes(2))...)

		var fast map[int64]int64
		if err := unmarshalMap(infoII, data, &fast); err != nil {
			t.Fatalf("fast: %v", err)
		}
		var slow namedI64I64Map
		if err := unmarshalMap(infoII, data, &slow); err != nil {
			t.Fatalf("reflect: %v", err)
		}
		if !reflect.DeepEqual(map[int64]int64(fast), map[int64]int64(slow)) {
			t.Fatalf("fast=%v reflect=%v differ", fast, slow)
		}
		if fast[5] != 2 {
			t.Fatalf("expected last-write-wins key 5 -> 2, got %d", fast[5])
		}
	})

	t.Run("nil data agrees", func(t *testing.T) {
		var fast map[string]string
		var slow namedStrStrMap
		if err := unmarshalMap(infoSS, nil, &fast); err != nil {
			t.Fatal(err)
		}
		if err := unmarshalMap(infoSS, nil, &slow); err != nil {
			t.Fatal(err)
		}
		if (fast == nil) != (slow == nil) {
			t.Fatalf("nil disagreement: fast nil=%v reflect nil=%v", fast == nil, slow == nil)
		}
	})

	t.Run("wrong fixed-width value length errors like reflect", func(t *testing.T) {
		// int64 value with 4 bytes (invalid: must be 0 or 8).
		var data []byte
		data = append(data, count(1)...)
		data = append(data, withLen([]byte("k"))...)
		data = append(data, withLen([]byte{0, 0, 0, 1})...) // 4-byte int64 -> invalid

		var fast map[string]int64
		errFast := unmarshalMap(infoSI, data, &fast)
		var slow namedStrI64Map
		errSlow := unmarshalMap(infoSI, data, &slow)
		if (errFast == nil) != (errSlow == nil) {
			t.Fatalf("error disagreement: fast=%v reflect=%v", errFast, errSlow)
		}
	})
}

func BenchmarkUnmarshalMapStringString(b *testing.B) {
	for _, n := range []int{10, 100} {
		data := buildMapBytes(n,
			func(i int) []byte { return []byte(fmt.Sprintf("key-%04d", i)) },
			func(i int) []byte { return []byte(fmt.Sprintf("value-%04d", i)) },
		)
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
			Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
			Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
		}

		b.Run(fmt.Sprintf("fast/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest map[string]string
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("reflect/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest namedStrStrMap
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmarshalMapStringInt64(b *testing.B) {
	for _, n := range []int{10, 100} {
		data := buildMapBytes(n,
			func(i int) []byte { return []byte(fmt.Sprintf("key-%04d", i)) },
			func(i int) []byte { return int64Bytes(int64(i)) },
		)
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
			Key:        NativeType{proto: protoVersion4, typ: TypeVarchar},
			Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
		}

		b.Run(fmt.Sprintf("fast/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest map[string]int64
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("reflect/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest namedStrI64Map
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkUnmarshalMapInt64Int64(b *testing.B) {
	for _, n := range []int{10, 100} {
		data := buildMapBytes(n,
			func(i int) []byte { return int64Bytes(int64(i)) },
			func(i int) []byte { return int64Bytes(int64(i * 100)) },
		)
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeMap},
			Key:        NativeType{proto: protoVersion4, typ: TypeBigInt},
			Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
		}

		b.Run(fmt.Sprintf("fast/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest map[int64]int64
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("reflect/elems=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var dest namedI64I64Map
				if err := unmarshalMap(info, data, &dest); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func buildTimestampBytes(msec int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(msec))
	return b
}

func buildDateBytes(daysSinceEpoch int32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(int64(daysSinceEpoch)+(1<<31)))
	return b
}

func TestUnmarshalListFastPath(t *testing.T) {
	t.Parallel()

	// Test []string with TypeVarchar
	t.Run("string", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
		}
		data := buildCQLList([]byte("hello"), []byte("world"), []byte(""))
		var dst []string
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 3 || dst[0] != "hello" || dst[1] != "world" || dst[2] != "" {
			t.Fatalf("got %v", dst)
		}
	})

	// Test []int64 with TypeBigInt
	t.Run("int64", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeBigInt},
		}
		data := buildCQLList(
			[]byte{0, 0, 0, 0, 0, 0, 0, 42},
			[]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE},
		)
		var dst []int64
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 2 || dst[0] != 42 || dst[1] != -2 {
			t.Fatalf("got %v", dst)
		}
	})

	// Test []int32 with TypeInt
	t.Run("int32", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
		}
		data := buildCQLList([]byte{0, 0, 0, 7}, []byte{0xFF, 0xFF, 0xFF, 0xFF})
		var dst []int32
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 2 || dst[0] != 7 || dst[1] != -1 {
			t.Fatalf("got %v", dst)
		}
	})

	// Test []float64 with TypeDouble
	t.Run("float64", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeDouble},
		}
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, math.Float64bits(3.14))
		data := buildCQLList(b)
		var dst []float64
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 1 || dst[0] != 3.14 {
			t.Fatalf("got %v", dst)
		}
	})

	// Test []bool with TypeBoolean
	t.Run("bool", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeBoolean},
		}
		data := buildCQLList([]byte{1}, []byte{0})
		var dst []bool
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 2 || dst[0] != true || dst[1] != false {
			t.Fatalf("got %v", dst)
		}
	})

	// Test nil data
	t.Run("nil_data", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
		}
		var dst []string
		dst = []string{"existing"}
		if err := unmarshalList(info, nil, &dst); err != nil {
			t.Fatal(err)
		}
		if dst != nil {
			t.Fatalf("expected nil, got %v", dst)
		}
	})

	// Test []int16 with TypeSmallInt
	t.Run("int16", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeSmallInt},
		}
		data := buildCQLList([]byte{0, 42}, []byte{0xFF, 0xFE})
		var dst []int16
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 2 || dst[0] != 42 || dst[1] != -2 {
			t.Fatalf("got %v", dst)
		}
	})

	// Test []time.Time with TypeTimestamp
	t.Run("time_timestamp", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeTimestamp},
		}
		var tv int64 = 1700000000000
		b := buildTimestampBytes(tv)
		data := buildCQLListWithNulls(b, nil)
		var dst []time.Time
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 2 {
			t.Fatalf("got len %d", len(dst))
		}
		expected := time.UnixMilli(tv).UTC()
		if !dst[0].Equal(expected) {
			t.Fatalf("expected %v, got %v", expected, dst[0])
		}
		if !dst[1].IsZero() {
			t.Fatalf("expected zero time for null element, got %v", dst[1])
		}
	})

	// Test []time.Time with TypeDate
	t.Run("time_date", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeDate},
		}
		data := buildCQLList(buildDateBytes(19676))
		var dst []time.Time
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 1 {
			t.Fatalf("got len %d", len(dst))
		}
		expected := time.UnixMilli(int64(19676) * 86400000).UTC()
		if !dst[0].Equal(expected) {
			t.Fatalf("expected %v, got %v", expected, dst[0])
		}
	})

	// Test []UUID with TypeUUID
	t.Run("uuid", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeUUID},
		}
		u := MustRandomUUID()
		data := buildCQLListWithNulls(u[:], nil, make([]byte, 16), []byte{})
		var dst []UUID
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 4 {
			t.Fatalf("got len %d", len(dst))
		}
		if dst[0] != u {
			t.Fatalf("expected %v, got %v", u, dst[0])
		}
		if dst[1] != (UUID{}) {
			t.Fatalf("expected zero UUID for null element, got %v", dst[1])
		}
		if dst[2] != (UUID{}) {
			t.Fatalf("expected zero UUID for a present, all-zero 16-byte element, got %v", dst[2])
		}
		if dst[3] != (UUID{}) {
			t.Fatalf("expected zero UUID for a true zero-length element, got %v", dst[3])
		}
	})

	// Test []UUID with TypeTimeUUID
	t.Run("timeuuid", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeTimeUUID},
		}
		u := MustRandomUUID()
		data := buildCQLList(u[:])
		var dst []UUID
		if err := unmarshalList(info, data, &dst); err != nil {
			t.Fatal(err)
		}
		if len(dst) != 1 || dst[0] != u {
			t.Fatalf("got %v", dst)
		}
	})

	// A malformed frame advertising a huge element count must be rejected by
	// the size guard before the fast path allocates a slice of that size.
	// Asserting the specific "invalid size" message ensures the guard path is
	// exercised rather than the later per-element EOF check (which would only
	// fire after a multi-GB allocation).
	t.Run("rejects bogus huge count", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
		}
		// count = 1<<30 but only a few payload bytes follow.
		data := make([]byte, 0, 8)
		count := make([]byte, 4)
		binary.BigEndian.PutUint32(count, 1<<30)
		data = append(data, count...)
		data = append(data, 0, 0, 0, 1, 'x') // one tiny element, nowhere near 1<<30
		var dst []string
		err := unmarshalList(info, data, &dst)
		if err == nil {
			t.Fatalf("expected error for bogus huge count, got dst=%v (len %d)", dst, len(dst))
		}
		if !strings.Contains(err.Error(), "invalid size") {
			t.Fatalf("expected size-guard error, got: %v", err)
		}
	})

	// TypeAscii []string must skip the raw-string fast path so the generic path
	// can validate ASCII payloads (bytes > 127 are invalid). Otherwise the fast
	// path's string(elem) would silently accept invalid data, diverging from the
	// generic path.
	t.Run("ascii skips fast path and validates", func(t *testing.T) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeAscii},
		}

		var fast []string
		if err := unmarshalListFast(info, buildCQLList([]byte("ok")), &fast); err != errFastPathNotApplicable {
			t.Fatalf("expected ascii to skip the fast path, got err=%v", err)
		}

		var bad []string
		if err := unmarshalList(info, buildCQLList([]byte{0x80}), &bad); err == nil {
			t.Fatalf("expected error unmarshaling invalid ascii, got %v", bad)
		}

		var good []string
		if err := unmarshalList(info, buildCQLList([]byte("hi"), []byte("")), &good); err != nil {
			t.Fatalf("unexpected error for valid ascii: %v", err)
		}
		if len(good) != 2 || good[0] != "hi" || good[1] != "" {
			t.Fatalf("got %v", good)
		}
	})
}

// TestUnmarshalListTime_NullSlotsCleared verifies []time.Time (timestamp)
// decodes null slots to the zero time.
func TestUnmarshalListTime_NullSlotsCleared(t *testing.T) {
	wire := buildCQLListWithNulls(nil, buildTimestampBytes(1700000000000), nil)
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeTimestamp},
	}

	ghost := time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC)
	dst := make([]time.Time, 0, 4)
	dst = append(dst, ghost, ghost, ghost, ghost)

	if err := unmarshalList(info, wire, &dst); err != nil {
		t.Fatal(err)
	}
	if len(dst) != 3 {
		t.Fatalf("expected length 3, got %d", len(dst))
	}
	if !dst[0].IsZero() {
		t.Errorf("expected dst[0]=zero time (null slot), got %v", dst[0])
	}
	if !dst[1].Equal(time.UnixMilli(1700000000000).UTC()) {
		t.Errorf("expected dst[1]=1700000000000ms, got %v", dst[1])
	}
	if !dst[2].IsZero() {
		t.Errorf("expected dst[2]=zero time (null slot), got %v", dst[2])
	}
}

// Named slice types used by TestUnmarshalListFastPathMatchesReflect to force
// the generic reflection path while preserving the element Go type.
type (
	namedStrings  []string
	namedInt64s   []int64
	namedInt32s   []int32
	namedInts     []int
	namedInt16s   []int16
	namedBools    []bool
	namedBlobs    [][]byte
	namedFloat32s []float32
	namedFloat64s []float64
	namedTimes    []time.Time
	namedUUIDs    []UUID
)

// TestUnmarshalListFastPathMatchesReflect is a differential test: for every
// supported concrete slice type it decodes the SAME wire bytes through both
// the fast path (concrete *[]T destination) and the generic reflect path (a
// pointer to a named slice type with the same element type, which bypasses
// the concrete type switch) and asserts the results are identical.
// This is the strongest guarantee that the fast path introduces no behavioral
// regression, especially for nulls, empty lists and edge values.
func TestUnmarshalListFastPathMatchesReflect(t *testing.T) {
	t.Parallel()

	mk := func(typ Type) CollectionType {
		return CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: typ},
		}
	}

	// For each case, dst returns a pointer to a concrete slice (fast path) and
	// named returns a pointer to a NAMED slice type with the SAME element type
	// (which bypasses the concrete type switch and forces the reflect path,
	// while preserving the element Go type so the comparison is apples-to-apples).
	cases := []struct {
		name  string
		info  CollectionType
		data  []byte
		dst   func() any
		named func() any
	}{
		{
			name:  "string with null and empty element",
			info:  mk(TypeVarchar),
			data:  buildCQLListWithNulls([]byte("a"), nil, []byte("")),
			dst:   func() any { return new([]string) },
			named: func() any { return new(namedStrings) },
		},
		{
			name:  "string empty list",
			info:  mk(TypeVarchar),
			data:  buildCQLList(),
			dst:   func() any { return new([]string) },
			named: func() any { return new(namedStrings) },
		},
		{
			name:  "int64 with null element",
			info:  mk(TypeBigInt),
			data:  buildCQLListWithNulls([]byte{0, 0, 0, 0, 0, 0, 0, 9}, nil),
			dst:   func() any { return new([]int64) },
			named: func() any { return new(namedInt64s) },
		},
		{
			name:  "int32 with null element",
			info:  mk(TypeInt),
			data:  buildCQLListWithNulls([]byte{0, 0, 0, 5}, nil),
			dst:   func() any { return new([]int32) },
			named: func() any { return new(namedInt32s) },
		},
		{
			// unmarshalListInt is the only list decoder reached via the
			// explicit pre-dispatch in unmarshalList for a plain *[]int
			// destination, and it special-cases n==0 (see Fix #7); this case
			// guards that its behavior stays identical to the reflect path.
			name:  "int with null element",
			info:  mk(TypeInt),
			data:  buildCQLListWithNulls([]byte{0, 0, 0, 5}, nil),
			dst:   func() any { return new([]int) },
			named: func() any { return new(namedInts) },
		},
		{
			name:  "int empty list",
			info:  mk(TypeInt),
			data:  buildCQLList(),
			dst:   func() any { return new([]int) },
			named: func() any { return new(namedInts) },
		},
		{
			name:  "int16 with null element",
			info:  mk(TypeSmallInt),
			data:  buildCQLListWithNulls([]byte{0, 5}, nil),
			dst:   func() any { return new([]int16) },
			named: func() any { return new(namedInt16s) },
		},
		{
			name:  "int8 with null element",
			info:  mk(TypeTinyInt),
			data:  buildCQLListWithNulls([]byte{0x7F}, nil),
			dst:   func() any { return new([]int8) },
			named: func() any { return new(namedInt8s) },
		},
		{
			name:  "int8 negative and empty elements",
			info:  mk(TypeTinyInt),
			data:  buildCQLListWithNulls([]byte{0x80}, []byte{}),
			dst:   func() any { return new([]int8) },
			named: func() any { return new(namedInt8s) },
		},
		{
			name:  "int8 empty list",
			info:  mk(TypeTinyInt),
			data:  buildCQLList(),
			dst:   func() any { return new([]int8) },
			named: func() any { return new(namedInt8s) },
		},
		{
			name:  "bool with null element",
			info:  mk(TypeBoolean),
			data:  buildCQLListWithNulls([]byte{1}, nil),
			dst:   func() any { return new([]bool) },
			named: func() any { return new(namedBools) },
		},
		{
			name:  "blob with null and empty element",
			info:  mk(TypeBlob),
			data:  buildCQLListWithNulls([]byte{0xDE, 0xAD}, nil, []byte{}),
			dst:   func() any { return new([][]byte) },
			named: func() any { return new(namedBlobs) },
		},
		{
			name:  "float32",
			info:  mk(TypeFloat),
			data:  buildCQLList([]byte{0x40, 0x49, 0x0f, 0xdb}),
			dst:   func() any { return new([]float32) },
			named: func() any { return new(namedFloat32s) },
		},
		{
			name:  "float64",
			info:  mk(TypeDouble),
			data:  buildCQLList([]byte{0x40, 0x09, 0x21, 0xfb, 0x54, 0x44, 0x2d, 0x18}),
			dst:   func() any { return new([]float64) },
			named: func() any { return new(namedFloat64s) },
		},
		{
			name:  "counter into int64",
			info:  mk(TypeCounter),
			data:  buildCQLList([]byte{0, 0, 0, 0, 0, 0, 0, 7}),
			dst:   func() any { return new([]int64) },
			named: func() any { return new(namedInt64s) },
		},
		{
			name:  "timestamp with null element",
			info:  mk(TypeTimestamp),
			data:  buildCQLListWithNulls(buildTimestampBytes(1700000000000), nil),
			dst:   func() any { return new([]time.Time) },
			named: func() any { return new(namedTimes) },
		},
		{
			name:  "timestamp empty list",
			info:  mk(TypeTimestamp),
			data:  buildCQLList(),
			dst:   func() any { return new([]time.Time) },
			named: func() any { return new(namedTimes) },
		},
		{
			name:  "date with null element",
			info:  mk(TypeDate),
			data:  buildCQLListWithNulls(buildDateBytes(19676), nil),
			dst:   func() any { return new([]time.Time) },
			named: func() any { return new(namedTimes) },
		},
		{
			name:  "uuid with null and empty elements",
			info:  mk(TypeUUID),
			data:  buildCQLListWithNulls([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, nil, make([]byte, 16)),
			dst:   func() any { return new([]UUID) },
			named: func() any { return new(namedUUIDs) },
		},
		{
			name:  "timeuuid",
			info:  mk(TypeTimeUUID),
			data:  buildCQLListWithNulls([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}),
			dst:   func() any { return new([]UUID) },
			named: func() any { return new(namedUUIDs) },
		},
		{
			name:  "uuid empty list",
			info:  mk(TypeUUID),
			data:  buildCQLList(),
			dst:   func() any { return new([]UUID) },
			named: func() any { return new(namedUUIDs) },
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// Fast path: concrete typed destination.
			fastPtr := tc.dst()
			if err := unmarshalList(tc.info, tc.data, fastPtr); err != nil {
				t.Fatalf("fast path error: %v", err)
			}
			fast := reflect.ValueOf(fastPtr).Elem()

			// Generic path: a named slice type with the same element type
			// bypasses the concrete fast-path switch and forces reflection.
			genPtr := tc.named()
			if err := unmarshalList(tc.info, tc.data, genPtr); err != nil {
				t.Fatalf("reflect path error: %v", err)
			}
			gen := reflect.ValueOf(genPtr).Elem()

			// Compare element-by-element (and length / nilness) since the static
			// types differ (named vs unnamed) but the underlying data must match.
			if fast.IsNil() != gen.IsNil() {
				t.Fatalf("nilness mismatch: fast nil=%v reflect nil=%v", fast.IsNil(), gen.IsNil())
			}
			if fast.Len() != gen.Len() {
				t.Fatalf("length mismatch: fast=%d reflect=%d", fast.Len(), gen.Len())
			}
			for i := 0; i < fast.Len(); i++ {
				if !reflect.DeepEqual(fast.Index(i).Interface(), gen.Index(i).Interface()) {
					t.Fatalf("element %d mismatch: fast=%#v reflect=%#v",
						i, fast.Index(i).Interface(), gen.Index(i).Interface())
				}
			}
		})
	}
}

// TestUnmarshalListNamedTypeFallsBackToReflect verifies that named slice types
// (e.g. type Strings []string) do NOT match the concrete fast-path type switch
// and are handled correctly by the generic reflection path. A wrong type
// assertion here would silently corrupt data.
func TestUnmarshalListNamedTypeFallsBackToReflect(t *testing.T) {
	t.Parallel()

	type Strings []string
	type Ints []int32

	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
	}
	data := buildCQLList([]byte("x"), []byte("y"))

	var named Strings
	if err := unmarshalList(info, data, &named); err != nil {
		t.Fatal(err)
	}
	if len(named) != 2 || named[0] != "x" || named[1] != "y" {
		t.Fatalf("named []string fallback failed: %#v", named)
	}

	infoI := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}
	dataI := buildCQLList([]byte{0, 0, 0, 11})
	var namedI Ints
	if err := unmarshalList(infoI, dataI, &namedI); err != nil {
		t.Fatal(err)
	}
	if len(namedI) != 1 || namedI[0] != 11 {
		t.Fatalf("named []int32 fallback failed: %#v", namedI)
	}
}

// TestUnmarshalListFastPathWrongElementSize verifies the fast path rejects
// elements whose length does not match the fixed-width element type, instead
// of silently producing corrupt values.
func TestUnmarshalListFastPathWrongElementSize(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		typ  Type
		data []byte
		dst  any
	}{
		{"int64 wrong size", TypeBigInt, buildCQLList([]byte{0, 0, 0, 1}), new([]int64)},
		{"int32 wrong size", TypeInt, buildCQLList([]byte{0, 0, 0, 0, 0}), new([]int32)},
		{"int16 wrong size", TypeSmallInt, buildCQLList([]byte{0, 0, 0}), new([]int16)},
		{"float32 wrong size", TypeFloat, buildCQLList([]byte{0, 0, 0, 0, 0}), new([]float32)},
		{"float64 wrong size", TypeDouble, buildCQLList([]byte{0, 0}), new([]float64)},
		{"bool wrong size", TypeBoolean, buildCQLList([]byte{1, 2}), new([]bool)},
		{"timestamp wrong size", TypeTimestamp, buildCQLList([]byte{0, 0, 0, 0}), new([]time.Time)},
		{"date wrong size", TypeDate, buildCQLList([]byte{0, 0, 0, 0, 0}), new([]time.Time)},
		{"uuid wrong size (too short)", TypeUUID, buildCQLList(make([]byte, 15)), new([]UUID)},
		{"uuid wrong size (too long)", TypeUUID, buildCQLList(make([]byte, 17)), new([]UUID)},
		{"timeuuid wrong size (too short)", TypeTimeUUID, buildCQLList(make([]byte, 15)), new([]UUID)},
		{"timeuuid wrong size (too long)", TypeTimeUUID, buildCQLList(make([]byte, 17)), new([]UUID)},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			info := CollectionType{
				NativeType: NativeType{proto: protoVersion4, typ: TypeList},
				Elem:       NativeType{proto: protoVersion4, typ: tc.typ},
			}
			if err := unmarshalList(info, tc.data, tc.dst); err == nil {
				t.Fatalf("expected error for %s, got none (dst=%#v)", tc.name,
					reflect.ValueOf(tc.dst).Elem().Interface())
			}
		})
	}
}

// TestUnmarshalListFastPathElemTypeMismatch verifies that a concrete slice
// destination whose Go type does not match the CQL element type falls back to
// the generic path (which performs the proper validation) rather than decoding
// through an incorrect fast path.
func TestUnmarshalListFastPathElemTypeMismatch(t *testing.T) {
	t.Parallel()

	// *[]string but element type is Int: fast path must decline (return
	// errFastPathNotApplicable) and the generic path then reports a type error.
	info := CollectionType{
		NativeType: NativeType{proto: protoVersion4, typ: TypeList},
		Elem:       NativeType{proto: protoVersion4, typ: TypeInt},
	}
	if err := unmarshalListFast(info, buildCQLList([]byte{0, 0, 0, 1}), new([]string)); err != errFastPathNotApplicable {
		t.Fatalf("expected errFastPathNotApplicable, got %v", err)
	}

	// *[]int64 but element type is Int (4 bytes): must decline, not misdecode.
	if err := unmarshalListFast(info, buildCQLList([]byte{0, 0, 0, 1}), new([]int64)); err != errFastPathNotApplicable {
		t.Fatalf("expected errFastPathNotApplicable, got %v", err)
	}
}

func BenchmarkUnmarshalList(b *testing.B) {
	// Build a list of 100 strings
	strElems := make([][]byte, 100)
	for i := range strElems {
		strElems[i] = []byte(fmt.Sprintf("element_%03d", i))
	}
	strData := buildCQLList(strElems...)

	b.Run("string", func(b *testing.B) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeVarchar},
		}
		b.Run("reflect", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst any
				if err := unmarshalList(info, strData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("fast_path", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst []string
				if err := unmarshalList(info, strData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	timestampElems := make([][]byte, 100)
	for i := range timestampElems {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(i*1000000))
		timestampElems[i] = b
	}
	timestampData := buildCQLList(timestampElems...)

	b.Run("timestamp", func(b *testing.B) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeTimestamp},
		}
		b.Run("reflect", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst any
				if err := unmarshalList(info, timestampData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("fast_path", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst []time.Time
				if err := unmarshalList(info, timestampData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	uuidElems := make([][]byte, 100)
	for i := range uuidElems {
		b := make([]byte, 16)
		binary.BigEndian.PutUint64(b[0:8], uint64(i))
		binary.BigEndian.PutUint64(b[8:16], uint64(i+1))
		uuidElems[i] = b
	}
	uuidData := buildCQLList(uuidElems...)

	b.Run("uuid", func(b *testing.B) {
		info := CollectionType{
			NativeType: NativeType{proto: protoVersion4, typ: TypeList},
			Elem:       NativeType{proto: protoVersion4, typ: TypeUUID},
		}
		b.Run("reflect", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst any
				if err := unmarshalList(info, uuidData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("fast_path", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var dst []UUID
				if err := unmarshalList(info, uuidData, &dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}
