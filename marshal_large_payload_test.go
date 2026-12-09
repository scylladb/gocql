//go:build all || unit

package gocql

import (
	"bytes"
	"strings"
	"testing"
)

// Payloads above marshalBufMaxCap skip the collection fast paths: a single large
// make was bimodal and page-fault heavy at 1 MiB, and such a payload is copy-bound
// anyway. The generic encoder must produce identical bytes.
func TestCollectionFastPathsDeclineLargePayloads(t *testing.T) {
	type namedStrings []string
	type namedBlobs [][]byte
	type namedMapStrBlob map[string][]byte

	big := strings.Repeat("x", marshalBufMaxCap+1)
	small := "x"

	listText := CollectionType{NativeType: NativeType{proto: protoVersion4, typ: TypeList}, Elem: NativeType{proto: protoVersion4, typ: TypeVarchar}}
	listBlob := CollectionType{NativeType: NativeType{proto: protoVersion4, typ: TypeList}, Elem: NativeType{proto: protoVersion4, typ: TypeBlob}}
	mapBlob := CollectionType{NativeType: NativeType{proto: protoVersion4, typ: TypeMap}, Key: NativeType{proto: protoVersion4, typ: TypeVarchar}, Elem: NativeType{proto: protoVersion4, typ: TypeBlob}}

	cases := []struct {
		name    string
		fast    func() ([]byte, error)
		generic func() ([]byte, error)
		large   bool
	}{
		{"list<text> large", func() ([]byte, error) { return marshalListString([]string{big}) },
			func() ([]byte, error) { return Marshal(listText, namedStrings{big}) }, true},
		{"list<blob> large", func() ([]byte, error) { return marshalListBytes([][]byte{[]byte(big)}) },
			func() ([]byte, error) { return Marshal(listBlob, namedBlobs{[]byte(big)}) }, true},
		{"map<text,blob> large", func() ([]byte, error) { return marshalMapStringBytes(map[string][]byte{"k": []byte(big)}) },
			func() ([]byte, error) { return Marshal(mapBlob, namedMapStrBlob{"k": []byte(big)}) }, true},
		{"list<text> small", func() ([]byte, error) { return marshalListString([]string{small}) },
			func() ([]byte, error) { return Marshal(listText, namedStrings{small}) }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.fast()
			if tc.large && err != errFastPathNotApplicable {
				t.Fatalf("large payload: fast path returned %v, want errFastPathNotApplicable", err)
			}
			if !tc.large && err != nil {
				t.Fatalf("small payload should take the fast path, got %v", err)
			}
		})
	}

	// Through the public entry point the result must match the generic encoder.
	viaMarshal := []struct {
		name    string
		info    TypeInfo
		fast    any
		generic any
	}{
		{"list<text>", listText, []string{big, small}, namedStrings{big, small}},
		{"list<blob>", listBlob, [][]byte{[]byte(big), nil}, namedBlobs{[]byte(big), nil}},
		{"map<text,blob>", mapBlob, map[string][]byte{"k": []byte(big)}, namedMapStrBlob{"k": []byte(big)}},
	}
	for _, tc := range viaMarshal {
		t.Run("Marshal "+tc.name, func(t *testing.T) {
			got, err := Marshal(tc.info, tc.fast)
			if err != nil {
				t.Fatal(err)
			}
			want, err := Marshal(tc.info, tc.generic)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("fast-typed and generic-typed values encode differently (%d vs %d bytes)", len(got), len(want))
			}
		})
	}
}
