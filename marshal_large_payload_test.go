//go:build all || unit

package gocql

import (
	"bytes"
	"strings"
	"testing"
)

// Large payloads take the collection fast paths too: a cutoff at marshalBufMaxCap
// sent many-small-element payloads to the much slower generic encoder (list<uuid>
// went from 16us to 230us at 3,277 elements). The fast paths must still produce
// the generic encoder's bytes.
func TestCollectionFastPathsLargePayloadsMatchGeneric(t *testing.T) {
	type namedStrings []string
	type namedBlobs [][]byte
	type namedUUIDs []UUID

	big := strings.Repeat("x", marshalBufMaxCap+1)
	small := "x"
	uuids := make([]UUID, marshalBufMaxCap/20+1) // 20 wire bytes each: just over the old cutoff
	for i := range uuids {
		uuids[i][0], uuids[i][15] = byte(i), byte(i>>8)
	}

	nt := func(typ Type) NativeType { return NativeType{proto: protoVersion4, typ: typ} }
	listOf := func(e Type) CollectionType { return CollectionType{NativeType: nt(TypeList), Elem: nt(e)} }

	if _, err := marshalListUUID(uuids); err != nil {
		t.Fatalf("large list<uuid> fast path: %v", err)
	}

	for _, tc := range []struct {
		name    string
		info    TypeInfo
		fast    any
		generic any
	}{
		{"list<text>", listOf(TypeVarchar), []string{big, small}, namedStrings{big, small}},
		{"list<blob>", listOf(TypeBlob), [][]byte{[]byte(big), nil}, namedBlobs{[]byte(big), nil}},
		{"list<uuid>", listOf(TypeUUID), uuids, namedUUIDs(uuids)},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
