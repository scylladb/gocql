//go:build all || unit

package gocql

import "testing"

// A hand-built collection type may leave its element types nil. Master's
// reflect paths handle empty and null values of such a type; the fast paths
// must fall back to them rather than dereference the missing type.
func TestCollectionWithoutElementTypeUsesGenericPath(t *testing.T) {
	list := CollectionType{NativeType: NativeType{proto: protoVersion4, typ: TypeList}}
	m := CollectionType{NativeType: NativeType{proto: protoVersion4, typ: TypeMap}}
	for name, f := range map[string]func() error{
		"marshal empty []int32":   func() error { _, err := Marshal(list, []int32{}); return err },
		"marshal empty []string":  func() error { _, err := Marshal(list, []string{}); return err },
		"marshal empty map":       func() error { _, err := Marshal(m, map[string]string{}); return err },
		"unmarshal null []string": func() error { return Unmarshal(list, nil, &[]string{}) },
		"unmarshal null []int":    func() error { return Unmarshal(list, nil, &[]int{}) },
		"unmarshal null map":      func() error { return Unmarshal(m, nil, &map[string]string{}) },
	} {
		t.Run(name, func(t *testing.T) {
			if err := f(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
