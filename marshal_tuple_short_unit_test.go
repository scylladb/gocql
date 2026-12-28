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
	"errors"
	"testing"
)

func TestUnmarshalTupleShortAnySlice(t *testing.T) {
	t.Parallel()

	info := TupleTypeInfo{
		NativeType: NativeType{proto: protoVersion3, typ: TypeTuple},
		Elems: []TypeInfo{
			NativeType{proto: protoVersion3, typ: TypeVarchar},
			NativeType{proto: protoVersion3, typ: TypeVarchar},
		},
	}
	data := []byte{0, 0, 0, 3, 'f', 'o', 'o', 0, 0, 0, 3, 'b', 'a', 'r'}

	for _, tc := range []struct {
		name    string
		length  int
		nilDest bool
		wantErr bool
	}{
		{name: "nil", nilDest: true, wantErr: true},
		{name: "empty", length: 0, wantErr: true},
		{name: "short", length: 1, wantErr: true},
		{name: "exact", length: 2},
		{name: "longer", length: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]string, tc.length)
			var dest []any
			if !tc.nilDest {
				dest = make([]any, tc.length)
				for i := range dest {
					dest[i] = &values[i]
				}
			}

			defer func() {
				if p := recover(); p != nil {
					t.Errorf("Unmarshal panicked: %v", p)
				}
			}()
			err := Unmarshal(info, data, dest)
			if tc.wantErr {
				var unmarshalErr UnmarshalError
				if !errors.As(err, &unmarshalErr) {
					t.Fatalf("expected UnmarshalError, got %v", err)
				}
				for i, value := range values {
					if value != "" {
						t.Errorf("destination element %d changed to %q", i, value)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if values[0] != "foo" || values[1] != "bar" {
				t.Errorf("expected [foo bar], got %q", values)
			}
			if len(values) > 2 && values[2] != "" {
				t.Errorf("extra destination element changed to %q", values[2])
			}
		})
	}
}
