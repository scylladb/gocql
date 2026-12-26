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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package gocql

import (
	"context"
	"reflect"
	"testing"

	"github.com/gocql/gocql/internal/tests/mock"
)

// TestIterScannerColumnCountChangeAcrossPageTurn covers a schema change landing
// on a page boundary mid-iteration (RESULT_METADATA_CHANGED): iterScanner.cols
// is sized once, when Scanner() is called, but the column count a row must be
// read with comes from iter.meta, which copyPageData replaces when the next
// page is fetched. Left unresized, Next() reads the wrong number of columns off
// the framer — desyncing every later row — and Scan() then indexes cols by the
// new, longer column list.
func TestIterScannerColumnCountChangeAcrossPageTurn(t *testing.T) {
	intCol := func(name string) ColumnInfo {
		return ColumnInfo{Name: name, TypeInfo: NativeType{typ: TypeInt, proto: 4}}
	}
	marshalInt := func(v int32) []byte {
		b, err := Marshal(NativeType{typ: TypeInt, proto: 4}, v)
		if err != nil {
			t.Fatalf("unexpected error from reference Marshal: %v", err)
		}
		return b
	}

	oneColumn := resultMetadata{columns: []ColumnInfo{intCol("a")}, actualColCount: 1}
	twoColumns := resultMetadata{
		columns:        []ColumnInfo{intCol("a"), intCol("b")},
		actualColCount: 2,
	}

	// The first page carries one row of the old schema. The next page is served
	// by a real fetch through iter.next, whose response installs the changed
	// metadata (extra column) and a further row via copyPageData.
	firstFramer := &mock.MockFramer{Data: [][]byte{marshalInt(1)}}
	nextFramer := &mock.MockFramer{Data: [][]byte{
		marshalInt(2), marshalInt(3),
		marshalInt(4), marshalInt(5),
	}}

	conn := &pagingTestConn{
		executeQueryFunc: func(_ context.Context, _ *Query) *Iter {
			return &Iter{
				meta:    twoColumns,
				framer:  nextFramer,
				numRows: 2,
			}
		},
	}

	baseQry := newWarningTestQuery()
	baseQry.conn = conn

	iter := &Iter{
		meta:    oneColumn,
		framer:  firstFramer,
		numRows: 1,
		next:    newNextIter(baseQry, 1),
	}
	defer iter.Close()

	scanner := iter.Scanner()

	if !scanner.Next() {
		t.Fatalf("expected the first row, err: %v", scanner.Err())
	}
	var a int32
	if err := scanner.Scan(&a); err != nil {
		t.Fatalf("first row: %v", err)
	}
	if a != 1 {
		t.Fatalf("first row: got a=%d, want 1", a)
	}

	// The page turn: the first page is exhausted, so the second Next() fetches
	// the next page. Its changed metadata with an extra column is installed by
	// copyPageData, and Next() must resize cols to match before reading.
	if !scanner.Next() {
		t.Fatalf("expected the second row, err: %v", scanner.Err())
	}
	var b, c int32
	if err := scanner.Scan(&b, &c); err != nil {
		t.Fatalf("second row: %v", err)
	}
	if b != 2 || c != 3 {
		t.Fatalf("second row: got b=%d c=%d, want 2 and 3", b, c)
	}

	// A further row on the same (resized) page must read correctly too, proving
	// the resize held and the scanner did not desync from the new schema.
	if !scanner.Next() {
		t.Fatalf("expected the third row, err: %v", scanner.Err())
	}
	var d, e int32
	if err := scanner.Scan(&d, &e); err != nil {
		t.Fatalf("third row: %v", err)
	}
	if d != 4 || e != 5 {
		t.Fatalf("third row: got d=%d e=%d, want 4 and 5", d, e)
	}
}

// TestRowDataColumnNamesAcrossSchemaChangingPageTurn: MapScan/SliceMap key each
// row by the column names from RowData(), which must reflect the page the row
// is read from, including the row that triggers the page turn.
func TestRowDataColumnNamesAcrossSchemaChangingPageTurn(t *testing.T) {
	intType := NativeType{typ: TypeInt, proto: 4}
	marshalInt := func(v int32) []byte {
		b, err := Marshal(intType, v)
		if err != nil {
			t.Fatalf("unexpected error from reference Marshal: %v", err)
		}
		return b
	}
	meta := func(names ...string) resultMetadata {
		cols := make([]ColumnInfo, len(names))
		for i, n := range names {
			cols[i] = ColumnInfo{Name: n, TypeInfo: intType}
		}
		return resultMetadata{columns: cols, actualColCount: len(names)}
	}
	// Page 1: one row keyed "a". Page 2 (schema changed): two rows keyed "b","c".
	newIter := func() *Iter {
		conn := &pagingTestConn{
			executeQueryFunc: func(_ context.Context, _ *Query) *Iter {
				return &Iter{
					meta: meta("b", "c"),
					framer: &mock.MockFramer{Data: [][]byte{
						marshalInt(2), marshalInt(3), marshalInt(4), marshalInt(5),
					}},
					numRows: 2,
				}
			},
		}
		qry := newWarningTestQuery()
		qry.conn = conn
		return &Iter{
			meta:    meta("a"),
			framer:  &mock.MockFramer{Data: [][]byte{marshalInt(1)}},
			numRows: 1,
			next:    newNextIter(qry, 1),
		}
	}
	want := []map[string]any{{"a": 1}, {"b": 2, "c": 3}, {"b": 4, "c": 5}}

	t.Run("MapScan", func(t *testing.T) {
		iter := newIter()
		defer iter.Close()
		for i, w := range want {
			got := map[string]any{}
			if !iter.MapScan(got) {
				t.Fatalf("row %d: MapScan failed, err: %v", i, iter.Close())
			}
			if !reflect.DeepEqual(got, w) {
				t.Fatalf("row %d: got %v, want %v", i, got, w)
			}
		}
	})

	t.Run("SliceMap", func(t *testing.T) {
		got, err := newIter().SliceMap()
		if err != nil {
			t.Fatalf("SliceMap: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// TestRowDataColumnNamesAcrossSamePageTurn: names stay correct when the next
// page has the same metadata.
func TestRowDataColumnNamesAcrossSamePageTurn(t *testing.T) {
	intType := NativeType{typ: TypeInt, proto: 4}
	marshalInt := func(v int32) []byte {
		b, err := Marshal(intType, v)
		if err != nil {
			t.Fatalf("unexpected error from reference Marshal: %v", err)
		}
		return b
	}
	meta := resultMetadata{columns: []ColumnInfo{{Name: "a", TypeInfo: intType}}, actualColCount: 1}
	conn := &pagingTestConn{
		executeQueryFunc: func(_ context.Context, _ *Query) *Iter {
			return &Iter{
				meta:    meta,
				framer:  &mock.MockFramer{Data: [][]byte{marshalInt(2), marshalInt(3)}},
				numRows: 2,
			}
		},
	}
	qry := newWarningTestQuery()
	qry.conn = conn
	iter := &Iter{
		meta:    meta,
		framer:  &mock.MockFramer{Data: [][]byte{marshalInt(1)}},
		numRows: 1,
		next:    newNextIter(qry, 1),
	}
	got, err := iter.SliceMap()
	if err != nil {
		t.Fatalf("SliceMap: %v", err)
	}
	want := []map[string]any{{"a": 1}, {"a": 2}, {"a": 3}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// A filtered query can return multiple empty pages before the first match.
func TestQueryScanEmptyPages(t *testing.T) {
	query := func(last *Iter) *Query {
		q := newWarningTestQuery()
		pages := 0
		q.conn = &pagingTestConn{
			executeQueryFunc: func(_ context.Context, qry *Query) *Iter {
				pages++
				if pages <= 2 {
					return &Iter{next: newNextIter(qry, 0)}
				}
				return last
			},
		}
		return q
	}
	row := func() *Iter {
		return &Iter{
			meta: resultMetadata{
				columns:        []ColumnInfo{{Name: "v", TypeInfo: NativeType{typ: TypeVarchar, proto: 4}}},
				actualColCount: 1,
			},
			numRows: 1,
			framer:  &mock.MockFramer{Data: [][]byte{[]byte("match")}},
		}
	}

	t.Run("Scan", func(t *testing.T) {
		var got string
		if err := query(row()).Scan(&got); err != nil || got != "match" {
			t.Fatalf("Scan = %q, %v; want match, nil", got, err)
		}
	})
	t.Run("MapScan", func(t *testing.T) {
		got := make(map[string]any)
		if err := query(row()).MapScan(got); err != nil || got["v"] != "match" {
			t.Fatalf("MapScan = %v, %v; want v=match, nil", got, err)
		}
	})
	t.Run("Exhausted", func(t *testing.T) {
		var got string
		if err := query(&Iter{}).Scan(&got); err != ErrNotFound {
			t.Fatalf("Scan = %v, want ErrNotFound", err)
		}
	})
	t.Run("PageError", func(t *testing.T) {
		if err := query(&Iter{err: context.Canceled}).MapScan(make(map[string]any)); err != context.Canceled {
			t.Fatalf("MapScan = %v, want context.Canceled", err)
		}
	})
}
