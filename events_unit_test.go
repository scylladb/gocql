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
	"fmt"
	"log"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gocql/gocql/internal/tests/mock"
	"github.com/gocql/gocql/tablets"

	frm "github.com/gocql/gocql/internal/frame"
)

var (
	typeVarchar = NativeType{proto: 4, typ: TypeVarchar}
	typeBoolean = NativeType{proto: 4, typ: TypeBoolean}
	typeDouble  = NativeType{proto: 4, typ: TypeDouble}
	typeInt     = NativeType{proto: 4, typ: TypeInt}
	typeMapSS   = CollectionType{
		NativeType: NativeType{proto: 4, typ: TypeMap},
		Key:        NativeType{proto: 4, typ: TypeVarchar},
		Elem:       NativeType{proto: 4, typ: TypeVarchar},
	}
	typeMapSB = CollectionType{
		NativeType: NativeType{proto: 4, typ: TypeMap},
		Key:        NativeType{proto: 4, typ: TypeVarchar},
		Elem:       NativeType{proto: 4, typ: TypeBlob},
	}
	typeSetS = CollectionType{
		NativeType: NativeType{proto: 4, typ: TypeSet},
		Elem:       NativeType{proto: 4, typ: TypeVarchar},
	}
)

var keyspaceMeta = resultMetadata{
	columns: []ColumnInfo{
		{Name: "durable_writes", TypeInfo: typeBoolean},
		{Name: "replication", TypeInfo: typeMapSS},
	},
	actualColCount: 2,
	colCount:       2,
}

var describeMeta = resultMetadata{
	columns: []ColumnInfo{
		{Name: "keyspace_name", TypeInfo: typeVarchar},
		{Name: "type", TypeInfo: typeVarchar},
		{Name: "name", TypeInfo: typeVarchar},
		{Name: "create_statement", TypeInfo: typeVarchar},
	},
	actualColCount: 4,
	colCount:       4,
}

var tableMeta = resultMetadata{
	columns: []ColumnInfo{
		{Name: "table_name", TypeInfo: typeVarchar},
		{Name: "bloom_filter_fp_chance", TypeInfo: typeDouble},
		{Name: "caching", TypeInfo: typeMapSS},
		{Name: "comment", TypeInfo: typeVarchar},
		{Name: "compaction", TypeInfo: typeMapSS},
		{Name: "compression", TypeInfo: typeMapSS},
		{Name: "crc_check_chance", TypeInfo: typeDouble},
		{Name: "default_time_to_live", TypeInfo: typeInt},
		{Name: "gc_grace_seconds", TypeInfo: typeInt},
		{Name: "max_index_interval", TypeInfo: typeInt},
		{Name: "memtable_flush_period_in_ms", TypeInfo: typeInt},
		{Name: "min_index_interval", TypeInfo: typeInt},
		{Name: "speculative_retry", TypeInfo: typeVarchar},
		{Name: "flags", TypeInfo: typeSetS},
		{Name: "extensions", TypeInfo: typeMapSB},
	},
	actualColCount: 15,
	colCount:       15,
}

var columnMeta = resultMetadata{
	columns: []ColumnInfo{
		{Name: "table_name", TypeInfo: typeVarchar},
		{Name: "column_name", TypeInfo: typeVarchar},
		{Name: "clustering_order", TypeInfo: typeVarchar},
		{Name: "type", TypeInfo: typeVarchar},
		{Name: "kind", TypeInfo: typeVarchar},
		{Name: "position", TypeInfo: typeInt},
	},
	actualColCount: 6,
	colCount:       6,
}

func mustMarshal(info TypeInfo, value any) []byte {
	b, err := Marshal(info, value)
	if err != nil {
		panic(fmt.Sprintf("mustMarshal(%v, %v): %v", info, value, err))
	}
	return b
}

func marshalRow(meta resultMetadata, values []any) [][]byte {
	if len(meta.columns) != len(values) {
		panic(fmt.Sprintf("marshalRow: column count %d != value count %d", len(meta.columns), len(values)))
	}
	row := make([][]byte, len(values))
	for i, col := range meta.columns {
		row[i] = mustMarshal(col.TypeInfo, values[i])
	}
	return row
}

func makeKeyspaceRow(durableWrites bool) [][]byte {
	replication := map[string]string{
		"class":              "org.apache.cassandra.locator.SimpleStrategy",
		"replication_factor": "1",
	}
	return marshalRow(keyspaceMeta, []any{durableWrites, replication})
}

func makeTableRow(tableName string) [][]byte {
	return marshalRow(tableMeta, []any{
		tableName,              // table_name
		float64(0.01),          // bloom_filter_fp_chance
		map[string]string(nil), // caching
		"",                     // comment
		map[string]string(nil), // compaction
		map[string]string(nil), // compression
		float64(0),             // crc_check_chance
		0,                      // default_time_to_live
		0,                      // gc_grace_seconds
		0,                      // max_index_interval
		0,                      // memtable_flush_period_in_ms
		0,                      // min_index_interval
		"",                     // speculative_retry
		[]string(nil),          // flags
		map[string][]byte(nil), // extensions
	})
}

func makeColumnRow(tableName, colName, kind string, position int) [][]byte {
	return marshalRow(columnMeta, []any{
		tableName, // table_name
		colName,   // column_name
		"none",    // clustering_order
		"int",     // type
		kind,      // kind
		position,  // position
	})
}

func makeIter(meta resultMetadata, rows ...[][]byte) *Iter {
	if len(rows) == 0 {
		return &Iter{}
	}
	var allData [][]byte
	for _, row := range rows {
		allData = append(allData, row...)
	}
	return &Iter{
		meta:    meta,
		framer:  &mock.MockFramer{Data: allData},
		numRows: len(rows),
	}
}

type tableInfo struct {
	name    string
	columns []columnInfo
	views   []tableInfo // materialized views on this table
}

// withViews returns the table followed by its views, which have columns too.
func (t tableInfo) withViews() []tableInfo {
	return append([]tableInfo{t}, t.views...)
}

var viewMeta = resultMetadata{
	columns: []ColumnInfo{
		{Name: "view_name", TypeInfo: typeVarchar},
		{Name: "base_table_name", TypeInfo: typeVarchar},
	},
	actualColCount: 2,
	colCount:       2,
}

type columnInfo struct {
	name     string
	kind     string // "partition_key", "clustering", "regular"
	position int
}

type schemaDataMock struct {
	fakeControlConn

	mu                        sync.Mutex
	awaitSchemaAgreementCalls int
	queries                   []queryRecord

	knownKeyspaces map[string][]tableInfo
	queryDelay     time.Duration
	queryError     error // if set, querySystem returns an Iter with this error
	// iterFor, if set, is consulted first by query and querySystem; a non-nil
	// result is returned as the statement's Iter.
	iterFor       func(statement string) *Iter
	describeText  string
	describeErr   error                  // if set, DESCRIBE KEYSPACE fails with this error
	onQuerySystem func(statement string) // optional hook, runs before each querySystem
}

func (m *schemaDataMock) awaitSchemaAgreement() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.awaitSchemaAgreementCalls++
	return nil
}

func (m *schemaDataMock) query(statement string, values ...any) *Iter {
	m.mu.Lock()
	m.queries = append(m.queries, queryRecord{method: "query", stmt: statement})
	delay := m.queryDelay
	iterFor := m.iterFor
	describeText, describeErr := m.describeText, m.describeErr
	m.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}
	if iterFor != nil {
		if iter := iterFor(statement); iter != nil {
			return iter
		}
	}

	if strings.HasPrefix(statement, "DESCRIBE KEYSPACE") {
		if describeErr != nil {
			return &Iter{err: describeErr}
		}
		if describeText != "" {
			return makeIter(describeMeta, marshalRow(describeMeta, []any{"ks", "keyspace", "ks", describeText}))
		}
	}

	return &Iter{}
}

func (m *schemaDataMock) querySystem(statement string, values ...any) *Iter {
	m.mu.Lock()
	m.queries = append(m.queries, queryRecord{method: "querySystem", stmt: statement})
	delay := m.queryDelay
	queryErr := m.queryError
	iterFor := m.iterFor
	hook := m.onQuerySystem
	m.mu.Unlock()

	if hook != nil {
		hook(statement)
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	if iterFor != nil {
		if iter := iterFor(statement); iter != nil {
			return iter
		}
	}

	if queryErr != nil {
		return &Iter{err: queryErr}
	}

	if strings.HasPrefix(statement, "SELECT durable_writes, replication FROM system_schema.keyspaces") {
		ksName, _ := values[0].(string)
		if _, ok := m.knownKeyspaces[ksName]; ok {
			return makeIter(keyspaceMeta, makeKeyspaceRow(true))
		}
		return &Iter{}
	}

	if strings.HasPrefix(statement, "SELECT * FROM system_schema.tables WHERE keyspace_name = ?") &&
		!strings.Contains(statement, "AND table_name") {
		ksName, _ := values[0].(string)
		tables, ok := m.knownKeyspaces[ksName]
		if !ok || len(tables) == 0 {
			return &Iter{}
		}
		var rows [][]byte
		for _, t := range tables {
			rows = append(rows, makeTableRow(t.name)...)
		}
		return &Iter{
			meta:    tableMeta,
			framer:  &mock.MockFramer{Data: rows},
			numRows: len(tables),
		}
	}

	if strings.HasPrefix(statement, "SELECT * FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?") {
		ksName, _ := values[0].(string)
		tblName, _ := values[1].(string)
		tables, ok := m.knownKeyspaces[ksName]
		if ok {
			for _, t := range tables {
				if t.name == tblName {
					return makeIter(tableMeta, makeTableRow(t.name))
				}
			}
		}
		return &Iter{}
	}

	if strings.HasPrefix(statement, "SELECT view_name FROM system_schema.views WHERE keyspace_name = ? AND view_name = ?") {
		ksName, _ := values[0].(string)
		viewName, _ := values[1].(string)
		nameMeta := resultMetadata{columns: viewMeta.columns[:1], actualColCount: 1, colCount: 1}
		for _, base := range m.knownKeyspaces[ksName] {
			for _, v := range base.views {
				if v.name == viewName {
					return makeIter(nameMeta, marshalRow(nameMeta, []any{v.name}))
				}
			}
		}
		return &Iter{}
	}

	if strings.HasPrefix(statement, "SELECT * FROM system_schema.views WHERE keyspace_name = ?") {
		ksName, _ := values[0].(string)
		baseName := ""
		if len(values) > 1 {
			baseName, _ = values[1].(string)
		}
		var rows [][][]byte
		for _, base := range m.knownKeyspaces[ksName] {
			for _, v := range base.views {
				if baseName == "" || base.name == baseName {
					rows = append(rows, marshalRow(viewMeta, []any{v.name, base.name}))
				}
			}
		}
		return makeIter(viewMeta, rows...)
	}

	if strings.HasPrefix(statement, "SELECT "+columnMetadataColumns+" FROM system_schema.columns WHERE keyspace_name = ?") &&
		!strings.Contains(statement, "AND table_name") {
		ksName, _ := values[0].(string)
		tables, ok := m.knownKeyspaces[ksName]
		if !ok {
			return &Iter{}
		}
		var rows [][]byte
		count := 0
		for _, base := range tables {
			for _, t := range base.withViews() {
				for _, c := range t.columns {
					rows = append(rows, makeColumnRow(t.name, c.name, c.kind, c.position)...)
					count++
				}
			}
		}
		if count == 0 {
			return &Iter{}
		}
		return &Iter{
			meta:    columnMeta,
			framer:  &mock.MockFramer{Data: rows},
			numRows: count,
		}
	}

	if strings.HasPrefix(statement, "SELECT "+columnMetadataColumns+" FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?") {
		ksName, _ := values[0].(string)
		tblName, _ := values[1].(string)
		tables, ok := m.knownKeyspaces[ksName]
		if !ok {
			return &Iter{}
		}
		var rows [][]byte
		count := 0
		for _, base := range tables {
			for _, t := range base.withViews() {
				if t.name != tblName {
					continue
				}
				for _, c := range t.columns {
					rows = append(rows, makeColumnRow(t.name, c.name, c.kind, c.position)...)
					count++
				}
			}
		}
		if count == 0 {
			return &Iter{}
		}
		return &Iter{
			meta:    columnMeta,
			framer:  &mock.MockFramer{Data: rows},
			numRows: count,
		}
	}

	return &Iter{}
}

func (m *schemaDataMock) setQueryError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queryError = err
}

func (m *schemaDataMock) resetQueries() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = nil
}

func (m *schemaDataMock) getStatements() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	stmts := make([]string, len(m.queries))
	for i, q := range m.queries {
		stmts[i] = q.stmt
	}
	return stmts
}

func (m *schemaDataMock) getQueryCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.queries)
}

func (m *schemaDataMock) getAwaitSchemaAgreementCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.awaitSchemaAgreementCalls
}

func newSchemaEventTestSession(control controlConnection, policy HostSelectionPolicy, keyspace string) *Session {
	s := &Session{
		control: control,
		policy:  policy,
		logger:  log.Default(),
		cfg:     ClusterConfig{Keyspace: keyspace},
	}
	s.hostSource = &ringDescriber{cfg: &s.cfg, logger: s.logger}
	s.metadataDescriber = &metadataDescriber{
		session: s,
		metadata: &Metadata{
			tabletsMetadata: tablets.NewCowTabletList(),
		},
	}
	runtime.SetFinalizer(s, func(s *Session) {
		s.Close()
	})
	return s
}

func newSchemaEventTestSessionWithMock(mockCtrl *schemaDataMock) *Session {
	s := newSchemaEventTestSession(mockCtrl, &trackingPolicy{}, "")
	s.useSystemSchema = true
	s.hasAggregatesAndFunctions = false
	return s
}

func populateKeyspace(s *Session, ksName string, tableNames ...string) {
	ks := &KeyspaceMetadata{
		Name:          ksName,
		DurableWrites: true,
		Tables:        make(map[string]*TableMetadata),
	}
	for _, tbl := range tableNames {
		ks.Tables[tbl] = &TableMetadata{
			Keyspace: ksName,
			Name:     tbl,
			Columns: map[string]*ColumnMetadata{
				"id": {Keyspace: ksName, Table: tbl, Name: "id", Kind: ColumnPartitionKey},
			},
		}
	}
	s.metadataDescriber.metadata.keyspaceMetadata.set(ksName, ks)
}

type trackingPolicy struct {
	roundRobinHostPolicy
	mu                   sync.Mutex
	keyspaceChangedCalls []KeyspaceUpdateEvent
}

func (t *trackingPolicy) KeyspaceChanged(event KeyspaceUpdateEvent) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.keyspaceChangedCalls = append(t.keyspaceChangedCalls, event)
}

func (t *trackingPolicy) getKeyspaceChangedCalls() []KeyspaceUpdateEvent {
	t.mu.Lock()
	defer t.mu.Unlock()
	dst := make([]KeyspaceUpdateEvent, len(t.keyspaceChangedCalls))
	copy(dst, t.keyspaceChangedCalls)
	return dst
}

type queryRecord struct {
	method string
	stmt   string
}

func addTestTablets(t *testing.T, session *Session, ksName, tblName string) {
	t.Helper()
	t1, err := tablets.TabletInfoBuilder{
		KeyspaceName: ksName,
		TableName:    tblName,
		FirstToken:   0,
		LastToken:    100,
	}.Build()
	if err != nil {
		t.Fatal(err)
	}
	t2, err := tablets.TabletInfoBuilder{
		KeyspaceName: ksName,
		TableName:    tblName,
		FirstToken:   101,
		LastToken:    200,
	}.Build()
	if err != nil {
		t.Fatal(err)
	}
	session.metadataDescriber.AddTablet(t1)
	session.metadataDescriber.AddTablet(t2)
	session.metadataDescriber.metadata.tabletsMetadata.Flush()
}

func TestHandleSchemaEvent(t *testing.T) {
	t.Parallel()

	t.Run("cache_state", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name           string
			keyspaces      map[string][]string // ks → tables to pre-populate
			tablets        [][2]string         // (ks, table) pairs to add tablets for
			event          frame
			wantKsGone     []string    // keyspaces removed from cache
			wantKsPresent  []string    // keyspaces still in cache
			wantTblGone    [][2]string // (ks, table) removed from Tables map
			wantTblPresent [][2]string // (ks, table) still in Tables map
			wantTblInvalid [][2]string // (ks, table) in tablesInvalidated
			wantTablets    int         // expected tablet count; -1 to skip check
		}{
			{
				name:        "keyspace/CREATED clears cache",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				event:       &frm.SchemaChangeKeyspace{Change: "CREATED", Keyspace: "test_ks"},
				wantKsGone:  []string{"test_ks"},
				wantTablets: -1,
			},
			{
				name:        "keyspace/UPDATED clears cache and removes tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
				wantKsGone:  []string{"test_ks"},
				wantTablets: 0,
			},
			{
				name:        "keyspace/DROPPED clears cache and removes tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeKeyspace{Change: "DROPPED", Keyspace: "test_ks"},
				wantKsGone:  []string{"test_ks"},
				wantTablets: 0,
			},
			{
				name:        "keyspace/CREATED does not remove tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeKeyspace{Change: "CREATED", Keyspace: "test_ks"},
				wantKsGone:  []string{"test_ks"},
				wantTablets: 2,
			},
			{
				name:           "table/CREATED invalidates table only",
				keyspaces:      map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				event:          &frm.SchemaChangeTable{Change: "CREATED", Keyspace: "test_ks", Object: "tbl_a"},
				wantKsPresent:  []string{"test_ks"},
				wantTblGone:    [][2]string{{"test_ks", "tbl_a"}},
				wantTblPresent: [][2]string{{"test_ks", "tbl_b"}},
				wantTblInvalid: [][2]string{{"test_ks", "tbl_a"}},
				wantTablets:    -1,
			},
			{
				name:           "table/UPDATED invalidates table and keeps tablets",
				keyspaces:      map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				tablets:        [][2]string{{"test_ks", "tbl_a"}},
				event:          &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
				wantKsPresent:  []string{"test_ks"},
				wantTblGone:    [][2]string{{"test_ks", "tbl_a"}},
				wantTblPresent: [][2]string{{"test_ks", "tbl_b"}},
				wantTablets:    2,
			},
			{
				name:        "table/DROPPED removes tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeTable{Change: "DROPPED", Keyspace: "test_ks", Object: "tbl_a"},
				wantTablets: 0,
			},
			{
				name:        "table/CREATED does not remove tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeTable{Change: "CREATED", Keyspace: "test_ks", Object: "tbl_a"},
				wantTablets: 2,
			},
			{
				name:          "type/CREATED marks types dirty but keeps keyspace",
				keyspaces:     map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				event:         &frm.SchemaChangeType{Change: "CREATED", Keyspace: "test_ks", Object: "my_type"},
				wantKsPresent: []string{"test_ks"},
				wantTablets:   -1,
			},
			{
				name:          "function/CREATED marks functions dirty but keeps keyspace",
				keyspaces:     map[string][]string{"test_ks": {"tbl_a"}},
				event:         &frm.SchemaChangeFunction{Change: "CREATED", Keyspace: "test_ks", Name: "fn", Args: []string{"int"}},
				wantKsPresent: []string{"test_ks"},
				wantTablets:   -1,
			},
			{
				name:          "aggregate/CREATED marks aggregates dirty but keeps keyspace",
				keyspaces:     map[string][]string{"test_ks": {"tbl_a"}},
				event:         &frm.SchemaChangeAggregate{Change: "CREATED", Keyspace: "test_ks", Name: "agg", Args: []string{"int"}},
				wantKsPresent: []string{"test_ks"},
				wantTablets:   -1,
			},
			// Cross-isolation
			{
				name:           "keyspace/DROPPED does not affect other keyspace",
				keyspaces:      map[string][]string{"ks_a": {"tbl_a"}, "ks_b": {"tbl_b"}},
				event:          &frm.SchemaChangeKeyspace{Change: "DROPPED", Keyspace: "ks_a"},
				wantKsGone:     []string{"ks_a"},
				wantKsPresent:  []string{"ks_b"},
				wantTblPresent: [][2]string{{"ks_b", "tbl_b"}},
				wantTablets:    -1,
			},
			{
				name:           "table/UPDATED does not affect other tables",
				keyspaces:      map[string][]string{"test_ks": {"tbl_a", "tbl_b", "tbl_c"}},
				event:          &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
				wantKsPresent:  []string{"test_ks"},
				wantTblGone:    [][2]string{{"test_ks", "tbl_a"}},
				wantTblPresent: [][2]string{{"test_ks", "tbl_b"}, {"test_ks", "tbl_c"}},
				wantTablets:    -1,
			},
			// Tablet cross-isolation
			{
				name:        "table/DROPPED for different table keeps tablets",
				keyspaces:   map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				tablets:     [][2]string{{"test_ks", "tbl_a"}},
				event:       &frm.SchemaChangeTable{Change: "DROPPED", Keyspace: "test_ks", Object: "tbl_b"},
				wantTablets: 2,
			},
			{
				name:        "keyspace/DROPPED for different keyspace keeps tablets",
				keyspaces:   map[string][]string{"ks_a": {"tbl_a"}, "ks_b": {"tbl_b"}},
				tablets:     [][2]string{{"ks_a", "tbl_a"}},
				event:       &frm.SchemaChangeKeyspace{Change: "DROPPED", Keyspace: "ks_b"},
				wantTablets: 2,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{}}
				s := newSchemaEventTestSessionWithMock(ctrl)
				defer s.Close()
				for ks, tables := range tt.keyspaces {
					populateKeyspace(s, ks, tables...)
				}
				for _, tb := range tt.tablets {
					addTestTablets(t, s, tb[0], tb[1])
				}

				s.handleSchemaEvent([]frame{tt.event})
				s.metadataDescriber.metadata.tabletsMetadata.Flush()

				for _, ks := range tt.wantKsGone {
					if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace(ks); found {
						t.Errorf("keyspace %q should have been removed from cache", ks)
					}
				}
				for _, ks := range tt.wantKsPresent {
					if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace(ks); !found {
						t.Errorf("keyspace %q should still be in cache", ks)
					}
				}
				for _, pair := range tt.wantTblGone {
					ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace(pair[0])
					if ks != nil {
						if _, ok := ks.Tables[pair[1]]; ok {
							t.Errorf("table %s.%s should have been removed from Tables map", pair[0], pair[1])
						}
					}
				}
				for _, pair := range tt.wantTblPresent {
					ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace(pair[0])
					if ks == nil {
						t.Errorf("keyspace %q not found when checking table %s", pair[0], pair[1])
					} else if _, ok := ks.Tables[pair[1]]; !ok {
						t.Errorf("table %s.%s should still be in Tables map", pair[0], pair[1])
					}
				}
				for _, pair := range tt.wantTblInvalid {
					ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace(pair[0])
					if ks == nil {
						t.Errorf("keyspace %q not found when checking tablesInvalidated %s", pair[0], pair[1])
					} else if _, ok := ks.tablesInvalidated[pair[1]]; !ok {
						t.Errorf("table %s.%s should be in tablesInvalidated", pair[0], pair[1])
					}
				}
				if tt.wantTablets >= 0 {
					if n := len(s.metadataDescriber.getTablets()); n != tt.wantTablets {
						t.Errorf("expected %d tablets, got %d", tt.wantTablets, n)
					}
				}
			})
		}
	})

	t.Run("callbacks", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name                string
			populateTables      []string
			event               frame
			wantSchemaAgreement int
			wantKsChanged       []KeyspaceUpdateEvent
		}{
			{
				name:                "keyspace event calls schema agreement and policy",
				event:               &frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
				wantSchemaAgreement: 1,
				wantKsChanged:       []KeyspaceUpdateEvent{{Keyspace: "test_ks", Change: "UPDATED"}},
			},
			{
				name:                "table event: no schema agreement, no policy callback",
				populateTables:      []string{"tbl_a"},
				event:               &frm.SchemaChangeTable{Change: "CREATED", Keyspace: "test_ks", Object: "tbl_a"},
				wantSchemaAgreement: 0,
			},
			{
				name:                "type event: no schema agreement, no policy callback",
				event:               &frm.SchemaChangeType{Change: "CREATED", Keyspace: "test_ks", Object: "my_type"},
				wantSchemaAgreement: 0,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{}}
				policy := &trackingPolicy{}
				s := newSchemaEventTestSession(ctrl, policy, "")
				defer s.Close()
				s.useSystemSchema = true
				populateKeyspace(s, "test_ks", tt.populateTables...)

				s.handleSchemaEvent([]frame{tt.event})

				if got := ctrl.getAwaitSchemaAgreementCalls(); got != tt.wantSchemaAgreement {
					t.Fatalf("awaitSchemaAgreement: got %d, want %d", got, tt.wantSchemaAgreement)
				}
				kc := policy.getKeyspaceChangedCalls()
				if len(tt.wantKsChanged) == 0 {
					if len(kc) != 0 {
						t.Fatalf("KeyspaceChanged should not be called, got %+v", kc)
					}
				} else {
					if len(kc) != len(tt.wantKsChanged) {
						t.Fatalf("KeyspaceChanged: got %d calls, want %d", len(kc), len(tt.wantKsChanged))
					}
					for i, want := range tt.wantKsChanged {
						if kc[i] != want {
							t.Errorf("KeyspaceChanged[%d]: got %+v, want %+v", i, kc[i], want)
						}
					}
				}
			})
		}
	})

	fullRefresh := func(ksName string) map[string]int {
		return map[string]int{
			"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
			"SELECT * FROM system_schema.tables WHERE keyspace_name = ?":                              1,
			"SELECT " + columnMetadataColumns + " FROM system_schema.columns WHERE keyspace_name = ?": 1,
			"SELECT * FROM system_schema.types WHERE keyspace_name = ?":                               1,
			"SELECT * FROM system_schema.indexes WHERE keyspace_name = ?":                             1,
			"SELECT * FROM system_schema.views WHERE keyspace_name = ?":                               1,
			fmt.Sprintf("DESCRIBE KEYSPACE %s WITH INTERNALS", ksName):                                1,
		}
	}
	tableRefresh := map[string]int{
		"SELECT * FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?":                              1,
		"SELECT " + columnMetadataColumns + " FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?": 1,
		"SELECT * FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ?":                             1,
		"SELECT * FROM system_schema.views WHERE keyspace_name = ? AND base_table_name = ? ALLOW FILTERING":          1,
	}
	noQueries := map[string]int{}

	assertExpectedQueries := func(t *testing.T, ctrl *schemaDataMock, expected map[string]int) {
		t.Helper()
		stmts := ctrl.getStatements()
		if len(expected) == 0 {
			if len(stmts) != 0 {
				t.Errorf("expected 0 queries, got %d:\n%s", len(stmts), strings.Join(stmts, "\n"))
			}
			return
		}
		wantTotal := 0
		for stmt, wantCount := range expected {
			wantTotal += wantCount
			gotCount := 0
			for _, s := range stmts {
				if s == stmt {
					gotCount++
				}
			}
			if gotCount != wantCount {
				t.Errorf("query %q: got %d, want %d", stmt, gotCount, wantCount)
			}
		}
		if len(stmts) != wantTotal {
			t.Errorf("total queries: got %d, want %d\nqueries:\n%s",
				len(stmts), wantTotal, strings.Join(stmts, "\n"))
		}
	}

	t.Run("GetKeyspace", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name                string
			knownKeyspaces      map[string][]tableInfo
			populateKs          map[string][]string
			disableSystemSchema bool
			enableFunctions     bool  // session.hasAggregatesAndFunctions
			event               frame // nil = no event
			getKeyspace         string
			wantError           bool
			expectedQueries     map[string]int // nil = skip check; empty = expect 0 queries
			wantNoRequery       bool           // second identical call fires 0 queries
		}{
			{
				name: "after keyspace event: refreshes and caches",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				event:           &frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
				getKeyspace:     "test_ks",
				expectedQueries: fullRefresh("test_ks"),
				wantNoRequery:   true,
			},
			{
				name: "after table event: refreshes only that table and caches",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:  map[string][]string{"test_ks": {"tbl_a"}},
				event:       &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
				getKeyspace: "test_ks",
				expectedQueries: map[string]int{
					"SELECT * FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?":                                                                1,
					"SELECT table_name, column_name, clustering_order, type, kind, position FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?": 1,
					"SELECT * FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ?":                                                               1,
					"SELECT * FROM system_schema.views WHERE keyspace_name = ? AND base_table_name = ? ALLOW FILTERING":                                            1,
				},
				wantNoRequery: true,
			},
			{
				name: "after type event: refreshes only types and caches",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:  map[string][]string{"test_ks": {"tbl_a"}},
				event:       &frm.SchemaChangeType{Change: "CREATED", Keyspace: "test_ks", Object: "my_type"},
				getKeyspace: "test_ks",
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.types WHERE keyspace_name = ?":                               1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				wantNoRequery: true,
			},
			{
				name: "after function event: refreshes functions and aggregates and caches",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				enableFunctions: true,
				event:           &frm.SchemaChangeFunction{Change: "CREATED", Keyspace: "test_ks", Name: "fn", Args: []string{"int"}},
				getKeyspace:     "test_ks",
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.functions WHERE keyspace_name = ?":                           1,
					"SELECT * FROM system_schema.aggregates WHERE keyspace_name = ?":                          1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				wantNoRequery: true,
			},
			{
				name: "after aggregate event: refreshes functions and aggregates and caches",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				enableFunctions: true,
				event:           &frm.SchemaChangeAggregate{Change: "CREATED", Keyspace: "test_ks", Name: "agg", Args: []string{"int"}},
				getKeyspace:     "test_ks",
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.functions WHERE keyspace_name = ?":                           1,
					"SELECT * FROM system_schema.aggregates WHERE keyspace_name = ?":                          1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				wantNoRequery: true,
			},
			{
				name:            "uncached keyspace: refreshes and caches",
				knownKeyspaces:  map[string][]tableInfo{"new_ks": {}},
				getKeyspace:     "new_ks",
				expectedQueries: fullRefresh("new_ks"),
				wantNoRequery:   true,
			},
			{
				name:        "unknown keyspace: returns error",
				getKeyspace: "nonexistent",
				wantError:   true,
			},
			{
				name:                "useSystemSchema=false: returns error",
				disableSystemSchema: true,
				getKeyspace:         "test_ks",
				wantError:           true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				knownKs := tt.knownKeyspaces
				if knownKs == nil {
					knownKs = map[string][]tableInfo{}
				}
				ctrl := &schemaDataMock{knownKeyspaces: knownKs}
				s := newSchemaEventTestSessionWithMock(ctrl)
				defer s.Close()
				if tt.disableSystemSchema {
					s.useSystemSchema = false
				}
				if tt.enableFunctions {
					s.hasAggregatesAndFunctions = true
				}
				for ks, tables := range tt.populateKs {
					populateKeyspace(s, ks, tables...)
				}
				if tt.event != nil {
					s.handleSchemaEvent([]frame{tt.event})
				}

				ctrl.resetQueries()

				ks, err := s.metadataDescriber.GetKeyspace(tt.getKeyspace)
				if tt.wantError {
					if err == nil {
						t.Fatal("expected error")
					}
					return
				}
				if err != nil {
					t.Fatalf("GetKeyspace failed: %v", err)
				}
				if ks.Name != tt.getKeyspace {
					t.Fatalf("expected keyspace %s, got %s", tt.getKeyspace, ks.Name)
				}
				if tt.expectedQueries != nil {
					assertExpectedQueries(t, ctrl, tt.expectedQueries)
				}
				if len(ks.tablesInvalidated) != 0 {
					t.Errorf("tablesInvalidated = %v, want empty", ks.tablesInvalidated)
				}
				for _, table := range tt.populateKs[tt.getKeyspace] {
					if _, ok := ks.Tables[table]; !ok {
						t.Errorf("table %s missing from GetKeyspace result", table)
					}
				}
				if tt.wantNoRequery {
					ctrl.resetQueries()
					_, err = s.metadataDescriber.GetKeyspace(tt.getKeyspace)
					if err != nil {
						t.Fatalf("second GetKeyspace failed: %v", err)
					}
					assertExpectedQueries(t, ctrl, noQueries)
				}
			})
		}
	})

	t.Run("GetTable", func(t *testing.T) {
		t.Parallel()
		tests := []struct {
			name            string
			knownKeyspaces  map[string][]tableInfo
			populateKs      map[string][]string
			enableFunctions bool // session.hasAggregatesAndFunctions
			event           frame
			getTable        [2]string // [ks, table]
			wantError       bool
			expectedQueries map[string]int // nil = skip check; empty = expect 0 queries
			expectNoRequery bool
		}{
			{
				name: "after table event: refreshes only that table",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {
						{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
						{name: "tbl_b", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
					},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				event:           &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
				getTable:        [2]string{"test_ks", "tbl_a"},
				expectedQueries: tableRefresh,
				expectNoRequery: true,
			},
			{
				name:            "after table event: other table returns cached directly",
				populateKs:      map[string][]string{"test_ks": {"tbl_a", "tbl_b"}},
				event:           &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
				getTable:        [2]string{"test_ks", "tbl_b"},
				expectedQueries: noQueries,
			},
			{
				name: "after keyspace event: refreshes full keyspace",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				event:           &frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
				getTable:        [2]string{"test_ks", "tbl_a"},
				expectedQueries: fullRefresh("test_ks"),
				expectNoRequery: true,
			},
			{
				name: "after type event: refreshes only types",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs: map[string][]string{"test_ks": {"tbl_a"}},
				event:      &frm.SchemaChangeType{Change: "CREATED", Keyspace: "test_ks", Object: "my_type"},
				getTable:   [2]string{"test_ks", "tbl_a"},
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.types WHERE keyspace_name = ?":                               1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				expectNoRequery: true,
			},
			{
				name: "after function event: refreshes functions and aggregates",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				enableFunctions: true,
				event:           &frm.SchemaChangeFunction{Change: "CREATED", Keyspace: "test_ks", Name: "fn", Args: []string{"int"}},
				getTable:        [2]string{"test_ks", "tbl_a"},
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.functions WHERE keyspace_name = ?":                           1,
					"SELECT * FROM system_schema.aggregates WHERE keyspace_name = ?":                          1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				expectNoRequery: true,
			},
			{
				name: "after aggregate event: refreshes functions and aggregates",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs:      map[string][]string{"test_ks": {"tbl_a"}},
				enableFunctions: true,
				event:           &frm.SchemaChangeAggregate{Change: "CREATED", Keyspace: "test_ks", Name: "agg", Args: []string{"int"}},
				getTable:        [2]string{"test_ks", "tbl_a"},
				expectedQueries: map[string]int{
					"SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?": 1,
					"SELECT * FROM system_schema.functions WHERE keyspace_name = ?":                           1,
					"SELECT * FROM system_schema.aggregates WHERE keyspace_name = ?":                          1,
					"DESCRIBE KEYSPACE test_ks WITH INTERNALS":                                                1,
				},
				expectNoRequery: true,
			},
			{
				name: "unknown table: returns error",
				knownKeyspaces: map[string][]tableInfo{
					"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
				},
				populateKs: map[string][]string{"test_ks": {"tbl_a"}},
				getTable:   [2]string{"test_ks", "nonexistent"},
				wantError:  true,
			},
			{
				name:      "unknown keyspace: returns error",
				getTable:  [2]string{"nonexistent", "tbl_a"},
				wantError: true,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()
				knownKs := tt.knownKeyspaces
				if knownKs == nil {
					knownKs = map[string][]tableInfo{}
				}
				ctrl := &schemaDataMock{knownKeyspaces: knownKs}
				s := newSchemaEventTestSessionWithMock(ctrl)
				defer s.Close()
				if tt.enableFunctions {
					s.hasAggregatesAndFunctions = true
				}
				for ks, tables := range tt.populateKs {
					populateKeyspace(s, ks, tables...)
				}
				if tt.event != nil {
					s.handleSchemaEvent([]frame{tt.event})
				}

				ctrl.resetQueries()

				tbl, err := s.metadataDescriber.GetTable(tt.getTable[0], tt.getTable[1])
				if tt.wantError {
					if err == nil {
						t.Fatal("expected error")
					}
					return
				}
				if err != nil {
					t.Fatalf("GetTable failed: %v", err)
				}
				if tbl.Name != tt.getTable[1] {
					t.Fatalf("expected table %s, got %s", tt.getTable[1], tbl.Name)
				}
				if tt.expectedQueries != nil {
					assertExpectedQueries(t, ctrl, tt.expectedQueries)
				}
				if tt.expectNoRequery {
					ctrl.resetQueries()
					_, err = s.metadataDescriber.GetTable(tt.getTable[0], tt.getTable[1])
					if err != nil {
						t.Fatalf("second GetTable failed: %v", err)
					}
					assertExpectedQueries(t, ctrl, noQueries)
				}
			})
		}
	})

	t.Run("batch/multiple_table_events", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: map[string][]tableInfo{
				"test_ks": {
					{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
					{name: "tbl_b", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
					{name: "tbl_c", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
				},
			},
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a", "tbl_b", "tbl_c")

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
			&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_b"},
		})

		ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks")
		if _, ok := ks.Tables["tbl_a"]; ok {
			t.Fatal("tbl_a should be invalidated")
		}
		if _, ok := ks.Tables["tbl_b"]; ok {
			t.Fatal("tbl_b should be invalidated")
		}
		if _, ok := ks.Tables["tbl_c"]; !ok {
			t.Fatal("tbl_c should still be cached")
		}

		ctrl.resetQueries()

		_, err := s.metadataDescriber.GetTable("test_ks", "tbl_a")
		if err != nil {
			t.Fatalf("GetTable(tbl_a) failed: %v", err)
		}
		if ctrl.getQueryCount() == 0 {
			t.Fatal("expected queries for tbl_a")
		}

		ctrl.resetQueries()

		_, err = s.metadataDescriber.GetTable("test_ks", "tbl_b")
		if err != nil {
			t.Fatalf("GetTable(tbl_b) failed: %v", err)
		}
		if ctrl.getQueryCount() == 0 {
			t.Fatal("expected queries for tbl_b")
		}

		ctrl.resetQueries()

		_, err = s.metadataDescriber.GetTable("test_ks", "tbl_c")
		if err != nil {
			t.Fatalf("GetTable(tbl_c) failed: %v", err)
		}
		if got := ctrl.getQueryCount(); got != 0 {
			t.Fatalf("tbl_c not invalidated, expected 0 queries, got %d", got)
		}
	})

	t.Run("function event without UDF/UDA support: clears flag without wiping data", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: map[string][]tableInfo{
				"test_ks": {{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}}},
			},
		}
		s := newSchemaEventTestSessionWithMock(ctrl) // hasAggregatesAndFunctions = false
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")

		// Pre-seed functions/aggregates: a spurious invalidation on a
		// pre-2.2 server must not wipe them.
		ks, ok := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks")
		if !ok {
			t.Fatal("test_ks should be cached")
		}
		ks = ks.Clone()
		ks.Functions = map[string]*FunctionMetadata{"fn": {Name: "fn"}}
		ks.Aggregates = map[string]*AggregateMetadata{"agg": {Name: "agg"}}
		s.metadataDescriber.metadata.keyspaceMetadata.set("test_ks", ks)

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeFunction{Change: "CREATED", Keyspace: "test_ks", Name: "fn2", Args: []string{"int"}},
		})

		ctrl.resetQueries()

		ksAfter, err := s.metadataDescriber.GetKeyspace("test_ks")
		if err != nil {
			t.Fatalf("GetKeyspace failed: %v", err)
		}
		for _, stmt := range ctrl.getStatements() {
			if strings.Contains(stmt, "system_schema.functions") || strings.Contains(stmt, "system_schema.aggregates") {
				t.Fatalf("expected no functions/aggregates queries on a server without UDF/UDA support, got %q", stmt)
			}
		}
		if _, ok := ksAfter.Functions["fn"]; !ok {
			t.Fatal("pre-existing Functions data was wiped despite hasAggregatesAndFunctions=false")
		}
		if _, ok := ksAfter.Aggregates["agg"]; !ok {
			t.Fatal("pre-existing Aggregates data was wiped despite hasAggregatesAndFunctions=false")
		}

		// The dirty flags must still be cleared, otherwise GetKeyspace would
		// keep retrying a refresh that can never succeed on this server.
		if ksAfter.needsPartialRefresh() {
			t.Fatal("expected needsPartialRefresh to be false after handling the event")
		}
	})

	t.Run("batch/mixed_keyspace_and_table_events", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: map[string][]tableInfo{
				"test_ks": {
					{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
				},
			},
		}
		policy := &trackingPolicy{}
		s := newSchemaEventTestSession(ctrl, policy, "")
		defer s.Close()
		s.useSystemSchema = true
		s.hasAggregatesAndFunctions = false
		populateKeyspace(s, "test_ks", "tbl_a")

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeTable{Change: "CREATED", Keyspace: "test_ks", Object: "tbl_a"},
			&frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
		})

		if got := ctrl.getAwaitSchemaAgreementCalls(); got != 1 {
			t.Fatalf("awaitSchemaAgreement: got %d, want 1", got)
		}
		if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks"); found {
			t.Fatal("keyspace should have been removed from cache by keyspace event")
		}

		ctrl.resetQueries()

		ks, err := s.metadataDescriber.GetKeyspace("test_ks")
		if err != nil {
			t.Fatalf("GetKeyspace failed: %v", err)
		}
		if ks.Name != "test_ks" {
			t.Fatalf("expected test_ks, got %s", ks.Name)
		}
		if got := ctrl.getQueryCount(); got == 0 {
			t.Fatal("expected queries after keyspace was cleared")
		}
	})
}

// TestSchemaRefreshConcurrent validates that concurrent GetKeyspace/GetTable
// calls for an uncached or invalidated keyspace result in only a single set
// of schema queries, not one per caller.
func TestSchemaRefreshConcurrent(t *testing.T) {
	t.Parallel()

	const concurrency = 10

	knownKeyspaces := map[string][]tableInfo{
		"test_ks": {
			{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
		},
	}

	fullRefreshCount := 7  // keyspace + tables + columns + types + indexes + views + DESCRIBE
	tableRefreshCount := 4 // tables + columns + indexes + views (filtered by table_name)

	t.Run("GetKeyspace/uncached", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: knownKeyspaces,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = s.metadataDescriber.GetKeyspace("test_ks")
			}()
		}
		wg.Wait()

		if got := ctrl.getQueryCount(); got != fullRefreshCount {
			t.Errorf("expected %d queries (single full refresh), got %d", fullRefreshCount, got)
		}
	})

	t.Run("GetKeyspace/after_invalidation", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: knownKeyspaces,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeKeyspace{Change: "UPDATED", Keyspace: "test_ks"},
		})

		ctrl.resetQueries()

		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = s.metadataDescriber.GetKeyspace("test_ks")
			}()
		}
		wg.Wait()

		if got := ctrl.getQueryCount(); got != fullRefreshCount {
			t.Errorf("expected %d queries (single full refresh), got %d", fullRefreshCount, got)
		}
	})

	t.Run("GetTable/after_table_invalidation", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: knownKeyspaces,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
		})

		ctrl.resetQueries()

		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}()
		}
		wg.Wait()

		if got := ctrl.getQueryCount(); got != tableRefreshCount {
			t.Errorf("expected %d queries (single table refresh), got %d", tableRefreshCount, got)
		}
	})

	t.Run("GetTable/stale_snapshot_after_refresh_does_not_refresh_twice", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: knownKeyspaces,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")

		s.handleSchemaEvent([]frame{
			&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "test_ks", Object: "tbl_a"},
		})

		staleKeyspace, wasReloaded, err := s.metadataDescriber.getKeyspaceInternal("test_ks")
		if err != nil {
			t.Fatalf("getKeyspaceInternal returned unexpected error: %v", err)
		}
		if _, found := staleKeyspace.Tables["tbl_a"]; found {
			t.Fatal("expected stale keyspace snapshot to have invalidated table removed")
		}

		if err := s.metadataDescriber.deduplicatedRefreshTable("test_ks", "tbl_a"); err != nil {
			t.Fatalf("deduplicatedRefreshTable returned unexpected error: %v", err)
		}

		ctrl.resetQueries()

		tbl, refreshNeeded, err := s.metadataDescriber.getTableFromSnapshot("test_ks", "tbl_a", staleKeyspace, wasReloaded)
		if err != nil {
			t.Fatalf("getTableFromSnapshot returned unexpected error: %v", err)
		}
		if refreshNeeded {
			t.Fatal("expected latest published keyspace metadata to suppress an extra refresh")
		}
		if tbl == nil || tbl.Name != "tbl_a" {
			t.Fatalf("unexpected table metadata: %#v", tbl)
		}
		if got := ctrl.getQueryCount(); got != 0 {
			t.Fatalf("expected stale snapshot lookup to avoid extra queries, got %d", got)
		}
	})
}

// TestConcurrentSchemaRefreshErrorHandling verifies that concurrent
// GetKeyspace and GetTable calls behave correctly when the underlying
// schema queries succeed or fail, including mixed scenarios where
// errors are injected mid-flight.
func TestConcurrentSchemaRefreshErrorHandling(t *testing.T) {
	t.Parallel()

	const concurrency = 10

	defaultTables := map[string][]tableInfo{
		"test_ks": {
			{name: "tbl_a", columns: []columnInfo{{name: "id", kind: "partition_key", position: 0}}},
			{name: "tbl_b", columns: []columnInfo{{name: "pk", kind: "partition_key", position: 0}}},
		},
	}

	t.Run("GetKeyspace/all_succeed", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		var wg sync.WaitGroup
		results := make([]*KeyspaceMetadata, concurrency)
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = s.metadataDescriber.GetKeyspace("test_ks")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] != nil {
				t.Errorf("goroutine %d: unexpected error: %v", i, errs[i])
			}
			if results[i] == nil {
				t.Errorf("goroutine %d: got nil metadata", i)
			} else if results[i].Name != "test_ks" {
				t.Errorf("goroutine %d: expected keyspace test_ks, got %s", i, results[i].Name)
			}
		}
	})

	t.Run("GetKeyspace/all_fail", func(t *testing.T) {
		t.Parallel()
		injectedErr := fmt.Errorf("injected query failure")
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
			queryError:     injectedErr,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		var wg sync.WaitGroup
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = s.metadataDescriber.GetKeyspace("test_ks")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] == nil {
				t.Errorf("goroutine %d: expected error, got nil", i)
			}
		}
	})

	t.Run("GetKeyspace/fail_then_succeed", func(t *testing.T) {
		t.Parallel()
		// First wave fails, second wave succeeds — verifies singleflight
		// does not cache the error permanently.
		injectedErr := fmt.Errorf("transient failure")
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
			queryError:     injectedErr,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		// Wave 1: all fail.
		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = s.metadataDescriber.GetKeyspace("test_ks")
			}()
		}
		wg.Wait()

		// Clear error and retry — should succeed.
		ctrl.setQueryError(nil)
		ctrl.resetQueries()

		ks, err := s.metadataDescriber.GetKeyspace("test_ks")
		if err != nil {
			t.Fatalf("second attempt should succeed, got: %v", err)
		}
		if ks.Name != "test_ks" {
			t.Fatalf("expected keyspace test_ks, got %s", ks.Name)
		}
	})

	t.Run("GetKeyspace/nonexistent_keyspace", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		var wg sync.WaitGroup
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = s.metadataDescriber.GetKeyspace("no_such_ks")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] == nil {
				t.Errorf("goroutine %d: expected ErrKeyspaceDoesNotExist, got nil", i)
			}
		}
	})

	t.Run("GetTable/all_succeed", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")

		var wg sync.WaitGroup
		results := make([]*TableMetadata, concurrency)
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				results[idx], errs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] != nil {
				t.Errorf("goroutine %d: unexpected error: %v", i, errs[i])
			}
			if results[i] == nil {
				t.Errorf("goroutine %d: got nil table metadata", i)
			} else if results[i].Name != "tbl_a" {
				t.Errorf("goroutine %d: expected tbl_a, got %s", i, results[i].Name)
			}
		}
	})

	t.Run("GetTable/all_fail", func(t *testing.T) {
		t.Parallel()
		injectedErr := fmt.Errorf("injected table query failure")
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryError:     injectedErr,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")

		var wg sync.WaitGroup
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] == nil {
				t.Errorf("goroutine %d: expected error, got nil", i)
			}
		}
	})

	t.Run("GetTable/fail_then_succeed", func(t *testing.T) {
		t.Parallel()
		injectedErr := fmt.Errorf("transient table failure")
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
			queryError:     injectedErr,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")

		// Wave 1: all fail.
		var wg sync.WaitGroup
		for range concurrency {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}()
		}
		wg.Wait()

		// Clear error, re-invalidate (the failed refresh may have left
		// tablesInvalidated in an inconsistent state), and retry.
		ctrl.setQueryError(nil)
		ctrl.resetQueries()
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")

		tbl, err := s.metadataDescriber.GetTable("test_ks", "tbl_a")
		if err != nil {
			t.Fatalf("second attempt should succeed, got: %v", err)
		}
		if tbl.Name != "tbl_a" {
			t.Fatalf("expected tbl_a, got %s", tbl.Name)
		}
	})

	t.Run("GetTable/nonexistent_table", func(t *testing.T) {
		t.Parallel()
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     10 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a")

		var wg sync.WaitGroup
		errs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = s.metadataDescriber.GetTable("test_ks", "no_such_table")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if errs[i] == nil {
				t.Errorf("goroutine %d: expected ErrNotFound, got nil", i)
			}
		}
	})

	t.Run("GetKeyspace_and_GetTable/concurrent_mixed", func(t *testing.T) {
		t.Parallel()
		// Exercises the interplay between concurrent keyspace and table
		// refreshes hitting the singleflight groups simultaneously.
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     5 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()

		var wg sync.WaitGroup
		ksErrs := make([]error, concurrency)
		tblErrs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(2)
			go func(idx int) {
				defer wg.Done()
				_, ksErrs[idx] = s.metadataDescriber.GetKeyspace("test_ks")
			}(i)
			go func(idx int) {
				defer wg.Done()
				_, tblErrs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if ksErrs[i] != nil {
				t.Errorf("GetKeyspace goroutine %d: unexpected error: %v", i, ksErrs[i])
			}
			if tblErrs[i] != nil {
				t.Errorf("GetTable goroutine %d: unexpected error: %v", i, tblErrs[i])
			}
		}
	})

	t.Run("GetTable/different_tables_concurrent", func(t *testing.T) {
		t.Parallel()
		// Two different tables invalidated concurrently: each gets its own
		// singleflight key, so both refresh independently.
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     5 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a", "tbl_b")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_b")

		var wg sync.WaitGroup
		aErrs := make([]error, concurrency)
		bErrs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(2)
			go func(idx int) {
				defer wg.Done()
				_, aErrs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}(i)
			go func(idx int) {
				defer wg.Done()
				_, bErrs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_b")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if aErrs[i] != nil {
				t.Errorf("tbl_a goroutine %d: unexpected error: %v", i, aErrs[i])
			}
			if bErrs[i] != nil {
				t.Errorf("tbl_b goroutine %d: unexpected error: %v", i, bErrs[i])
			}
		}

		// Verify both tables are now cached.
		for _, name := range []string{"tbl_a", "tbl_b"} {
			tbl, err := s.metadataDescriber.GetTable("test_ks", name)
			if err != nil {
				t.Errorf("GetTable(%s) after refresh: %v", name, err)
			} else if tbl.Name != name {
				t.Errorf("expected %s, got %s", name, tbl.Name)
			}
		}
	})

	t.Run("GetTable/different_tables_one_fails", func(t *testing.T) {
		t.Parallel()
		// tbl_a exists in the mock, tbl_x does not — concurrent refreshes
		// for both: one succeeds, one gets ErrNotFound.
		ctrl := &schemaDataMock{
			knownKeyspaces: defaultTables,
			queryDelay:     5 * time.Millisecond,
		}
		s := newSchemaEventTestSessionWithMock(ctrl)
		defer s.Close()
		populateKeyspace(s, "test_ks", "tbl_a", "tbl_x")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_a")
		s.metadataDescriber.invalidateTableSchema("test_ks", "tbl_x")

		var wg sync.WaitGroup
		aErrs := make([]error, concurrency)
		xErrs := make([]error, concurrency)
		for i := range concurrency {
			wg.Add(2)
			go func(idx int) {
				defer wg.Done()
				_, aErrs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_a")
			}(i)
			go func(idx int) {
				defer wg.Done()
				_, xErrs[idx] = s.metadataDescriber.GetTable("test_ks", "tbl_x")
			}(i)
		}
		wg.Wait()

		for i := range concurrency {
			if aErrs[i] != nil {
				t.Errorf("tbl_a goroutine %d: unexpected error: %v", i, aErrs[i])
			}
			if xErrs[i] == nil {
				t.Errorf("tbl_x goroutine %d: expected ErrNotFound, got nil", i)
			}
		}
	})
}

func TestPartialRefreshCreateStmts(t *testing.T) {
	t.Parallel()

	const fresh = "CREATE KEYSPACE test_ks WITH tablets = {'enabled': false};"
	tests := []struct {
		name         string
		describeText string
		describeErr  error
		wantErr      bool
		want         string
	}{
		{name: "publishes refetched DESCRIBE", describeText: fresh, want: fresh},
		{name: "unsupported DESCRIBE clears CreateStmts", want: ""},
		{name: "DESCRIBE failure keeps cache dirty and unchanged", describeText: fresh, describeErr: errors.New("boom"), wantErr: true, want: "old describe"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := &schemaDataMock{
				knownKeyspaces: map[string][]tableInfo{"test_ks": {}},
				describeText:   tt.describeText,
				describeErr:    tt.describeErr,
			}
			s := newSchemaEventTestSessionWithMock(ctrl)
			defer s.Close()
			populateKeyspace(s, "test_ks", "tbl_a")
			s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("test_ks", func(ks *KeyspaceMetadata) {
				ks.CreateStmts = "old describe"
			})
			s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "test_ks", Object: "my_type"}})

			_, err := s.metadataDescriber.GetKeyspace("test_ks")
			if (err != nil) != tt.wantErr {
				t.Fatalf("GetKeyspace err = %v, wantErr %v", err, tt.wantErr)
			}
			ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks")
			if ks.CreateStmts != tt.want {
				t.Fatalf("CreateStmts = %q, want %q", ks.CreateStmts, tt.want)
			}
			if tt.wantErr && !ks.typesInvalidated {
				t.Fatal("cache should stay dirty after a failed partial refresh")
			}
		})
	}
}

// A keyspace dropped after a TYPE event (DROPPED event missed) must be evicted
// and reported missing, not served dirty behind a generic DESCRIBE error.
func TestPartialRefreshDroppedKeyspaceEvicted(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})

	ctrl.mu.Lock()
	delete(ctrl.knownKeyspaces, "ks1")
	ctrl.describeErr = errors.New("Keyspace 'ks1' does not exist")
	ctrl.mu.Unlock()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if !errors.Is(err, ErrKeyspaceDoesNotExist) {
		t.Fatalf("GetKeyspace err = %v, want ErrKeyspaceDoesNotExist", err)
	}
	if ks != nil {
		t.Fatal("GetKeyspace returned stale metadata alongside the error")
	}
	if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); found {
		t.Fatal("dropped keyspace is still cached")
	}
	s.metadataDescriber.metadata.tabletsMetadata.Flush()
	requireTablets(t, s, map[string]bool{"ks1.t1": false, "ks1.t2": false, "ks2.t3": true})
}

// Without DESCRIBE support only the keyspace query can reveal the drop.
func TestPartialRefreshDroppedKeyspaceNoDescribe(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})

	ctrl.mu.Lock()
	delete(ctrl.knownKeyspaces, "ks1")
	ctrl.mu.Unlock()

	if _, err := s.metadataDescriber.GetKeyspace("ks1"); !errors.Is(err, ErrKeyspaceDoesNotExist) {
		t.Fatalf("GetKeyspace err = %v, want ErrKeyspaceDoesNotExist", err)
	}
	if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); found {
		t.Fatal("dropped keyspace is still cached")
	}
}

// Default sessions skip the UDF/UDA tables, but DESCRIBE must still be refetched
// after a function event so ToCQL includes the new function.
func TestPartialRefreshFunctionEventWithoutFunctionTables(t *testing.T) {
	t.Parallel()
	const fresh = "CREATE KEYSPACE test_ks WITH tablets = {'enabled': false};\nCREATE FUNCTION test_ks.fn(a int) ..."
	ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{"test_ks": {}}, describeText: fresh}
	s := newSchemaEventTestSessionWithMock(ctrl) // hasAggregatesAndFunctions=false
	defer s.Close()
	populateKeyspace(s, "test_ks", "tbl_a")
	s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("test_ks", func(ks *KeyspaceMetadata) {
		ks.CreateStmts = "old describe"
	})
	s.handleSchemaEvent([]frame{&frm.SchemaChangeFunction{Change: "CREATED", Keyspace: "test_ks", Name: "fn", Args: []string{"int"}}})

	ks, err := s.metadataDescriber.GetKeyspace("test_ks")
	if err != nil {
		t.Fatal(err)
	}
	if ks.CreateStmts != fresh {
		t.Fatalf("CreateStmts = %q, want refetched DESCRIBE text", ks.CreateStmts)
	}
	if ks.needsPartialRefresh() {
		t.Fatal("function/aggregate flags still dirty after the partial refresh")
	}
	if !slices.ContainsFunc(ctrl.getStatements(), func(stmt string) bool { return strings.Contains(stmt, "system_schema.keyspaces") }) {
		t.Fatal("existence query was not issued")
	}
}

// ALTER TYPE emits TABLE UPDATED for dependent tables; GetKeyspace must not
// return the keyspace with those tables missing.
func TestGetKeyspaceRefetchesInvalidatedTables(t *testing.T) {
	t.Parallel()
	s, _ := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{
		&frm.SchemaChangeType{Change: "UPDATED", Keyspace: "ks1", Object: "my_type"},
		&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"},
	})

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"t1", "t2"} {
		if _, ok := ks.Tables[name]; !ok {
			t.Errorf("table %s missing from GetKeyspace result", name)
		}
	}
	if len(ks.tablesInvalidated) != 0 {
		t.Errorf("tablesInvalidated = %v, want empty", ks.tablesInvalidated)
	}
}

func usedFullTableQuery(ctrl *schemaDataMock) bool {
	return slices.ContainsFunc(ctrl.getStatements(), func(stmt string) bool {
		return strings.Contains(stmt, "system_schema.tables") && !strings.Contains(stmt, "table_name = ?")
	})
}

func TestGetKeyspaceTableRefreshFailureFallsBackToFull(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})
	ctrl.mu.Lock()
	ctrl.iterFor = func(stmt string) *Iter {
		if strings.Contains(stmt, "table_name = ?") {
			return &Iter{err: errors.New("timeout")}
		}
		return nil
	}
	ctrl.mu.Unlock()
	ctrl.resetQueries()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ks.Tables["t1"]; !ok || len(ks.tablesInvalidated) != 0 {
		t.Fatalf("t1 present = %v, tablesInvalidated = %v", ok, ks.tablesInvalidated)
	}
	perTable := 0
	for _, stmt := range ctrl.getStatements() {
		if strings.Contains(stmt, "system_schema.tables") && strings.Contains(stmt, "table_name = ?") {
			perTable++
		}
	}
	if perTable != 1 || !usedFullTableQuery(ctrl) {
		t.Fatalf("want one per-table attempt then a full refresh, got %d per-table, full = %v", perTable, usedFullTableQuery(ctrl))
	}
}

func TestGetKeyspaceInvalidatedTableDropped(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})
	ctrl.mu.Lock()
	ctrl.knownKeyspaces["ks1"] = slices.DeleteFunc(ctrl.knownKeyspaces["ks1"], func(ti tableInfo) bool { return ti.name == "t1" })
	ctrl.mu.Unlock()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ks.Tables["t1"]; ok || len(ks.tablesInvalidated) != 0 {
		t.Fatalf("t1 present = %v, tablesInvalidated = %v", ok, ks.tablesInvalidated)
	}
}

// One table refresh republishes the entry, the next fails, and the keyspace is
// gone: the fallback must still evict the now-current entry.
func TestGetKeyspaceTableRefreshEvictsDroppedKeyspace(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{
		&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"},
		&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t2"},
	})
	perTable := 0
	ctrl.mu.Lock()
	ctrl.iterFor = func(stmt string) *Iter {
		if !strings.Contains(stmt, "system_schema.tables") || !strings.Contains(stmt, "table_name = ?") {
			return nil
		}
		if perTable++; perTable == 1 {
			return nil
		}
		ctrl.mu.Lock()
		delete(ctrl.knownKeyspaces, "ks1")
		ctrl.mu.Unlock()
		return &Iter{err: errors.New("timeout")}
	}
	ctrl.mu.Unlock()

	if _, err := s.metadataDescriber.GetKeyspace("ks1"); !errors.Is(err, ErrKeyspaceDoesNotExist) {
		t.Fatalf("err = %v, want ErrKeyspaceDoesNotExist", err)
	}
	if _, found := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); found {
		t.Fatal("dropped keyspace is still cached")
	}
}

// A per-table refresh must load the columns of the table's views too, or
// GetKeyspace returns views without a partition key.
func TestGetKeyspaceTableRefreshKeepsViewColumns(t *testing.T) {
	t.Parallel()
	pk := []columnInfo{{name: "id", kind: "partition_key"}}
	ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{
		"ks1": {{name: "t1", columns: pk, views: []tableInfo{{name: "v1", columns: pk}}}},
	}}
	s := newSchemaEventTestSessionWithMock(ctrl)
	defer s.Close()
	if _, err := s.metadataDescriber.GetKeyspace("ks1"); err != nil {
		t.Fatal(err)
	}
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	view, ok := ks.Views["v1"]
	if !ok {
		t.Fatal("view v1 missing")
	}
	if _, ok := view.Columns["id"]; !ok || len(view.PartitionKey) != 1 {
		t.Fatalf("view v1 columns = %v, partition key = %v", view.Columns, view.PartitionKey)
	}
}

// Token-aware routing needs only replication, so it must not refetch tables:
// it runs under the policy lock and a failed refetch would drop the replicas.
func TestTokenAwareKeyspaceLookupSkipsTableRefetch(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})
	ctrl.resetQueries()

	policy := TokenAwareHostPolicy(RoundRobinHostPolicy()).(*tokenAwareHostPolicy)
	policy.Init(s)
	if _, err := policy.getKeyspaceMetadata("ks1"); err != nil {
		t.Fatal(err)
	}
	if stmts := ctrl.getStatements(); len(stmts) != 0 {
		t.Fatalf("want no queries, got:\n%s", strings.Join(stmts, "\n"))
	}
}

func TestGetKeyspaceManyInvalidatedTablesUsesFullRefresh(t *testing.T) {
	t.Parallel()
	var tables []tableInfo
	var events []frame
	for i := range 5 {
		name := fmt.Sprintf("t%d", i)
		tables = append(tables, tableInfo{name: name, columns: []columnInfo{{name: "id", kind: "partition_key"}}})
		events = append(events, &frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: name})
	}
	ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{"ks1": tables}}
	s := newSchemaEventTestSessionWithMock(ctrl)
	defer s.Close()
	if _, err := s.metadataDescriber.GetKeyspace("ks1"); err != nil {
		t.Fatal(err)
	}
	s.handleSchemaEvent(events)
	ctrl.resetQueries()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if len(ks.Tables) != 5 || len(ks.tablesInvalidated) != 0 {
		t.Fatalf("tables = %d, tablesInvalidated = %v", len(ks.Tables), ks.tablesInvalidated)
	}
	if !usedFullTableQuery(ctrl) || slices.ContainsFunc(ctrl.getStatements(), func(stmt string) bool { return strings.Contains(stmt, "table_name = ?") }) {
		t.Fatalf("want one full refresh and no per-table queries, got:\n%s", strings.Join(ctrl.getStatements(), "\n"))
	}
}

// Another query failing alongside must not hide the drop.
func TestPartialRefreshDroppedKeyspaceWinsOverOtherErrors(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})

	ctrl.mu.Lock()
	delete(ctrl.knownKeyspaces, "ks1")
	typesFailed := make(chan struct{})
	ctrl.iterFor = func(stmt string) *Iter {
		switch {
		case strings.Contains(stmt, "system_schema.types"):
			close(typesFailed)
			return &Iter{err: errors.New("timeout")}
		case strings.Contains(stmt, "system_schema.keyspaces"):
			// Let the types error reach errgroup first, so it is the one kept.
			<-typesFailed
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	ctrl.mu.Unlock()

	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	if err := s.metadataDescriber.refreshPartialKeyspaceSchema("ks1", ks); !errors.Is(err, ErrKeyspaceDoesNotExist) {
		t.Fatalf("err = %v, want ErrKeyspaceDoesNotExist", err)
	}
}

// A late "does not exist" must not evict a keyspace recreated in the meantime.
func TestEvictKeyspaceSkipsRecreated(t *testing.T) {
	t.Parallel()
	s, _ := refreshAllSchemaSession(t)
	kms := &s.metadataDescriber.metadata.keyspaceMetadata

	stale, _ := kms.getKeyspace("ks1")
	recreated := stale.Clone()
	kms.set("ks1", recreated)

	s.metadataDescriber.evictKeyspace("ks1", stale)
	s.metadataDescriber.metadata.tabletsMetadata.Flush()
	if _, found := kms.getKeyspace("ks1"); !found {
		t.Fatal("recreated keyspace was evicted by a stale result")
	}
	requireTablets(t, s, map[string]bool{"ks1.t1": true, "ks1.t2": true, "ks2.t3": true})

	s.metadataDescriber.evictKeyspace("ks1", recreated)
	s.metadataDescriber.metadata.tabletsMetadata.Flush()
	if _, found := kms.getKeyspace("ks1"); found {
		t.Fatal("keyspace not evicted when the cached entry matches")
	}
	requireTablets(t, s, map[string]bool{"ks1.t1": false, "ks1.t2": false, "ks2.t3": true})
}

// A category invalidated mid-fetch stays dirty, so the fetched DESCRIBE
// text must not be published.
func TestPartialRefreshCreateStmtsDirtyCategory(t *testing.T) {
	t.Parallel()
	ctrl := &schemaDataMock{
		knownKeyspaces: map[string][]tableInfo{"test_ks": {}},
		describeText:   "CREATE KEYSPACE test_ks;",
	}
	s := newSchemaEventTestSessionWithMock(ctrl)
	defer s.Close()
	s.hasAggregatesAndFunctions = true
	populateKeyspace(s, "test_ks", "tbl_a")
	s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("test_ks", func(ks *KeyspaceMetadata) {
		ks.CreateStmts = "old describe"
	})
	var once sync.Once
	ctrl.onQuerySystem = func(stmt string) {
		if strings.Contains(stmt, "system_schema.functions") {
			once.Do(func() { s.metadataDescriber.invalidateTypesSchema("test_ks") })
		}
	}
	s.metadataDescriber.invalidateTypesSchema("test_ks")
	s.metadataDescriber.invalidateFunctionsSchema("test_ks")

	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks")
	if err := s.metadataDescriber.refreshPartialKeyspaceSchema("test_ks", ks); err != nil {
		t.Fatal(err)
	}
	ks, _ = s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("test_ks")
	if !ks.typesInvalidated || ks.functionsInvalidated {
		t.Fatalf("want types dirty and functions clean, got types=%v functions=%v", ks.typesInvalidated, ks.functionsInvalidated)
	}
	if ks.CreateStmts != "" {
		t.Fatalf("CreateStmts = %q, want empty while a category is dirty", ks.CreateStmts)
	}
}

// Invalidations landing during every partial attempt and the fallback full
// refresh must not leave GetKeyspace returning a dirty entry.
func TestGetKeyspaceDirtyAfterFallback(t *testing.T) {
	t.Parallel()
	ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{"test_ks": {}}}
	s := newSchemaEventTestSessionWithMock(ctrl)
	defer s.Close()
	populateKeyspace(s, "test_ks", "tbl_a")
	var n atomic.Int32
	ctrl.onQuerySystem = func(stmt string) {
		// Calls 1-3: partial attempts; 4: the fallback full refresh.
		if strings.Contains(stmt, "system_schema.types") && n.Add(1) <= 4 {
			s.metadataDescriber.invalidateTypesSchema("test_ks")
		}
	}
	s.metadataDescriber.invalidateTypesSchema("test_ks")

	ks, err := s.metadataDescriber.GetKeyspace("test_ks")
	if err != nil {
		t.Fatal(err)
	}
	if ks.needsPartialRefresh() {
		t.Fatal("GetKeyspace returned an entry that still needs a partial refresh")
	}
}

func TestCompileMetadataAggregateWithoutFinalFunc(t *testing.T) {
	t.Parallel()
	ks := &KeyspaceMetadata{Name: "ks"}
	aggs := []AggregateMetadata{{Name: "agg", stateFunc: "missing"}}
	compileMetadata(ks, nil, nil, nil, aggs, nil, nil, nil, nil)
	if _, ok := ks.Aggregates["agg"]; !ok {
		t.Fatal("aggregate not compiled")
	}
}

func TestRefreshKeyspaceQuotesDescribeName(t *testing.T) {
	for name, want := range map[string]string{
		"lower_ks": `DESCRIBE KEYSPACE lower_ks WITH INTERNALS`,
		"MyKs":     `DESCRIBE KEYSPACE "MyKs" WITH INTERNALS`,
		`My"Ks`:    `DESCRIBE KEYSPACE "My""Ks" WITH INTERNALS`,
	} {
		ctrl := &schemaDataMock{knownKeyspaces: map[string][]tableInfo{name: nil}}
		s := newSchemaEventTestSessionWithMock(ctrl)
		t.Cleanup(s.Close)
		if err := s.metadataDescriber.refreshKeyspaceSchema(name); err != nil {
			t.Fatalf("%s: refresh: %v", name, err)
		}
		stmts := ctrl.getStatements()
		if !slices.Contains(stmts, want) {
			t.Errorf("%s: want %q among queries:\n%s", name, want, strings.Join(stmts, "\n"))
		}
	}
}

// After ALTER TABLE, ToCQL must not return the old DESCRIBE text, nor fall
// back to the client-side renderer, which drops Scylla table options. The text
// may already be empty, e.g. cleared while a category was dirty.
func TestTableEventRefetchesCreateStmts(t *testing.T) {
	t.Parallel()
	for _, initial := range []string{"STALE DESCRIBE OUTPUT", ""} {
		t.Run(fmt.Sprintf("initial=%q", initial), func(t *testing.T) {
			t.Parallel()
			testTableEventRefetchesCreateStmts(t, initial, false)
		})
	}
	// The full refresh itself must record that the server returns DESCRIBE text.
	t.Run("loaded by full refresh", func(t *testing.T) {
		t.Parallel()
		testTableEventRefetchesCreateStmts(t, "LOADED DESCRIBE OUTPUT", true)
	})
}

func testTableEventRefetchesCreateStmts(t *testing.T, initial string, viaRefresh bool) {
	s, ctrl := refreshAllSchemaSession(t)
	if viaRefresh {
		ctrl.mu.Lock()
		ctrl.describeText = initial
		ctrl.mu.Unlock()
		if err := s.metadataDescriber.refreshKeyspaceSchema("ks1"); err != nil {
			t.Fatal(err)
		}
		if ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); ks.CreateStmts != initial {
			t.Fatalf("CreateStmts = %q after the full refresh, want %q", ks.CreateStmts, initial)
		}
	} else {
		s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("ks1", func(ks *KeyspaceMetadata) {
			ks.CreateStmts, ks.hasServerDescribe = initial, true
		})
	}
	s.handleSchemaEvent([]frame{
		&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"},
		&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t2"},
	})
	ctrl.mu.Lock()
	ctrl.describeText = "FRESH DESCRIBE OUTPUT"
	ctrl.mu.Unlock()
	ctrl.resetQueries()

	// GetTable alone must not pay for a keyspace-wide DESCRIBE.
	if _, err := s.metadataDescriber.GetTable("ks1", "t1"); err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(ctrl.getStatements(), func(stmt string) bool { return strings.HasPrefix(stmt, "DESCRIBE") }) {
		t.Fatalf("GetTable issued DESCRIBE:\n%s", strings.Join(ctrl.getStatements(), "\n"))
	}

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ks.Tables["t2"]; !ok {
		t.Fatal("t2 missing")
	}
	cql, err := ks.ToCQL()
	if err != nil {
		t.Fatalf("ToCQL: %v", err)
	}
	if cql != "FRESH DESCRIBE OUTPUT" {
		t.Fatalf("ToCQL = %q, want the refetched DESCRIBE text", cql)
	}
}

// Tables still invalidated after the bounded attempts must surface as an
// error, not as metadata whose Tables and ToCQL silently omit them. Here a
// type is dirtied during the forced full refresh, so the reread runs a partial
// refresh, and a TABLE event lands during that partial refresh's DESCRIBE.
func TestGetKeyspaceErrorsWhenTablesKeepChanging(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})
	var perTable atomic.Int32
	var fullDone, injected atomic.Bool
	ctrl.mu.Lock()
	ctrl.iterFor = func(stmt string) *Iter {
		switch {
		case strings.Contains(stmt, "system_schema.tables") && strings.Contains(stmt, "table_name = ?"):
			// Each per-table refresh sees the other table change, so the last attempt is a full refresh.
			s.metadataDescriber.invalidateTableSchema("ks1", []string{"t1", "t2"}[perTable.Add(1)%2])
		case strings.Contains(stmt, "system_schema.tables"):
			s.metadataDescriber.invalidateTypesSchema("ks1")
			fullDone.Store(true)
		case strings.HasPrefix(stmt, "DESCRIBE KEYSPACE") && fullDone.Load():
			// Only once the full refresh has published: no table pending, the type still dirty.
			if ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); len(ks.tablesInvalidated) == 0 &&
				ks.typesInvalidated && injected.CompareAndSwap(false, true) {
				s.metadataDescriber.invalidateTableSchema("ks1", "t2")
			}
		}
		return nil
	}
	ctrl.mu.Unlock()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if !injected.Load() {
		t.Fatal("the TABLE event was not injected after the full refresh")
	}
	if err == nil || ks != nil {
		t.Fatalf("GetKeyspace = (%v, %v), want an error and no metadata", ks, err)
	}
}

// DESCRIBE text a partial refresh fetched before a table refresh is older than
// that refresh, so it must not replace the cleared text.
func TestTableRefreshDuringPartialRefreshKeepsTextCleared(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})
	var once sync.Once
	ctrl.mu.Lock()
	ctrl.describeText = "OLD DESCRIBE OUTPUT"
	ctrl.iterFor = func(stmt string) *Iter {
		if strings.HasPrefix(stmt, "DESCRIBE KEYSPACE") {
			once.Do(func() {
				if err := s.metadataDescriber.refreshTableSchema("ks1", "t1"); err != nil {
					t.Errorf("table refresh: %v", err)
				}
			})
		}
		return nil
	}
	ctrl.mu.Unlock()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if ks.CreateStmts != "" {
		t.Fatalf("CreateStmts = %q, want cleared", ks.CreateStmts)
	}
}

// The same holds for DESCRIBE text a full refresh fetched before the table refresh.
func TestTableRefreshDuringFullRefreshKeepsTextCleared(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	var once sync.Once
	ctrl.mu.Lock()
	ctrl.describeText = "OLD DESCRIBE OUTPUT"
	ctrl.iterFor = func(stmt string) *Iter {
		if strings.HasPrefix(stmt, "DESCRIBE KEYSPACE") {
			once.Do(func() {
				if err := s.metadataDescriber.refreshTableSchema("ks1", "t1"); err != nil {
					t.Errorf("table refresh: %v", err)
				}
			})
		}
		return nil
	}
	ctrl.mu.Unlock()

	if err := s.metadataDescriber.refreshKeyspaceSchema("ks1"); err != nil {
		t.Fatal(err)
	}
	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	if ks.CreateStmts != "" {
		t.Fatalf("CreateStmts = %q, want cleared", ks.CreateStmts)
	}
}

// DESCRIBE text fetched while the table queries run may predate what they
// returned, so it must not survive the table refresh either.
func TestPartialRefreshDuringTableQueriesKeepsTextCleared(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})
	var once sync.Once
	ctrl.mu.Lock()
	ctrl.describeText = "OLD DESCRIBE OUTPUT"
	ctrl.iterFor = func(stmt string) *Iter {
		if strings.Contains(stmt, "system_schema.tables") && strings.Contains(stmt, "table_name = ?") {
			once.Do(func() {
				snapshot, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
				if err := s.metadataDescriber.refreshPartialKeyspaceSchema("ks1", snapshot); err != nil {
					t.Errorf("partial refresh: %v", err)
				}
			})
		}
		return nil
	}
	ctrl.mu.Unlock()

	if err := s.metadataDescriber.refreshTableSchema("ks1", "t1"); err != nil {
		t.Fatal(err)
	}
	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	if ks.CreateStmts != "" {
		t.Fatalf("CreateStmts = %q, want cleared", ks.CreateStmts)
	}
}

// A partial refresh that leaves a category dirty clears the text but keeps
// the higher seq, so older text cannot replace that clear later.
func TestPartialRefreshDirtyClearKeepsHigherSeq(t *testing.T) {
	t.Parallel()
	s, _ := refreshAllSchemaSession(t)
	s.handleSchemaEvent([]frame{&frm.SchemaChangeType{Change: "CREATED", Keyspace: "ks1", Object: "my_type"}})
	snapshot, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	high := invalidationGen.Add(1000)
	s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("ks1", func(ks *KeyspaceMetadata) {
		ks.CreateStmts, ks.createStmtsSeq = "", high
		ks.invalidateFunctions() // dirtied after the snapshot, so it stays dirty
	})

	if err := s.metadataDescriber.refreshPartialKeyspaceSchema("ks1", snapshot); err != nil {
		t.Fatal(err)
	}
	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	if ks.CreateStmts != "" || ks.createStmtsSeq < high {
		t.Fatalf("CreateStmts = %q, seq = %d, want cleared with seq >= %d", ks.CreateStmts, ks.createStmtsSeq, high)
	}
}

// A TABLE event during the DESCRIBE refetch still gets its table refreshed,
// rather than failing GetKeyspace with no retry.
func TestGetKeyspaceRefreshesTableInvalidatedDuringDescribeRefetch(t *testing.T) {
	t.Parallel()
	s, ctrl := refreshAllSchemaSession(t)
	s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("ks1", func(ks *KeyspaceMetadata) {
		ks.hasServerDescribe = true
	})
	s.handleSchemaEvent([]frame{&frm.SchemaChangeTable{Change: "UPDATED", Keyspace: "ks1", Object: "t1"}})
	var once sync.Once
	ctrl.mu.Lock()
	ctrl.describeText = "FRESH DESCRIBE OUTPUT"
	ctrl.iterFor = func(stmt string) *Iter {
		if strings.HasPrefix(stmt, "DESCRIBE KEYSPACE") {
			once.Do(func() { s.metadataDescriber.invalidateTableSchema("ks1", "t2") })
		}
		return nil
	}
	ctrl.mu.Unlock()

	ks, err := s.metadataDescriber.GetKeyspace("ks1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ks.Tables["t2"]; !ok {
		t.Fatal("t2 missing")
	}
}
