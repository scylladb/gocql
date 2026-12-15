//go:build unit

// Copyright (c) 2026 The gocql Authors. All rights reserved.
// Use of this source code is governed by the Apache License, Version 2.0,
// which can be found in the LICENSE file.

package gocql

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	frm "github.com/gocql/gocql/internal/frame"
)

type keyspaceTabletsTestControl struct {
	controlConnection
	tabletsIter *Iter
	scylla      bool
	queries     int
}

func (c *keyspaceTabletsTestControl) getConn() *connHost {
	return &connHost{conn: &trackingRingConnection{scylla: c.scylla}}
}

func (c *keyspaceTabletsTestControl) querySystem(stmt string, values ...any) *Iter {
	if strings.Contains(stmt, "system_schema.scylla_keyspaces") {
		c.queries++
		return c.tabletsIter
	}
	return c.controlConnection.querySystem(stmt, values...)
}

func TestGetKeyspaceMetadataTablets(t *testing.T) {
	t.Parallel()
	meta := resultMetadata{columns: []ColumnInfo{{Name: "initial_tablets", TypeInfo: typeInt}}, colCount: 1, actualColCount: 1}
	oldMeta := resultMetadata{columns: []ColumnInfo{
		{Name: "keyspace_name", TypeInfo: typeVarchar},
		{Name: "storage_type", TypeInfo: typeVarchar},
	}, colCount: 2, actualColCount: 2}
	errQuery := errors.New("tablets schema unavailable")
	for _, tc := range []struct {
		name                         string
		value                        any
		noRows, oldSchema, cassandra bool
		queryErr                     error
		want                         map[string]any
	}{
		{name: "automatic", value: 0, want: map[string]any{"enabled": true, "initial": 0}},
		{name: "initial_count", value: 64, want: map[string]any{"enabled": true, "initial": 64}},
		{name: "disabled", want: map[string]any{"enabled": false}},
		{name: "no_row", noRows: true, want: map[string]any{"enabled": false}},
		{name: "old_schema", oldSchema: true},
		{name: "missing_table", queryErr: frm.ErrorFrame{Code: ErrCodeInvalid, Message: "unconfigured table scylla_keyspaces"}},
		{name: "server_error", queryErr: frm.ErrorFrame{Code: ErrCodeServer, Message: "tablets schema read failed"}},
		{name: "query_error", queryErr: errQuery},
		{name: "cassandra", cassandra: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tabletsIter := makeIter(meta, marshalRow(meta, []any{tc.value}))
			if tc.noRows {
				tabletsIter = &Iter{meta: meta}
			}
			if tc.oldSchema {
				tabletsIter = makeIter(oldMeta, marshalRow(oldMeta, []any{"ks", "local"}))
			}
			if tc.queryErr != nil {
				tabletsIter = &Iter{err: tc.queryErr}
			}
			control := &keyspaceTabletsTestControl{
				controlConnection: &systemSchemaTestControl{iter: makeIter(keyspaceMeta, makeKeyspaceRow(true))},
				tabletsIter:       tabletsIter, scylla: !tc.cassandra,
			}
			ks, err := getKeyspaceMetadata(&Session{useSystemSchema: true, control: control}, "ks")
			if tc.name == "server_error" {
				var frame frm.ErrorFrame
				if !errors.As(err, &frame) || frame.Code != ErrCodeServer {
					t.Fatalf("error = %v, want wrapped server error frame", err)
				}
				return
			}
			if tc.queryErr == errQuery {
				if !errors.Is(err, errQuery) {
					t.Fatalf("error = %v, want wrapped query failure", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ks.Tablets, tc.want) {
				t.Fatalf("Tablets = %v, want %v", ks.Tablets, tc.want)
			}
			if tc.cassandra && control.queries != 0 {
				t.Fatal("queried ScyllaDB schema on Cassandra")
			}
		})
	}
}

func TestPartialKeyspaceRefreshSkipsTabletsQuery(t *testing.T) {
	control := &keyspaceTabletsTestControl{
		controlConnection: &schemaDataMock{knownKeyspaces: map[string][]tableInfo{"ks": nil}},
		scylla:            true,
		tabletsIter:       &Iter{err: errors.New("unexpected tablets query")},
	}
	session := newSchemaEventTestSession(control, &trackingPolicy{}, "")
	defer session.Close()
	session.useSystemSchema = true
	populateKeyspace(session, "ks")
	session.metadataDescriber.invalidateTypesSchema("ks")
	if _, err := session.metadataDescriber.GetKeyspace("ks"); err != nil {
		t.Fatal(err)
	}
	if control.queries != 0 {
		t.Fatalf("partial refresh made %d tablets queries", control.queries)
	}
}

func TestKeyspaceToCQLPreservesTablets(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		options map[string]any
		clause  string
	}{
		{"enabled", map[string]any{"enabled": true, "initial": 64}, " AND tablets = {'enabled': true, 'initial': 64}"},
		{"automatic", map[string]any{"enabled": true, "initial": 0}, " AND tablets = {'enabled': true, 'initial': 0}"},
		{"disabled", map[string]any{"enabled": false}, " AND tablets = {'enabled': false}"},
		{"unavailable", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ks := &KeyspaceMetadata{Name: "ks", StrategyClass: "NetworkTopologyStrategy",
				StrategyOptions: map[string]any{"dc1": "1"}, DurableWrites: true, Tablets: tc.options}
			got, err := ks.Clone().ToCQL()
			if err != nil {
				t.Fatal(err)
			}
			want := "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': '1'} AND durable_writes = true" + tc.clause + ";\n"
			if got != want {
				t.Fatalf("ToCQL() = %q, want %q", got, want)
			}
		})
	}
}

func TestKeyspaceCloneCopiesTablets(t *testing.T) {
	ks := &KeyspaceMetadata{Tablets: map[string]any{"enabled": true, "initial": 64}}
	clone := ks.Clone()
	clone.Tablets["enabled"] = false
	if ks.Tablets["enabled"] != true {
		t.Fatal("cloned tablets options share the original map")
	}
}
