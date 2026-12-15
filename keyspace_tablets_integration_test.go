//go:build integration

// Copyright (c) 2026 The gocql Authors. All rights reserved.
// Use of this source code is governed by the Apache License, Version 2.0,
// which can be found in the LICENSE file.

package gocql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestRecreateKeyspaceTabletsFallback(t *testing.T) {
	if *flagDistribution != "scylla" || !isTabletsSupported() {
		t.Skip("requires ScyllaDB tablets")
	}
	cluster := createCluster()
	cluster.Keyspace = ""
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			name := testKeyspaceName(t)
			statement := fmt.Sprintf("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': %t}", name, enabled)
			if err := session.Query(statement).Exec(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := session.Query("DROP KEYSPACE IF EXISTS " + name).Exec(); err != nil {
					t.Error(err)
				}
			})
			ks, err := session.KeyspaceMetadata(name)
			if err != nil {
				t.Fatal(err)
			}
			if ks.Tablets["enabled"] != enabled {
				t.Fatalf("Tablets = %v, want enabled=%t", ks.Tablets, enabled)
			}
			fallback := ks.Clone()
			fallback.CreateStmts = ""
			dump, err := fallback.ToCQL()
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(dump, fmt.Sprintf("'enabled': %t", enabled)) {
				t.Fatalf("tablets option missing from fallback: %s", dump)
			}
			if err := session.Query("DROP KEYSPACE " + name).Exec(); err != nil {
				t.Fatal(err)
			}
			if err := session.Query(dump).Exec(); err != nil {
				t.Fatalf("recreate keyspace: %v\n%s", err, dump)
			}
			recreated, err := getKeyspaceMetadata(session, name)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(recreated.Tablets, ks.Tablets) {
				t.Fatalf("recreated Tablets = %v, want %v", recreated.Tablets, ks.Tablets)
			}
		})
	}
}
