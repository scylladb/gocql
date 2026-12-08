//go:build unit
// +build unit

package gocql

import (
	"strings"
	"testing"
)

// A table lookup that found nothing must not be applied over a newer
// publication, or it would evict routes of a table that reappeared.
func TestUpdateKeyspaceFromSkipsStaleSnapshot(t *testing.T) {
	t.Parallel()

	var c cowKeyspaceMetadataMap
	base := &KeyspaceMetadata{Name: "ks"}
	c.set("ks", base)
	c.updateKeyspace("ks", func(ks *KeyspaceMetadata) { ks.DurableWrites = true }) // newer publication

	called := false
	found, applied := c.updateKeyspaceFrom("ks", base, func(*KeyspaceMetadata) { called = true })
	if !found || applied || called {
		t.Fatalf("stale snapshot: found=%v applied=%v called=%v, want true/false/false", found, applied, called)
	}

	cur, _ := c.getKeyspace("ks")
	if found, applied = c.updateKeyspaceFrom("ks", cur, func(*KeyspaceMetadata) {}); !found || !applied {
		t.Fatalf("current snapshot: found=%v applied=%v, want true/true", found, applied)
	}
	if found, _ = c.updateKeyspaceFrom("missing", nil, func(*KeyspaceMetadata) {}); found {
		t.Fatal("missing keyspace reported as found")
	}
}

// refreshTableSchemaNow runs a by-name lookup of ks1.name, as GetTable or
// routingKeyInfo would after a TABLE UPDATED event invalidated it.
func refreshTableSchemaNow(t *testing.T, s *Session, name string) {
	t.Helper()
	if err := s.metadataDescriber.refreshTableSchema("ks1", name); err != nil {
		t.Fatalf("refreshTableSchema(%s): %v", name, err)
	}
	s.metadataDescriber.metadata.tabletsMetadata.Flush()
}

func requireNoMarker(t *testing.T, s *Session, name string) {
	t.Helper()
	ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
	if _, ok := ks.tablesInvalidated[name]; ok {
		t.Errorf("invalidation marker for %s was kept", name)
	}
}

// A view dropped while still in the cached Views loses its tablets.
func TestRefreshTableSchemaDroppedViewDropsTablets(t *testing.T) {
	t.Parallel()

	s, ctrl := refreshAllSchemaSession(t)
	ctrl.knownKeyspaces["ks1"][0].views = []tableInfo{{name: "mv"}}
	if err := s.metadataDescriber.refreshAllSchema(); err != nil {
		t.Fatal(err)
	}
	addTestTablets(t, s, "ks1", "mv")
	s.metadataDescriber.invalidateTableSchema("ks1", "mv")
	ctrl.knownKeyspaces["ks1"][0].views = nil // DROP MATERIALIZED VIEW was missed

	refreshTableSchemaNow(t, s, "mv")
	if hasTablets(s, "ks1", "mv") {
		t.Error("dropped view mv kept its tablets")
	}
	requireNoMarker(t, s, "mv")
}

// A live view keeps its tablets and its marker is cleared, even when the cache
// predates the view.
func TestRefreshTableSchemaLiveViewKeepsTablets(t *testing.T) {
	t.Parallel()

	s, ctrl := refreshAllSchemaSession(t)
	ctrl.knownKeyspaces["ks1"][0].views = []tableInfo{{name: "mv"}} // created after the cache load
	addTestTablets(t, s, "ks1", "mv")
	s.metadataDescriber.invalidateTableSchema("ks1", "mv")

	refreshTableSchemaNow(t, s, "mv")
	if !hasTablets(s, "ks1", "mv") {
		t.Error("live view mv lost its tablets")
	}
	requireNoMarker(t, s, "mv")
}

// An empty result is not applied over a newer publication in which the table
// reappeared, so the recreated table keeps its tablets.
func TestRefreshTableSchemaIgnoresStaleEmptyResult(t *testing.T) {
	t.Parallel()

	s, ctrl := refreshAllSchemaSession(t)
	t1 := ctrl.knownKeyspaces["ks1"][0]
	s.metadataDescriber.invalidateTableSchema("ks1", "t1")
	ctrl.knownKeyspaces["ks1"] = ctrl.knownKeyspaces["ks1"][1:] // t1 is gone at lookup time

	republished := false
	ctrl.onQuerySystem = func(stmt string) {
		// After the empty table query: t1 is recreated and a refresh publishes.
		if !republished && strings.HasPrefix(stmt, "SELECT view_name FROM system_schema.views") {
			republished = true
			ctrl.knownKeyspaces["ks1"] = append(ctrl.knownKeyspaces["ks1"], t1)
			s.metadataDescriber.metadata.keyspaceMetadata.updateKeyspace("ks1", func(*KeyspaceMetadata) {})
		}
	}

	refreshTableSchemaNow(t, s, "t1")
	requireTablets(t, s, map[string]bool{"ks1.t1": true, "ks1.t2": true, "ks2.t3": true})
	requireNoMarker(t, s, "t1")
}
