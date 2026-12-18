//go:build unit
// +build unit

package gocql

import (
	"strings"
	"sync"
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

// A table refresh records itself only while a full refresh is in flight, so
// the history stays bounded.
func TestRefreshTableSchemaRecordsOnlyDuringFullRefresh(t *testing.T) {
	t.Parallel()

	s, _ := refreshAllSchemaSession(t)
	refreshed := func() map[string]uint64 {
		ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1")
		return ks.tablesRefreshed
	}

	s.metadataDescriber.fullRefreshes.Add(1) // a full refresh is running
	refreshTableSchemaNow(t, s, "t1")
	if _, ok := refreshed()["t1"]; !ok {
		t.Fatalf("refresh during a full refresh was not recorded: %v", refreshed())
	}
	// The record must be the generation from before the queries, older than the one taken after them.
	if ks, _ := s.metadataDescriber.metadata.keyspaceMetadata.getKeyspace("ks1"); refreshed()["t1"] >= ks.createStmtsSeq {
		t.Fatalf("recorded %d, not older than the post-query generation %d", refreshed()["t1"], ks.createStmtsSeq)
	}

	s.metadataDescriber.fullRefreshes.Add(-1)
	refreshTableSchemaNow(t, s, "t1")
	if got := refreshed(); got != nil {
		t.Fatalf("history kept with no full refresh in flight: %v", got)
	}
}

// A table event that lands while a table refresh is querying may postdate its
// results, so the refresh must not clear the event's marker; it queries again.
func TestRefreshTableSchemaKeepsEventDuringQueries(t *testing.T) {
	t.Parallel()

	s, ctrl := refreshAllSchemaSession(t)
	var mu sync.Mutex
	rounds, fired := 0, false
	ctrl.mu.Lock()
	ctrl.onQuerySystem = func(stmt string) {
		if !strings.Contains(stmt, "system_schema.tables") {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		rounds++
		if !fired {
			fired = true
			s.metadataDescriber.metadata.keyspaceMetadata.invalidateTable("ks1", "t1") // ALTER TABLE lands now
		}
	}
	ctrl.mu.Unlock()

	refreshTableSchemaNow(t, s, "t1")
	requireNoMarker(t, s, "t1")
	mu.Lock()
	defer mu.Unlock()
	if rounds != 2 {
		t.Fatalf("table queried %d times, want 2: the result that raced the event was applied", rounds)
	}
}
