//go:build unit
// +build unit

package gocql

import "testing"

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

// A stale view or index backing view named like the looked-up table keeps the
// invalidation marker, so refreshAllSchema can still drop the tablets.
func TestRemoveTableDataKeepsStaleViewRelation(t *testing.T) {
	t.Parallel()

	ks := &KeyspaceMetadata{
		Name:              "ks",
		Views:             map[string]*ViewMetadata{"mv": {ViewName: "mv", BaseTableName: "base"}},
		tablesInvalidated: map[string]struct{}{"mv": {}},
	}
	ks.removeTableData("mv")
	if !ks.hasRelation("mv") {
		t.Fatal("view mv should still be a relation after removing table data named mv")
	}
}
