//go:build unit
// +build unit

package gocql

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gocql/gocql/internal/streams"
	"github.com/gocql/gocql/tablets"
)

func TestScyllaConnPickerPickNilToken(t *testing.T) {
	t.Parallel()

	s := scyllaConnPicker{
		nrShards:  4,
		msbIgnore: 12,
	}

	t.Run("no conns", func(t *testing.T) {
		s.conns = []*Conn{{
			streams: streams.New(),
		}}
		if s.Pick(Token(nil), nil) != s.conns[0] {
			t.Fatal("expected connection")
		}
	})

	t.Run("one shard", func(t *testing.T) {
		s.conns = []*Conn{{
			streams: streams.New(),
		}}
		if s.Pick(Token(nil), nil) != s.conns[0] {
			t.Fatal("expected connection")
		}
	})

	t.Run("multiple shards", func(t *testing.T) {
		s.conns = []*Conn{nil, {
			streams: streams.New(),
		}}
		if s.Pick(Token(nil), nil) != s.conns[1] {
			t.Fatal("expected connection")
		}
		if s.Pick(Token(nil), nil) != s.conns[1] {
			t.Fatal("expected connection")
		}
	})

	t.Run("multiple shards no conns", func(t *testing.T) {
		s.conns = []*Conn{nil, nil}
		if s.Pick(Token(nil), nil) != nil {
			t.Fatal("expected nil")
		}
		if s.Pick(Token(nil), nil) != nil {
			t.Fatal("expected nil")
		}
	})
}

func TestScyllaConnPickerTabletShardBounds(t *testing.T) {
	t.Parallel()

	runBounded := func(t *testing.T, name string, operation func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			operation()
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s timed out", name)
		}
	}

	for _, tc := range []struct {
		name   string
		shard  int
		shrink bool
	}{
		{"first-shard", 0, false},
		{"last-shard", 1, false},
		{"negative-one", -1, false},
		{"negative", -2, false},
		{"at-limit", 2, false},
		{"large", math.MaxInt, false},
		{"shard-count-decrease", 7, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newSchemaEventTestSessionWithMock(&schemaDataMock{})
			t.Cleanup(func() { runBounded(t, "session close", s.Close) })
			hostID := tUUID(99)
			tablet, err := (tablets.TabletInfoBuilder{
				KeyspaceName: "ks", TableName: "tb",
				FirstToken: math.MinInt64, LastToken: math.MaxInt64,
				Replicas: [][]any{{hostID, tc.shard}},
			}).Build()
			require.NoError(t, err)
			s.metadataDescriber.AddTablet(tablet)
			runBounded(t, "tablet metadata flush", s.metadataDescriber.metadata.tabletsMetadata.Flush)
			picker := &scyllaConnPicker{nrShards: 2, msbIgnore: 12, hostId: hostID, logger: &testLogger{}}
			picker.conns = []*Conn{mockConn(0), mockConn(1)}
			for _, conn := range picker.conns {
				conn.session = s
				conn.setTabletSupported(true)
			}
			if tc.shrink {
				picker.nrShards = 8
				picker.conns = append(picker.conns, make([]*Conn, 6)...)
				picker.mu.Lock()
				picker.handleShardCountChange(picker.conns[0], 2)
				picker.mu.Unlock()
			}
			query := &Query{session: s, routingInfo: &queryRoutingInfo{keyspace: "ks", table: "tb"}}
			for _, token := range []int64{0, -1} {
				wantShard := tc.shard
				if wantShard < 0 || wantShard >= len(picker.conns) {
					wantShard = picker.shardOf(int64Token(token))
				}
				require.Same(t, picker.conns[wantShard], picker.Pick(int64Token(token), query))
				require.Same(t, picker.conns[wantShard], picker.PickInt64(token, query))
			}
		})
	}
}

// TestScyllaConnPickerPickInt64MatchesPick verifies the raw-int64 fast path
// PickInt64 selects exactly the same shard-aware connection as the boxed Pick.
func TestScyllaConnPickerPickInt64MatchesPick(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		nrShards  int
		msbIgnore uint64
		tokens    []int64
	}{
		{"four-shards", 4, 12, []int64{math.MinInt64, -123456789, 0, 123456789, math.MaxInt64}},
		{"eight-shards", 8, 0, []int64{-100000, 42, 999999999999}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := scyllaConnPicker{nrShards: tc.nrShards, msbIgnore: tc.msbIgnore}
			s.conns = make([]*Conn, tc.nrShards)
			for i := range s.conns {
				s.conns[i] = &Conn{streams: streams.New()}
			}

			for _, tok := range tc.tokens {
				tt := int64Token(tok)
				want := s.Pick(tt, nil)
				got := s.PickInt64(tok, nil)
				if got != want {
					t.Fatalf("token %d: PickInt64=%p, want %p (Pick)", tok, got, want)
				}
				if shard := s.shardOf(tt); got != s.conns[shard] {
					t.Fatalf("token %d: shard %d conn %p, got %p", tok, shard, s.conns[shard], got)
				}
			}
		})
	}
}

// TestHostConnPoolPickConnRoutesInt64TokenToShardAwarePicker is a regression
// guard: a SelectedHost carrying an unboxed int64Token must still reach the
// shard-aware picker. If the raw token were dropped, scyllaConnPicker would
// fall back to leastBusyConn() and shard-aware routing would silently degrade.
func TestHostConnPoolPickConnRoutesInt64TokenToShardAwarePicker(t *testing.T) {
	t.Parallel()

	picker := scyllaConnPicker{nrShards: 4, msbIgnore: 12, nrConns: 4}
	picker.conns = make([]*Conn, 4)
	for i := range picker.conns {
		picker.conns[i] = &Conn{streams: streams.New()}
	}

	tok := int64Token(math.MinInt64)
	shard := picker.shardOf(tok)
	want := picker.conns[shard]

	pool := &hostConnPool{connPicker: &picker}
	host := int64SelectedHost{info: &HostInfo{}, tokenCasted: tok}

	got := pool.PickConn(host, nil)
	if got != want {
		t.Fatalf("PickConn returned %p (least-busy fallback?); want shard-aware conn %p for shard %d",
			got, want, shard)
	}
}

func hammerConnPicker(t *testing.T, wg *sync.WaitGroup, s *scyllaConnPicker, loops int) {
	t.Helper()
	for i := 0; i < loops; i++ {
		if c := s.Pick(nil, nil); c == nil {
			t.Error("unexpected nil")
		}
	}
	wg.Done()
}

func TestScyllaConnPickerHammerPickNilToken(t *testing.T) {
	t.Parallel()

	s := scyllaConnPicker{
		nrShards:  4,
		msbIgnore: 12,
	}
	s.conns = make([]*Conn, 100)
	for i := range s.conns {
		if i%7 == 0 {
			continue
		}
		s.conns[i] = &Conn{
			streams: streams.New(),
		}
	}

	n := runtime.GOMAXPROCS(0)
	loops := 10000 / n

	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go hammerConnPicker(t, &wg, &s, loops)
	}
	wg.Wait()
}

func TestScyllaConnPickerRemove(t *testing.T) {
	t.Parallel()

	s := scyllaConnPicker{
		nrShards:  4,
		msbIgnore: 12,
	}

	conn := mockConn(0)
	s.Put(conn)
	s.Put(mockConn(1))

	if s.nrConns != 2 {
		t.Error("added 2 connections, expected connection count to be 2")
	}

	s.Remove(conn)
	if s.nrConns != 1 {
		t.Errorf("removed 1 connection, expected connection count to be 1 but was %d", s.nrConns)
	}

	if s.conns[0] != nil {
		t.Errorf("Expected %v to be removed from it's position", conn)
	}
}

func TestScyllaConnPickerRemoveExcessAndStaleConnections(t *testing.T) {
	t.Parallel()

	p := scyllaConnPicker{nrShards: 4, excessConnsLimitRate: 10}
	primary, excess, otherExcess := mockConn(0), mockConn(0), mockConn(0)
	for _, conn := range []*Conn{primary, excess, otherExcess} {
		require.NoError(t, p.Put(conn))
	}
	backing := p.excessConns
	p.Remove(excess)
	require.Same(t, primary, p.conns[0])
	require.Equal(t, 1, p.GetConnectionCount())
	require.Equal(t, []*Conn{otherExcess}, p.excessConns)
	require.Nil(t, backing[len(backing)-1], "removed excess must not remain in the backing array")

	p.Remove(excess)
	require.Equal(t, 1, p.GetConnectionCount())
	require.Equal(t, []*Conn{otherExcess}, p.excessConns)
	p.Remove(primary)
	require.Zero(t, p.GetConnectionCount())
	replacement := mockConn(0)
	require.NoError(t, p.Put(replacement))
	for _, conn := range []*Conn{primary, mockConn(0), otherExcess} {
		p.Remove(conn)
		require.Same(t, replacement, p.conns[0])
		require.Equal(t, 1, p.GetConnectionCount())
	}
	require.Empty(t, p.excessConns)
	p.Remove(replacement)
	require.Zero(t, p.GetConnectionCount())
	require.Nil(t, p.conns[0])
}

func TestScyllaConnPickerRemoveOutsideCurrentTopology(t *testing.T) {
	t.Parallel()

	for _, shard := range []int{-1, 2, 7} {
		t.Run(fmt.Sprint(shard), func(t *testing.T) {
			primary, stale := mockConn(0), mockConn(shard)
			stale.scyllaSupported.nrShards = 8
			p := scyllaConnPicker{
				nrShards: 2, nrConns: 1, conns: []*Conn{primary, nil},
				excessConns: []*Conn{stale},
			}
			require.NotPanics(t, func() { p.Remove(stale) })
			require.Same(t, primary, p.conns[0])
			require.Equal(t, 1, p.GetConnectionCount())
			require.Empty(t, p.excessConns)
		})
	}
	p := scyllaConnPicker{nrShards: 4}
	p.Close()
	require.NotPanics(t, func() { p.Remove(mockConn(0)) })
	require.Zero(t, p.GetConnectionCount())
}

func TestScyllaConnPickerShardOf(t *testing.T) {
	t.Parallel()

	s := scyllaConnPicker{
		nrShards:  4,
		msbIgnore: 12,
	}
	for _, test := range scyllaShardOfTests {
		if shard := s.shardOf(int64Token(test.token)); shard != test.shard {
			t.Errorf("wrong scylla shard calculated for token %d, expected %d, got %d", test.token, test.shard, shard)
		}
	}
}

func TestScyllaRandomConnPicker(t *testing.T) {
	t.Parallel()

	t.Run("max iterations", func(t *testing.T) {
		s := &scyllaConnPicker{
			nrShards:  4,
			msbIgnore: 12,
			pos:       math.MaxUint64,
			conns:     []*Conn{nil, mockConn(1)},
		}

		if s.Pick(Token(nil), nil) == nil {
			t.Fatal("expected connection")
		}
	})

	t.Run("async access of max iterations", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		s := &scyllaConnPicker{
			nrShards:  4,
			msbIgnore: 12,
			pos:       math.MaxUint64,
			conns:     []*Conn{nil, mockConn(1)},
		}

		var wg sync.WaitGroup
		connCh := make(chan *Conn, 9)
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 3; i++ {
					select {
					case connCh <- s.Pick(Token(nil), nil):
					case <-ctx.Done():
					}
				}
			}()
		}
		wg.Wait()
		close(connCh)

		if s.pos != 8 {
			t.Fatalf("expected position to be 8 | actual %d", s.pos)
		}
		if len(connCh) != 9 {
			t.Fatalf("expected 9 connection picks, got %d", len(connCh))
		}
		for conn := range connCh {
			if conn == nil {
				t.Fatal("expected connection, got nil")
			}
		}
	})
}

func TestScyllaRateLimitingExtParsing(t *testing.T) {
	t.Parallel()

	t.Run("init framer without cql extensions", func(t *testing.T) {
		// mock connection without cql extensions, expected to have the `rateLimitingErrorCode`
		// field set to 0 (default, signifying no code)
		f := framerForExts(nil)
		if f.rateLimitingErrorCode != 0 {
			t.Error("expected to have rateLimitingErrorCode set to 0 (no code) after framer init")
		}
	})

	const mockCode = 42
	t.Run("init framer with cql extensions", func(t *testing.T) {
		// create a mock connection, add `lwt` cql protocol extension to it,
		// ensure that framer recognizes this extension and adjusts appropriately
		framerWithRateLimitExt := framerForExts([]cqlProtocolExtension{
			&rateLimitExt{
				rateLimitErrorCode: mockCode,
			},
		})
		if framerWithRateLimitExt.rateLimitingErrorCode != mockCode {
			t.Error("expected to have rateLimitingErrorCode set to mockCode after framer init")
		}
	})
}

func TestScyllaLWTExtParsing(t *testing.T) {
	t.Parallel()

	t.Run("init framer without cql extensions", func(t *testing.T) {
		// mock connection without cql extensions, expected not to have
		// the `flagLWT` field being set in the framer created out of it
		f := framerForExts(nil)
		if f.flagLWT != 0 {
			t.Error("expected to have LWT flag uninitialized after framer init")
		}
	})

	t.Run("init framer with cql extensions", func(t *testing.T) {
		// create a mock connection, add `lwt` cql protocol extension to it,
		// ensure that framer recognizes this extension and adjusts appropriately
		framerWithLwtExt := framerForExts([]cqlProtocolExtension{
			&lwtAddMetadataMarkExt{
				lwtOptMetaBitMask: 1,
			},
		})
		if framerWithLwtExt.flagLWT == 0 {
			t.Error("expected to have LWT flag to be set after framer init")
		}
	})
}

// framerForExts returns a pooled write framer from a mock Conn that negotiated
// exts, i.e. through the same connFramers.initCache path production uses. There is
// no standalone framer-with-extensions constructor to test against: the per-Conn
// pool is the only place the negotiated extension list is turned into framer state.
func framerForExts(exts []cqlProtocolExtension) *framer {
	conn := mockConn(0)
	conn.version = protoVersion4
	conn.logger = &testLogger{}
	conn.cqlProtoExts = exts
	conn.initFramerCache()
	return conn.getWriteFramer()
}

func TestScyllaUseMetadataIDExtParsing(t *testing.T) {
	t.Parallel()

	t.Run("newScyllaUseMetadataIDExt detects the advertised key", func(t *testing.T) {
		if ext := newScyllaUseMetadataIDExt(map[string][]string{scyllaUseMetadataID: {}}, protoVersion4); ext == nil {
			t.Error("expected a non-nil extension when SCYLLA_USE_METADATA_ID is advertised")
		}
		if ext := newScyllaUseMetadataIDExt(map[string][]string{}, protoVersion4); ext != nil {
			t.Error("expected a nil extension when SCYLLA_USE_METADATA_ID is not advertised")
		}
	})

	// The extension backports the v5 result metadata id to v4, and opting in changes
	// what EXECUTE and RESULT/Prepared carry. A server advertising it says nothing
	// about the version this connection speaks: ClusterConfig.ProtoVersion is pinned
	// without going through discoverProtocol, and newFramer accepts v3 through v5.
	t.Run("newScyllaUseMetadataIDExt opts in on v4 only", func(t *testing.T) {
		advertised := map[string][]string{scyllaUseMetadataID: {}}
		for _, version := range []byte{protoVersion3, protoVersion5} {
			if ext := newScyllaUseMetadataIDExt(advertised, version); ext != nil {
				t.Errorf("protocol v%d: expected a nil extension, got %+v", version, ext)
			}
		}
		// The gate reads through protoVersionMask, as connFramers.initCache does with
		// the same byte, so a version carrying the high bit still resolves to v4.
		if ext := newScyllaUseMetadataIDExt(advertised, protoVersion4|protoDirectionMask); ext == nil {
			t.Error("expected a non-nil extension for v4 with the direction bit set")
		}
	})

	t.Run("name and serialize", func(t *testing.T) {
		ext := &scyllaUseMetadataIDExt{}
		if ext.name() != scyllaUseMetadataID {
			t.Errorf("name() = %q, want %q", ext.name(), scyllaUseMetadataID)
		}
		ser := ext.serialize()
		if v, ok := ser[scyllaUseMetadataID]; !ok || len(ser) != 1 || v != "" {
			t.Errorf("serialize() = %v, want a single %q key mapping to \"\"", ser, scyllaUseMetadataID)
		}
	})

	t.Run("parseCQLProtocolExtensions registers the extension only when advertised", func(t *testing.T) {
		exts := parseCQLProtocolExtensions(map[string][]string{scyllaUseMetadataID: {}}, protoVersion4, &testLogger{})
		if findCQLProtoExtByName(exts, scyllaUseMetadataID) == nil {
			t.Error("expected parseCQLProtocolExtensions to register SCYLLA_USE_METADATA_ID when advertised")
		}

		extsAbsent := parseCQLProtocolExtensions(map[string][]string{}, protoVersion4, &testLogger{})
		if findCQLProtoExtByName(extsAbsent, scyllaUseMetadataID) != nil {
			t.Error("did not expect SCYLLA_USE_METADATA_ID to be registered when not advertised")
		}
	})

	// The list parseCQLProtocolExtensions returns is what startupCoordinator.startup
	// serializes into STARTUP, so keeping the extension out of it on v3 is what keeps
	// the opt-in off the wire — the framer config follows from the same list.
	t.Run("parseCQLProtocolExtensions leaves the extension out below v4", func(t *testing.T) {
		advertised := map[string][]string{scyllaUseMetadataID: {}, tabletsRoutingV1: {}}
		exts := parseCQLProtocolExtensions(advertised, protoVersion3, &testLogger{})
		if findCQLProtoExtByName(exts, scyllaUseMetadataID) != nil {
			t.Error("did not expect SCYLLA_USE_METADATA_ID to be registered on protocol v3")
		}
		// Version-independent extensions are unaffected by the gate.
		if findCQLProtoExtByName(exts, tabletsRoutingV1) == nil {
			t.Error("expected TABLETS_ROUTING_V1 to still be registered on protocol v3")
		}
	})

	// The framer side of the extension is covered by conn_test.go's
	// TestInitFramerCacheScyllaUseMetadataID and its negative counterpart, which go
	// through the same connFramers.initCache path and additionally pin
	// Conn.usesMetadataID against it.
}

func TestParseSupported(t *testing.T) {
	t.Parallel()

	const (
		lwtMask        = 8
		rateLimitCode  = 42
		shardAwarePort = 19042
	)

	validSharding := map[string][]string{
		"SCYLLA_SHARD":               {"3"},
		"SCYLLA_NR_SHARDS":           {"12"},
		"SCYLLA_PARTITIONER":         {"org.apache.cassandra.dht.Murmur3Partitioner"},
		"SCYLLA_SHARDING_ALGORITHM":  {"biased-token-round-robin"},
		"SCYLLA_SHARDING_IGNORE_MSB": {"12"},
		"SCYLLA_SHARD_AWARE_PORT":    {fmt.Sprintf("%d", shardAwarePort)},
		lwtAddMetadataMarkKey:        {fmt.Sprintf("LWT_OPTIMIZATION_META_BIT_MASK=%d", lwtMask)},
		rateLimitError:               {fmt.Sprintf("ERROR_CODE=%d", rateLimitCode)},
	}

	tests := []struct {
		name                  string
		supported             map[string][]string
		nrShards              int
		msbIgnore             uint64
		shardingAlgorithm     string
		partitioner           string
		lwtFlagMask           int
		rateLimitErrorCode    int
		shardAwarePort        uint16
		isMetadataIDSupported bool
		isScylla              bool
	}{
		{
			name:               "full valid Scylla with sharding",
			supported:          validSharding,
			nrShards:           12,
			msbIgnore:          12,
			shardingAlgorithm:  "biased-token-round-robin",
			partitioner:        "org.apache.cassandra.dht.Murmur3Partitioner",
			lwtFlagMask:        lwtMask,
			rateLimitErrorCode: rateLimitCode,
			shardAwarePort:     shardAwarePort,
			isScylla:           true,
		},
		{
			name: "Scylla without sharding (allow_shard_aware_drivers: false)",
			supported: map[string][]string{
				lwtAddMetadataMarkKey:     {fmt.Sprintf("LWT_OPTIMIZATION_META_BIT_MASK=%d", lwtMask)},
				rateLimitError:            {fmt.Sprintf("ERROR_CODE=%d", rateLimitCode)},
				"SCYLLA_SHARD_AWARE_PORT": {fmt.Sprintf("%d", shardAwarePort)},
			},
			nrShards:           0,
			msbIgnore:          0,
			shardingAlgorithm:  "",
			lwtFlagMask:        lwtMask,
			rateLimitErrorCode: rateLimitCode,
			shardAwarePort:     shardAwarePort,
			isScylla:           true,
		},
		{
			name: "invalid sharding (msbIgnore missing) with ports and LWT",
			supported: map[string][]string{
				"SCYLLA_NR_SHARDS":          {"12"},
				"SCYLLA_PARTITIONER":        {"org.apache.cassandra.dht.Murmur3Partitioner"},
				"SCYLLA_SHARDING_ALGORITHM": {"biased-token-round-robin"},
				"SCYLLA_SHARD_AWARE_PORT":   {fmt.Sprintf("%d", shardAwarePort)},
				lwtAddMetadataMarkKey:       {fmt.Sprintf("LWT_OPTIMIZATION_META_BIT_MASK=%d", lwtMask)},
			},
			nrShards:          0,
			msbIgnore:         0,
			shardingAlgorithm: "",
			partitioner:       "org.apache.cassandra.dht.Murmur3Partitioner",
			lwtFlagMask:       lwtMask,
			shardAwarePort:    shardAwarePort,
			isScylla:          true,
		},
		{
			name:                  "Scylla detected via SCYLLA_USE_METADATA_ID only",
			supported:             map[string][]string{"SCYLLA_USE_METADATA_ID": {""}},
			isMetadataIDSupported: true,
			isScylla:              true,
		},
		{
			name:           "shard-aware port only, no detection keys",
			supported:      map[string][]string{"SCYLLA_SHARD_AWARE_PORT": {fmt.Sprintf("%d", shardAwarePort)}},
			shardAwarePort: shardAwarePort,
			isScylla:       false,
		},
		{
			name:      "pure Cassandra (no SCYLLA keys)",
			supported: map[string][]string{"CQL_VERSION": {"3.0.0"}},
			isScylla:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := parseSupported(tt.supported, &testLogger{})
			assert.Equal(t, tt.nrShards, got.nrShards, "nrShards")
			assert.Equal(t, tt.msbIgnore, got.msbIgnore, "msbIgnore")
			assert.Equal(t, tt.shardingAlgorithm, got.shardingAlgorithm, "shardingAlgorithm")
			assert.Equal(t, tt.partitioner, got.partitioner, "partitioner")
			assert.Equal(t, tt.lwtFlagMask, got.lwtFlagMask, "lwtFlagMask")
			assert.Equal(t, tt.rateLimitErrorCode, got.rateLimitErrorCode, "rateLimitErrorCode")
			assert.Equal(t, tt.shardAwarePort, got.shardAwarePort, "shardAwarePort")
			assert.Equal(t, tt.isMetadataIDSupported, got.isMetadataIDSupported, "isMetadataIDSupported")
			assert.Equal(t, tt.isScylla, got.isScylla, "isScylla")
		})
	}
}

func TestIsScyllaConn(t *testing.T) {
	t.Parallel()

	makeConn := func(supported map[string][]string) *Conn {
		conn := mockConn(0)
		conn.supported = supported
		conn.scyllaSupported = parseSupported(supported, &testLogger{})
		return conn
	}

	t.Run("Scylla with sharding", func(t *testing.T) {
		t.Parallel()
		conn := makeConn(map[string][]string{
			"SCYLLA_NR_SHARDS":           {"12"},
			"SCYLLA_PARTITIONER":         {"org.apache.cassandra.dht.Murmur3Partitioner"},
			"SCYLLA_SHARDING_ALGORITHM":  {"biased-token-round-robin"},
			"SCYLLA_SHARDING_IGNORE_MSB": {"12"},
			lwtAddMetadataMarkKey:        {"LWT_OPTIMIZATION_META_BIT_MASK=8"},
		})
		assert.True(t, conn.isScyllaConn())
	})

	t.Run("Scylla without sharding (allow_shard_aware_drivers: false)", func(t *testing.T) {
		t.Parallel()
		conn := makeConn(map[string][]string{
			lwtAddMetadataMarkKey: {"LWT_OPTIMIZATION_META_BIT_MASK=8"},
			rateLimitError:        {"ERROR_CODE=42"},
		})
		assert.True(t, conn.isScyllaConn())
	})

	t.Run("pure Cassandra", func(t *testing.T) {
		t.Parallel()
		conn := makeConn(map[string][]string{"CQL_VERSION": {"3.0.0"}})
		assert.False(t, conn.isScyllaConn())
	})
}

func TestInitConnPickerNonShardAwareScylla(t *testing.T) {
	t.Parallel()

	conn := mockConn(0)
	conn.scyllaSupported = parseSupported(map[string][]string{
		lwtAddMetadataMarkKey: {"LWT_OPTIMIZATION_META_BIT_MASK=8"},
	}, &testLogger{})
	require.True(t, conn.isScyllaConn())
	require.Zero(t, conn.getScyllaSupported().nrShards)

	pool := &hostConnPool{
		size:       1,
		connPicker: nopConnPicker{},
		logger:     &testLogger{},
	}
	pool.initConnPicker(conn)

	_, isScyllaPicker := pool.connPicker.(*scyllaConnPicker)
	assert.False(t, isScyllaPicker, "must not build scyllaConnPicker without shards")
}

func TestScyllaPortIterator(t *testing.T) {
	t.Parallel()

	for _shardCount := 1; _shardCount <= 64; _shardCount++ {
		shardCount := _shardCount
		t.Run(fmt.Sprintf("shard count %d", shardCount), func(t *testing.T) {
			for shardID := 0; shardID < shardCount; shardID++ {
				// Count by brute force ports that can be used to connect to requested shard
				expectedPortCount := 0
				for i := scyllaPortBasedBalancingMin; i <= scyllaPortBasedBalancingMax; i++ {
					if i%shardCount == shardID {
						expectedPortCount++
					}
				}

				// Enumerate all ports using the port iterator and assert various things
				iterator := newScyllaPortIterator(shardID, shardCount)
				actualPortCount := 0
				previousPort := 0

				for {
					portU16, ok := iterator.Next()
					if !ok {
						break
					}

					port := int(portU16)

					if port < scyllaPortBasedBalancingMin || port > scyllaPortBasedBalancingMax {
						t.Errorf("expected port %d generated from iterator to be in range [%d..%d]",
							port, scyllaPortBasedBalancingMin, scyllaPortBasedBalancingMax)
					}

					if port <= previousPort {
						t.Errorf("expected port %d generated from iterator to be larger than the previous generated port %d",
							port, previousPort)
					}

					actualShardOfPort := scyllaShardForSourcePort(portU16, shardCount)
					if actualShardOfPort != shardID {
						t.Errorf("expected port %d returned from iterator to belong to shard %d, but belongs to %d",
							port, shardID, actualShardOfPort)
					}

					previousPort = port
					actualPortCount++
				}

				if expectedPortCount != actualPortCount {
					t.Errorf("expected port iterator to generate %d ports, but got %d",
						expectedPortCount, actualPortCount)
				}
			}
		})
	}
}

func TestScyllaConnPickerHandleShardCountChange(t *testing.T) {
	tests := []struct {
		name             string
		initialShards    int
		newShards        int
		initialConns     []int // shard IDs of initial connections
		expectedMigrated int
		expectedClosed   int
	}{
		{
			name:             "shard increase from 4 to 8",
			initialShards:    4,
			newShards:        8,
			initialConns:     []int{0, 2, 3},
			expectedMigrated: 3, // All initial connections survive
			expectedClosed:   0,
		},
		{
			name:             "shard decrease from 8 to 4",
			initialShards:    8,
			newShards:        4,
			initialConns:     []int{0, 2, 5, 7},
			expectedMigrated: 2, // Only shards 0, 2 survive
			expectedClosed:   2, // Shards 5, 7 get closed
		},
		{
			name:             "no change same count",
			initialShards:    8,
			newShards:        8,
			initialConns:     []int{1, 3, 5},
			expectedMigrated: 4, // All initial connections survive + new one
			expectedClosed:   0,
		},
		{
			name:             "massive decrease from 16 to 2",
			initialShards:    16,
			newShards:        2,
			initialConns:     []int{0, 1, 5, 8, 12, 15},
			expectedMigrated: 2, // Only shards 0, 1 survive
			expectedClosed:   4, // Shards 5, 8, 12, 15 get closed
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger := &testLogger{}
			picker := &scyllaConnPicker{
				logger:                     logger,
				disableShardAwarePortUntil: new(atomic.Pointer[time.Time]),
				hostId:                     tUUID(99),
				address:                    "192.168.1.1:9042", // Regular port
				conns:                      make([]*Conn, tt.initialShards),
				excessConns:                make([]*Conn, 0),
				nrShards:                   tt.initialShards,
				msbIgnore:                  12,
				nrConns:                    0,
				pos:                        0,
				lastAttemptedShard:         0,
				shardAwarePortDisabled:     false,
				excessConnsLimitRate:       0.1,
			}

			var connectionsToCheck []*Conn

			// Add initial connections
			for _, shardID := range tt.initialConns {
				conn := mockConnForPicker(shardID, tt.initialShards)
				err := picker.Put(conn)
				require.NoError(t, err)

				if shardID >= tt.newShards {
					connectionsToCheck = append(connectionsToCheck, conn)
				}
			}

			// Verify initial state
			assert.Equal(t, tt.initialShards, picker.nrShards)
			assert.Equal(t, len(tt.initialConns), picker.nrConns)

			// Execute topology change
			newConn := mockConnForPicker(0, tt.newShards)
			err := picker.Put(newConn)
			require.NoError(t, err)

			// Allow background goroutine to complete
			time.Sleep(50 * time.Millisecond)

			// Verify new topology
			assert.Equal(t, tt.newShards, picker.nrShards)
			assert.Equal(t, len(picker.conns), tt.newShards)

			// Count migrated connections
			migratedCount := 0
			for _, conn := range picker.conns {
				if conn != nil {
					migratedCount++
				}
			}

			assert.Equal(t, tt.expectedMigrated, migratedCount)

			// Verify connections that should be closed are actually closed
			closedCount := 0
			for _, conn := range connectionsToCheck {
				if conn.Closed() {
					closedCount++
				}
			}

			assert.Equal(t, tt.expectedClosed, closedCount,
				"Expected %d connections to be closed, but %d were closed",
				tt.expectedClosed, closedCount)
		})
	}
}

func mockConn(shard int) *Conn {
	return &Conn{
		streams: streams.New(),
		scyllaSupported: ScyllaConnectionFeatures{
			shard: shard,
			ScyllaHostFeatures: ScyllaHostFeatures{
				nrShards:          4,
				msbIgnore:         12,
				partitioner:       "org.apache.cassandra.dht.Murmur3Partitioner",
				shardingAlgorithm: "biased-token-round-robin",
			},
		},
	}
}

func mockConnForPicker(shard, nrShards int) *Conn {
	ctx, cancel := context.WithCancel(context.Background())

	conn1, conn2 := net.Pipe()
	_ = conn2.Close()

	return &Conn{
		scyllaSupported: ScyllaConnectionFeatures{
			shard: shard,
			ScyllaHostFeatures: ScyllaHostFeatures{
				nrShards:  nrShards,
				msbIgnore: 12,
			},
		},
		r:       &connReader{conn: conn1, r: bufio.NewReader(conn1)},
		addr:    fmt.Sprintf("192.168.1.%d:9042", shard+1),
		closed:  false,
		mu:      sync.Mutex{},
		logger:  &testLogger{},
		ctx:     ctx,
		cancel:  cancel,
		calls:   make(map[int]*callReq),
		streams: streams.New(),
	}
}

type recordingShardDialer struct {
	mu    sync.Mutex
	addrs []string
	ports []uint16
}

func (d *recordingShardDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	d.addrs = append(d.addrs, addr)
	d.ports = append(d.ports, ScyllaGetSourcePort(ctx))
	d.mu.Unlock()
	if addr == "" {
		return nil, fmt.Errorf("dial %s: missing address", network)
	}
	client, server := net.Pipe()
	server.Close()
	return client, nil
}

func TestScyllaDialerDialShardSkipsMissingShardAwarePort(t *testing.T) {
	t.Parallel()

	cqlAddr := AddressPort{Address: net.ParseIP("10.0.0.1"), Port: 9042}
	shardAwareAddr := AddressPort{Address: net.ParseIP("10.0.0.1"), Port: 19042}

	tests := []struct {
		name        string
		translated  *translatedAddresses
		wantAddrs   []string
		wantSrcPort bool
	}{
		{
			name:       "no translated addresses",
			translated: nil,
			wantAddrs:  []string{"10.0.0.1:9042"},
		},
		{
			name:       "no shard-aware port advertised",
			translated: &translatedAddresses{CQL: cqlAddr},
			wantAddrs:  []string{"10.0.0.1:9042"},
		},
		{
			name:        "shard-aware port advertised",
			translated:  &translatedAddresses{CQL: cqlAddr, ShardAware: shardAwareAddr},
			wantAddrs:   []string{"10.0.0.1:19042"},
			wantSrcPort: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rec := &recordingShardDialer{}
			sd := &scyllaDialer{dialer: rec, logger: nopLogger{}}
			host := &HostInfo{
				connectAddress:      net.ParseIP("10.0.0.1"),
				port:                9042,
				translatedAddresses: tc.translated,
			}

			dialed, err := sd.DialShard(context.Background(), host, 1, 4)
			require.NoError(t, err)
			defer dialed.Conn.Close()

			rec.mu.Lock()
			defer rec.mu.Unlock()
			assert.Equal(t, tc.wantAddrs, rec.addrs)
			if tc.wantSrcPort {
				assert.NotZero(t, rec.ports[0], "shard-aware dial should carry a source port")
			} else {
				assert.Zero(t, rec.ports[0], "regular CQL dial should not carry a source port")
			}
		})
	}
}

// A SUPPORTED frame may carry an empty list for a key, or an extension option
// without a value. Neither must panic the handshake.
func TestParseSupportedMalformedValues(t *testing.T) {
	t.Parallel()

	for _, key := range []string{
		"SCYLLA_SHARD",
		"SCYLLA_NR_SHARDS",
		"SCYLLA_PARTITIONER",
		"SCYLLA_SHARDING_ALGORITHM",
		"SCYLLA_SHARDING_IGNORE_MSB",
		"SCYLLA_SHARD_AWARE_PORT",
		"SCYLLA_SHARD_AWARE_PORT_SSL",
	} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			assert.NotPanics(t, func() {
				parseSupported(map[string][]string{key: {}}, &testLogger{})
			})
		})
	}

	t.Run("extension options without a value", func(t *testing.T) {
		t.Parallel()
		supported := map[string][]string{
			lwtAddMetadataMarkKey: {"LWT_OPTIMIZATION_META_BIT_MASK", "LWT_OPTIMIZATION_META_BIT_MASK=8"},
			rateLimitError:        {"ERROR_CODE"},
		}
		var got ScyllaConnectionFeatures
		assert.NotPanics(t, func() {
			got = parseSupported(supported, &testLogger{})
		})
		assert.Equal(t, 8, got.lwtFlagMask)
		assert.Equal(t, 0, got.rateLimitErrorCode)
	})
}
