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
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gocql/gocql/debounce"
	"github.com/gocql/gocql/internal/debug"
)

func TestSetupTLSConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                       string
		opts                       *SslOptions
		expectedInsecureSkipVerify bool
	}{
		{
			name: "Config nil, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
			},
			expectedInsecureSkipVerify: true,
		},
		{
			name: "Config nil, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify false, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
				Config: &tls.Config{
					InsecureSkipVerify: false,
				},
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify true, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
				Config: &tls.Config{
					InsecureSkipVerify: true,
				},
			},
			expectedInsecureSkipVerify: true,
		},
		{
			name: "Config.InsecureSkipVerify false, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
				Config: &tls.Config{
					InsecureSkipVerify: false,
				},
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify true, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
				Config: &tls.Config{
					InsecureSkipVerify: true,
				},
			},
			expectedInsecureSkipVerify: false,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			tlsConfig, err := setupTLSConfig(test.opts, &defaultLogger{})
			if err != nil {
				t.Fatalf("unexpected error %q", err.Error())
			}
			if tlsConfig.InsecureSkipVerify != test.expectedInsecureSkipVerify {
				t.Fatalf("got %v, but expected %v", tlsConfig.InsecureSkipVerify,
					test.expectedInsecureSkipVerify)
			}

			// Verify that VerifyPeerCertificate is set when InsecureSkipVerify is false
			// and DisableStrictCertificateValidation is false (default)
			if !tlsConfig.InsecureSkipVerify && tlsConfig.VerifyPeerCertificate == nil {
				t.Fatal("VerifyPeerCertificate should be set when InsecureSkipVerify is false")
			}
			// Verify that VerifyPeerCertificate is not set when InsecureSkipVerify is true
			if tlsConfig.InsecureSkipVerify && tlsConfig.VerifyPeerCertificate != nil {
				t.Fatal("VerifyPeerCertificate should not be set when InsecureSkipVerify is true")
			}
		})
	}
}

// errorConn is a mock net.Conn whose Close returns an error,
// triggering HandleError via Conn.closeWithError.
type errorConn struct {
	net.Conn
}

func (e errorConn) Close() error {
	return errors.New("mock close error")
}

func (e errorConn) SetTimeout(_ time.Duration) {}
func (e errorConn) GetTimeout() time.Duration  { return 0 }

// setDisarm is required of any reader installed as Conn.r (connReadSource). This
// mock is never read from, so there is nothing to disarm.
func (e errorConn) setDisarm(_ bool) {}

// TestHostConnPoolCloseDeadlock verifies that hostConnPool.Close() does not
// self-deadlock when defaultConnPicker closes connections that trigger
// HandleError callbacks.
//
// Deadlock chain (before fix):
//
//	Close() -> connPicker.Close() -> conn.Close() -> HandleError() -> pool.mu.Lock() (DEADLOCK)
func TestHostConnPoolCloseDeadlock(t *testing.T) {
	t.Parallel()

	host := &HostInfo{connectAddress: net.ParseIP("127.0.0.1"), port: 9042}
	session := &Session{
		cfg: ClusterConfig{
			NumConns:         2,
			ConvictionPolicy: &SimpleConvictionPolicy{},
		},
		logger: nopLogger{},
	}

	pool := &hostConnPool{
		session:    session,
		host:       host,
		size:       2,
		keyspace:   "test",
		connPicker: nopConnPicker{},
		logger:     nopLogger{},
		debouncer:  debounce.NewSimpleDebouncer(),
	}

	// Build a defaultConnPicker with Conns that trigger HandleError on Close.
	picker := newDefaultConnPicker(2)
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		conn := &Conn{
			r:            errorConn{},
			errorHandler: pool,
			cancel:       cancel,
			ctx:          ctx,
			logger:       nopLogger{},
		}
		_ = picker.Put(conn)
	}
	pool.connPicker = picker

	// Close must return before timeout; otherwise the pool is deadlocked.
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success — Close returned without deadlocking.
	case <-time.After(5 * time.Second):
		t.Fatal("hostConnPool.Close() deadlocked: timed out after 5 seconds")
	}
}

type poolNotifierCloseConn struct {
	errorConn
	entered chan struct{}
	release <-chan struct{}
}

func (c poolNotifierCloseConn) Close() error {
	close(c.entered)
	<-c.release
	return c.errorConn.Close()
}

// The cancellation path releases a broken notifier's pool lock so the test can
// report a failure and join both goroutines instead of leaking a deadlock.
type poolNotifierClosePicker struct {
	ConnPicker
	entered chan struct{}
	stop    <-chan struct{}
}

func (p poolNotifierClosePicker) Size() (int, int) {
	close(p.entered)
	result := make(chan [2]int, 1)
	go func() {
		count, missing := p.ConnPicker.Size()
		result <- [2]int{count, missing}
	}()
	select {
	case size := <-result:
		return size[0], size[1]
	case <-p.stop:
		return 0, 0
	}
}

func TestHostConnPoolNotifierDuringClose(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	closeEntered, releaseClose := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseClose) }) }
	defer release()
	sizeEntered := make(chan struct{})
	pool := &hostConnPool{logger: nopLogger{}}
	picker := newDefaultConnPicker(1)
	connCtx, connCancel := context.WithCancel(context.Background())
	defer connCancel()
	conn := &Conn{
		r:            poolNotifierCloseConn{entered: closeEntered, release: releaseClose},
		errorHandler: pool,
		ctx:          connCtx,
		cancel:       connCancel,
		logger:       nopLogger{},
	}
	if err := picker.Put(conn); err != nil {
		t.Fatal(err)
	}
	pool.connPicker = poolNotifierClosePicker{ConnPicker: picker, entered: sizeEntered, stop: ctx.Done()}
	closeDone := make(chan struct{})
	go func() { pool.Close(); close(closeDone) }()
	select {
	case <-closeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not reach the connection transport")
	}
	notifyDone := make(chan struct{})
	go func() { pool.notifyNodeConnected(true); close(notifyDone) }()
	select {
	case <-sizeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("notifier did not reach picker Size")
	}
	// Close owns the picker mutex; the notifier is now waiting for Size. The
	// transport error calls HandleError, which must be able to lock pool.mu.
	release()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Error("Close deadlocked with the notifier")
		cancel()
		<-closeDone
	}
	select {
	case <-notifyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("notifier did not finish after Close")
	}
}

// TestHostConnPoolConnectClosedPoolDoesNotDeadlock verifies that connect's
// already-closed-pool path does not close a connection while holding pool.mu.
func TestHostConnPoolConnectClosedPoolDoesNotDeadlock(t *testing.T) {
	t.Parallel()

	host := &HostInfo{connectAddress: net.ParseIP("127.0.0.1"), port: 9042}
	session := &Session{
		cfg: ClusterConfig{
			NumConns:         1,
			ConvictionPolicy: &SimpleConvictionPolicy{},
		},
		logger: nopLogger{},
	}

	pool := &hostConnPool{
		session:    session,
		host:       host,
		size:       1,
		keyspace:   "test",
		connPicker: nopConnPicker{},
		logger:     nopLogger{},
		debouncer:  debounce.NewSimpleDebouncer(),
		closed:     true,
	}

	ctx, cancel := context.WithCancel(context.Background())
	conn := &Conn{
		r:            errorConn{},
		errorHandler: pool,
		cancel:       cancel,
		ctx:          ctx,
		logger:       nopLogger{},
	}

	done := make(chan struct{})
	go func() {
		pool.mu.Lock()
		if pool.closed {
			pool.mu.Unlock()
			conn.Close()
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("closed-pool connect cleanup deadlocked: timed out after 5 seconds")
	}
}

// newUndialedHostPool builds a hostConnPool for host without connecting it.
// newHostConnPool is a pure constructor -- it installs a nopConnPicker and
// leaves the pool unfilled -- so this needs no server, and every HostPoolInfo
// accessor the iteration exposes is safe on the result.
func newUndialedHostPool(t *testing.T, session *Session, ip string) *hostConnPool {
	t.Helper()

	addr := net.ParseIP(ip)
	if addr == nil {
		t.Fatalf("newUndialedHostPool: %q is not an IP", ip)
	}
	host := &HostInfo{
		hostId:           MustRandomUUID(),
		connectAddress:   addr,
		broadcastAddress: addr,
		port:             9042,
	}
	return newHostConnPool(session, host, 1, "")
}

// TestPolicyConnPoolIteratePool covers policyConnPool.iteratePool, the engine
// behind the public Session.IterateHostPools. It had no coverage in either
// lane.
//
// The behaviour worth pinning is the early exit: iteratePool holds a read lock
// across the whole walk and breaks when the callback returns false, so a caller
// can stop after finding what it wants. A refactor that dropped the break would
// still pass a "visits everything" test.
func TestPolicyConnPoolIteratePool(t *testing.T) {
	t.Parallel()

	newPool := func(t *testing.T, ips ...string) *policyConnPool {
		t.Helper()
		session := &Session{logger: &testLogger{}}
		p := &policyConnPool{hostConnPools: map[UUID]*hostConnPool{}}
		for _, ip := range ips {
			hp := newUndialedHostPool(t, session, ip)
			p.hostConnPools[hp.host.hostUUID()] = hp
		}
		return p
	}

	t.Run("visits every pool", func(t *testing.T) {
		t.Parallel()

		p := newPool(t, "127.0.20.1", "127.0.20.2", "127.0.20.3")

		seen := map[string]bool{}
		p.iteratePool(func(info HostPoolInfo) bool {
			seen[info.Host().ConnectAddress().String()] = true
			return true
		})

		for _, want := range []string{"127.0.20.1", "127.0.20.2", "127.0.20.3"} {
			if !seen[want] {
				t.Errorf("pool for %s was never visited (saw %v)", want, seen)
			}
		}
	})

	t.Run("stops when the callback returns false", func(t *testing.T) {
		t.Parallel()

		p := newPool(t, "127.0.20.1", "127.0.20.2", "127.0.20.3")

		visits := 0
		p.iteratePool(func(HostPoolInfo) bool {
			visits++
			return false
		})

		if visits != 1 {
			t.Errorf("callback ran %d times after returning false, want 1", visits)
		}
	})

	t.Run("empty pool never invokes the callback", func(t *testing.T) {
		t.Parallel()

		p := newPool(t)

		p.iteratePool(func(HostPoolInfo) bool {
			t.Error("callback ran for a pool with no hosts")
			return true
		})
	})

	// iter is caller-supplied and runs under the pool's read lock, so it can
	// panic -- or a test callback can t.Fatal, which is a runtime.Goexit.
	// Either skips a bare RUnlock and strands the lock, and because the pool
	// never blocks on itself the symptom surfaces later and elsewhere: the next
	// addHost, removeHost or Close hangs, and the session silently stops
	// reacting to hosts coming up and going down.
	t.Run("a panicking callback does not strand the read lock", func(t *testing.T) {
		t.Parallel()

		p := newPool(t, "127.0.20.1")

		func() {
			defer func() { _ = recover() }()
			p.iteratePool(func(HostPoolInfo) bool { panic("boom from the callback") })
		}()

		locked := make(chan struct{})
		go func() {
			p.mu.Lock()
			p.mu.Unlock()
			close(locked)
		}()

		select {
		case <-locked:
		case <-time.After(5 * time.Second):
			t.Fatal("pool is wedged: the read lock outlived a panic in the callback")
		}
	})
}

// closeSignalPicker is a ConnPicker that reports when it has been closed.
//
// Closing a retired pool is the half of policyConnPool.removeHost that dropping
// the map entry does not prove: hostConnPool.Close is what reaches
// connPicker.Close and hangs up the host's connections, and it runs on a new
// goroutine, so there is nothing synchronous to assert on. Signalling from the
// picker makes the wait deterministic rather than a poll, and embedding
// nopConnPicker keeps this to the one method that matters.
type closeSignalPicker struct {
	nopConnPicker

	once   sync.Once
	closed chan struct{}
}

func newCloseSignalPicker() *closeSignalPicker {
	return &closeSignalPicker{closed: make(chan struct{})}
}

// Close is idempotent. hostConnPool.Close already guards against closing twice,
// but a double close here would panic rather than fail, which is a bad way for
// a regression in that guard to surface.
func (p *closeSignalPicker) Close() {
	p.once.Do(func() { close(p.closed) })
}

// newSignallingHostPool builds an undialed pool for host whose Close is
// observable. The connPicker is replaced before the pool is published to
// hostConnPools, so nothing else can be reading it yet.
func newSignallingHostPool(session *Session, host *HostInfo) (*hostConnPool, *closeSignalPicker) {
	pool := newHostConnPool(session, host, 1, "")
	picker := newCloseSignalPicker()
	pool.connPicker = picker
	return pool, picker
}

func awaitPoolClosed(t *testing.T, picker *closeSignalPicker, what string) {
	t.Helper()
	select {
	case <-picker.closed:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s: connection pool was never closed", what)
	}
}

func assertPoolNotClosed(t *testing.T, picker *closeSignalPicker, what string) {
	t.Helper()
	select {
	case <-picker.closed:
		t.Errorf("%s: connection pool was closed", what)
	default:
	}
}

// TestSessionRemoveHost covers Session.removeHost, which the ring refresher
// calls when a host leaves the ring (host_source.go). It had no coverage in
// either lane.
//
// It has to retire the host from all three places that track it -- the
// selection policy, the connection pool and the host source. Dropping any one
// leaves the driver routing to a node that is gone, so each is asserted
// separately.
func TestSessionRemoveHost(t *testing.T) {
	t.Parallel()

	// newNodeEventFixture (events_node_test.go) already assembles exactly the
	// trio removeHost touches: a recording policy, a connection pool and a
	// host source.
	f := newNodeEventFixture(t)
	host := f.addHost(t, "127.0.20.1")
	other := f.addHost(t, "127.0.20.2")

	// The fixture's pool is empty by default, and policyConnPool.removeHost
	// short-circuits on a missing host -- so with an empty pool the
	// s.pool.removeHost leg of removeHost is unobservable and dropping it
	// entirely would still pass. Populate it so that leg is actually pinned.
	// newHostConnPool is a pure constructor, so neither pool dials.
	hostPool, hostPicker := newSignallingHostPool(f.session, host)
	otherPool, otherPicker := newSignallingHostPool(f.session, other)
	f.session.pool.hostConnPools = map[UUID]*hostConnPool{
		host.hostUUID():  hostPool,
		other.hostUUID(): otherPool,
	}

	if _, ok := f.session.hostSource.getHostByIP("127.0.20.1"); !ok {
		t.Fatal("precondition: host is not in the host source")
	}
	if _, ok := f.session.pool.getPoolByHostID(host.HostID()); !ok {
		t.Fatal("precondition: host has no connection pool")
	}

	f.session.removeHost(host)

	assertStrings(t, "RemoveHost", f.policy.removeHostCalls(), []string{"127.0.20.1"})

	// policyConnPool.removeHost does two things, and the map entry only proves
	// the first. Dropping the entry without closing the pool leaves the retired
	// host's connections open -- a leak on every topology change, and a
	// regression the entry check alone cannot see, since reducing removeHost to
	// a bare delete() still satisfies it.
	if _, ok := f.session.pool.getPoolByHostID(host.HostID()); ok {
		t.Error("removed host still has a connection pool")
	}
	awaitPoolClosed(t, hostPicker, "removed host")

	if _, ok := f.session.pool.getPoolByHostID(other.HostID()); !ok {
		t.Error("removeHost also dropped an unrelated host's connection pool")
	}
	// Safe as a non-blocking check: the wait above already established that the
	// goroutine removeHost started has run, and it is the only one that could
	// have closed anything.
	assertPoolNotClosed(t, otherPicker, "unrelated host")

	if _, ok := f.session.hostSource.getHostByIP("127.0.20.1"); ok {
		t.Error("removed host is still resolvable in the host source")
	}
	// ringDescriber keeps two indexes, and getHostByIP only proves one of them.
	// Its ok comes from hostIPToUUID alone, so a host left behind in the hosts
	// map is invisible to the check above -- and hosts is what getHostsList
	// reads, which is what controlConn.attemptReconnect dials. Assert the ID
	// index separately.
	if got := f.session.hostSource.getHost(host.HostID()); got != nil {
		t.Error("removed host is still in the host source by ID")
	}

	if _, ok := f.session.hostSource.getHostByIP("127.0.20.2"); !ok {
		t.Error("removeHost also dropped an unrelated host")
	}
	if got := f.session.hostSource.getHost(other.HostID()); got == nil {
		t.Error("unrelated host disappeared from the host source by ID")
	}
}

// TestGetHostPoolByIDAbsent pins that GetHostPoolByID hands back a nil
// interface rather than a typed nil.
//
// getPoolByHostID reports absence through its ok result, not through the
// pointer, so returning that pointer unconditionally boxes a nil
// *hostConnPool into a non-nil HostPoolInfo. A caller guarding with
// `if pool != nil` would then get past the guard and panic on the first
// method call -- the failure lands at the call site, far from the cause.
func TestGetHostPoolByIDAbsent(t *testing.T) {
	t.Parallel()

	session := &Session{logger: &testLogger{}}
	session.pool = &policyConnPool{session: session, hostConnPools: map[UUID]*hostConnPool{}}

	present := &HostInfo{hostId: MustRandomUUID(), connectAddress: net.ParseIP("127.0.40.1")}
	session.pool.hostConnPools[present.hostUUID()] = newHostConnPool(session, present, 1, "")

	t.Run("present id returns the pool", func(t *testing.T) {
		info := session.GetHostPoolByID(present.HostID())
		if info == nil {
			t.Fatal("pool for a known host was not returned")
		}
		if got := info.Host().ConnectAddress().String(); got != "127.0.40.1" {
			t.Errorf("pool belongs to %s, want 127.0.40.1", got)
		}
	})

	for _, tc := range []struct {
		name   string
		hostID string
	}{
		{"absent id", MustRandomUUID().String()},
		{"malformed id", "not-a-uuid"},
		{"empty id", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := session.GetHostPoolByID(tc.hostID)
			if info != nil {
				// Not t.Fatal: calling through the interface is the point, and
				// it is what would panic before the fix.
				t.Errorf("got non-nil HostPoolInfo (%T) for %s", info, tc.name)
				t.Errorf("connection count reads %d", info.GetConnectionCount())
			}
		})
	}
}

// TestHostConnPoolConnectNoAttempts covers a ReconnectionPolicy that allows no
// attempts after Validate passed: connect must return an error, not hand a nil
// conn to initConnPicker.
func TestHostConnPoolConnectNoAttempts(t *testing.T) {
	t.Parallel()

	for _, retries := range []int{0, -1} {
		t.Run(strconv.Itoa(retries), func(t *testing.T) {
			session := &Session{
				cfg:    ClusterConfig{ReconnectionPolicy: &ConstantReconnectionPolicy{MaxRetries: retries}},
				logger: nopLogger{},
			}
			pool := newUndialedHostPool(t, session, "127.0.0.1")

			err := pool.connect()
			if err == nil || !strings.Contains(err.Error(), "no connection attempted") {
				t.Fatalf("connect() = %v, want the no-attempts error", err)
			}
		})
	}
}

type poolFillDialer struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

type failingPoolDialer struct {
	attempts atomic.Int32
	err      error
}

func (d *failingPoolDialer) DialHost(context.Context, *HostInfo) (*DialedHost, error) {
	d.attempts.Add(1)
	if d.err != nil {
		return nil, d.err
	}
	return nil, errors.New("pool connection failed")
}

type intervalCountingPolicy struct {
	attempts  int
	intervals atomic.Int32
}

func (p *intervalCountingPolicy) GetMaxRetries() int { return p.attempts }
func (p *intervalCountingPolicy) GetInterval(int) time.Duration {
	p.intervals.Add(1)
	return 0
}

func TestHostConnPoolWaitsOnlyBetweenAttempts(t *testing.T) {
	for _, attempts := range []int{0, 1, 3} {
		t.Run(strconv.Itoa(attempts), func(t *testing.T) {
			dialer := &failingPoolDialer{}
			session, host := newPoolFillTestSession(t, dialer, RoundRobinHostPolicy())
			pool := newHostConnPool(session, host, 1, "")
			t.Cleanup(pool.Close)
			policy := &intervalCountingPolicy{attempts: attempts}
			pool.fillWithPolicy(policy, true)
			if got := dialer.attempts.Load(); got != int32(attempts) {
				t.Fatalf("made %d attempts, want %d", got, attempts)
			}
			if got := policy.intervals.Load(); got != int32(max(attempts-1, 0)) {
				t.Fatalf("requested %d retry intervals for %d attempts", got, attempts)
			}
		})
	}
}

func TestHostConnPoolLogsLateInitialFailure(t *testing.T) {
	for _, initial := range []bool{true, false} {
		t.Run(strconv.FormatBool(initial), func(t *testing.T) {
			err := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("late initial dial failed")}
			session, host := newPoolFillTestSession(t, &failingPoolDialer{err: err}, RoundRobinHostPolicy())
			capture := &recordingLogger{}
			session.logger = capture
			session.sessionStateMu.Lock()
			session.isInitialized = true
			session.sessionStateMu.Unlock()
			pool := newHostConnPool(session, host, 1, "")
			t.Cleanup(pool.Close)
			if initial {
				pool.fillWithPolicy(session.cfg.InitialReconnectionPolicy, true)
			} else {
				pool.fill()
			}
			logged := strings.Contains(capture.String(), err.Error())
			if want := initial || debug.Enabled; logged != want {
				t.Fatalf("logged late failure = %v, want %v", logged, want)
			}
		})
	}
}

func TestHostConnPoolRefillUsesReconnectionPolicy(t *testing.T) {
	dialer := &failingPoolDialer{}
	session, host := newPoolFillTestSession(t, dialer, RoundRobinHostPolicy())
	session.cfg.InitialReconnectionPolicy = &NoReconnectionPolicy{}
	session.cfg.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 3}
	pool := newHostConnPool(session, host, 1, "")
	t.Cleanup(pool.Close)
	pool.fill()
	if got := dialer.attempts.Load(); got != 3 {
		t.Fatalf("refill made %d attempts, want 3", got)
	}
}

func TestPolicyConnPoolDoesNotAddHostsAfterClose(t *testing.T) {
	session, host := newPoolFillTestSession(t, nil, RoundRobinHostPolicy())
	session.pool.Close()
	session.pool.addHostWithPolicy(host, session.cfg.InitialReconnectionPolicy, true)
	if _, ok := session.pool.getPool(host); ok {
		t.Fatal("startup added a host pool after session close")
	}
}

func (d *poolFillDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	d.once.Do(func() { close(d.started) })
	select {
	case <-d.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", host.ConnectAddressAndPort())
	if err != nil {
		return nil, err
	}
	return &DialedHost{Conn: conn}, nil
}

func TestHostConnPoolNotifyNodeConnected(t *testing.T) {
	for _, state := range []string{"closed", "empty", "connected", "rejected"} {
		t.Run(state, func(t *testing.T) {
			f := newNodeEventFixture(t)
			host := f.addHost(t, "127.0.10.1")
			host.setState(NodeDown)
			pool := newHostConnPool(f.session, host, 1, "")
			picker := newDefaultConnPicker(1)
			if state != "empty" {
				picker.conns = []*Conn{nil}
			}
			pool.connPicker = picker
			if state == "closed" {
				// Observe Close after the flag is set, before picker cleanup.
				pool.mu.Lock()
				pool.closed = true
				pool.mu.Unlock()
				t.Cleanup(picker.Close)
			}
			f.session.cfg.HostFilter = HostFilterFunc(func(*HostInfo) bool {
				pool.Close()
				return true
			})
			done := make(chan struct{})
			go func() { pool.notifyNodeConnected(state != "rejected"); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("notification held the pool lock across a callback")
			}
			if got := len(f.policy.hostUpCalls()); got != map[string]int{"closed": 0, "empty": 0, "connected": 1, "rejected": 0}[state] {
				t.Fatalf("HostUp called %d times for %s pool", got, state)
			}
		})
	}
}

type poolFillPolicy struct {
	roundRobinHostPolicy
	up chan struct{}
}

type blockingHostUpPolicy struct {
	HostSelectionPolicy
	entered chan struct{}
	release chan struct{}
}

func (p *blockingHostUpPolicy) HostUp(host *HostInfo) {
	close(p.entered)
	<-p.release
	p.HostSelectionPolicy.HostUp(host)
}

func TestHostConnPoolFillAnnouncesHostBeforeReturning(t *testing.T) {
	policy := &blockingHostUpPolicy{
		HostSelectionPolicy: RoundRobinHostPolicy(),
		entered:             make(chan struct{}),
		release:             make(chan struct{}),
	}
	session, host := newPoolFillTestSession(t, nil, policy)
	pool := newHostConnPool(session, host, 1, "")
	t.Cleanup(pool.Close)
	unblock := sync.OnceFunc(func() { close(policy.release) })
	t.Cleanup(unblock)
	done := make(chan struct{})
	go func() { pool.fill(); close(done) }()
	select {
	case <-policy.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first connection did not announce HostUp")
	}
	select {
	case <-done:
		t.Fatal("fill returned before HostUp completed")
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("fill did not return after HostUp completed")
	}
}

func TestHostConnPoolLogsStartupDialFailure(t *testing.T) {
	var output bytes.Buffer
	session := &Session{}
	pool := &hostConnPool{session: session, logger: log.New(&output, "", 0)}
	err := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("startup dial failed")}
	pool.logConnectErr(err, false)
	if !strings.Contains(output.String(), err.Error()) {
		t.Fatalf("startup failure was not logged: %q", output.String())
	}
}

func (p *poolFillPolicy) HostUp(host *HostInfo) {
	p.roundRobinHostPolicy.HostUp(host)
	p.up <- struct{}{}
}

type poolFillConvictionPolicy struct {
	ConvictionPolicy
	failures chan error
}

func (p poolFillConvictionPolicy) AddFailure(err error, _ *HostInfo) bool {
	p.failures <- err
	return false
}

type rejectingPoolPicker struct {
	ConnPicker
	err error
}

func (p rejectingPoolPicker) Put(*Conn) error { return p.err }

func TestHostConnPoolConnectionOutcomes(t *testing.T) {
	for _, initiallyConnected := range []bool{false, true} {
		for _, outcome := range []string{"closed", "rejected", "accepted"} {
			t.Run(strconv.FormatBool(initiallyConnected)+"/"+outcome, func(t *testing.T) {
				srv := NewTestServer(t, defaultProto, context.Background())
				t.Cleanup(srv.Stop)
				dialer := &poolFillDialer{started: make(chan struct{}), release: make(chan struct{})}
				unblock := sync.OnceFunc(func() { close(dialer.release) })
				t.Cleanup(unblock)
				policy := &poolFillPolicy{up: make(chan struct{}, 1)}
				cfg := testCluster(defaultProto, srv.Address)
				cfg.HostDialer = dialer
				failures := make(chan error, 1)
				cfg.ConvictionPolicy = poolFillConvictionPolicy{ConvictionPolicy: &SimpleConvictionPolicy{}, failures: failures}
				cfg.PoolConfig.HostSelectionPolicy = policy
				cfg.Logger = nopLogger{}
				session, err := newSessionCommon(*cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(session.Close)
				host := srv.host()
				host.setState(NodeDown)
				size := 1
				if initiallyConnected {
					size = 2
				}
				pool := newHostConnPool(session, host, size, "")
				t.Cleanup(pool.Close)
				picker := newDefaultConnPicker(size)
				if initiallyConnected {
					picker.conns = []*Conn{nil}
				}
				rejection := errors.New("rejected connection")
				if outcome == "rejected" {
					pool.connPicker = rejectingPoolPicker{ConnPicker: picker, err: rejection}
				} else {
					pool.connPicker = picker
				}
				done := make(chan struct{})
				var workerErr error
				var workerAccepted bool
				go func() {
					if initiallyConnected {
						// Test the asynchronous fill worker's return contract directly.
						// Returning from fill itself does not join this worker.
						workerAccepted, workerErr = pool.connectMany(1)
					} else {
						pool.fill()
					}
					close(done)
				}()
				select {
				case <-dialer.started:
				case <-time.After(5 * time.Second):
					t.Fatal("pool did not start connecting")
				}
				if outcome == "closed" {
					pool.Close()
				}
				unblock()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("fill did not return")
				}
				if initiallyConnected {
					switch outcome {
					case "accepted":
						if !workerAccepted || workerErr != nil || pool.GetConnectionCount() != 2 {
							t.Fatalf("accepted worker: err=%v count=%d", workerErr, pool.GetConnectionCount())
						}
					case "closed":
						if workerAccepted || workerErr != errPoolClosed {
							t.Fatalf("closed worker returned %v", workerErr)
						}
					case "rejected":
						if workerAccepted || !errors.Is(workerErr, rejection) {
							t.Fatalf("rejected worker lost cause: %v", workerErr)
						}
						pool.connPicker = picker
						retryDone := make(chan error, 1)
						go func() { _, err := pool.connectMany(1); retryDone <- err }()
						select {
						case err := <-retryDone:
							if err != nil || pool.GetConnectionCount() != 2 {
								t.Fatalf("retry after rejection: err=%v count=%d", err, pool.GetConnectionCount())
							}
						case <-time.After(5 * time.Second):
							t.Fatal("retry after rejection did not finish")
						}
					}
					return
				}
				if outcome == "accepted" {
					select {
					case <-policy.up:
					case <-time.After(5 * time.Second):
						t.Fatal("accepted connection did not announce the host UP")
					}
					if !host.IsUp() {
						t.Fatal("accepted connection left the host DOWN")
					}
					return
				}
				if count := pool.GetConnectionCount(); count != 0 {
					t.Fatalf("discarded first connection left %d pool connections", count)
				}
				select {
				case err := <-failures:
					t.Fatalf("discarded connection convicted host: %v", err)
				default:
				}
			})
		}
	}
}

func TestHostConnPoolFillFailureClassification(t *testing.T) {
	cause := errors.New("picker rejected connection")
	rejected := connRejectedError{cause}
	if !errors.Is(rejected, cause) {
		t.Fatal("rejection lost its original cause")
	}
	dialErr := errors.New("dial failed")
	for _, err := range []error{nil, errPoolClosed, rejected, dialErr,
		fmt.Errorf("wrapped: %w", errPoolClosed), fmt.Errorf("wrapped: %w", rejected), fmt.Errorf("wrapped: %w", dialErr)} {
		policy := poolFillConvictionPolicy{ConvictionPolicy: &SimpleConvictionPolicy{}, failures: make(chan error, 1)}
		session := &Session{cfg: ClusterConfig{ConvictionPolicy: policy}, logger: nopLogger{}}
		pool := newUndialedHostPool(t, session, "127.0.0.1")
		pool.fillingStopped(err)
		wantFailure := errors.Is(err, dialErr)
		select {
		case got := <-policy.failures:
			if !wantFailure || got != err {
				t.Fatalf("conviction got %v for %v", got, err)
			}
		default:
			if wantFailure {
				t.Fatal("connection failure did not reach conviction policy")
			}
		}
	}
}

type poolOneFailureDialer struct {
	HostDialer
	failure error
	once    sync.Once
}

func (d *poolOneFailureDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	var failure error
	d.once.Do(func() { failure = d.failure })
	if failure != nil {
		return nil, failure
	}
	return d.HostDialer.DialHost(ctx, host)
}

type poolOneRejectionPicker struct {
	ConnPicker
	once sync.Once
}

func (p *poolOneRejectionPicker) Put(conn *Conn) error {
	reject := false
	p.once.Do(func() { reject = true })
	if reject {
		return errors.New("first connection rejected")
	}
	return p.ConnPicker.Put(conn)
}

func newPoolFillTestSession(t *testing.T, dialer HostDialer, policy HostSelectionPolicy) (*Session, *HostInfo) {
	t.Helper()
	srv := NewTestServer(t, defaultProto, context.Background())
	t.Cleanup(srv.Stop)
	cfg := testCluster(defaultProto, srv.Address)
	cfg.HostDialer = dialer
	cfg.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 1}
	cfg.PoolConfig.HostSelectionPolicy = policy
	cfg.Logger = nopLogger{}
	session, err := newSessionCommon(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	return session, srv.host()
}

func TestHostConnPoolMixedRefillNotifies(t *testing.T) {
	dialer := &poolFillDialer{started: make(chan struct{}), release: make(chan struct{})}
	close(dialer.release)
	policy := &poolFillPolicy{up: make(chan struct{}, 1)}
	session, host := newPoolFillTestSession(t, dialer, policy)
	host.setState(NodeDown)
	pool := newHostConnPool(session, host, 3, "")
	t.Cleanup(pool.Close)
	picker := newDefaultConnPicker(3)
	picker.conns = []*Conn{nil}
	pool.connPicker = &poolOneRejectionPicker{ConnPicker: picker}
	pool.fill()
	select {
	case <-policy.up:
	case <-time.After(5 * time.Second):
		t.Fatal("accepted/rejected refill did not notify the host UP")
	}
	if !host.IsUp() || pool.GetConnectionCount() != 2 {
		t.Fatalf("mixed refill: up=%v count=%d", host.IsUp(), pool.GetConnectionCount())
	}
}

type countingRejectingPoolPicker struct {
	rejectingPoolPicker
	rejected atomic.Int32
}

func (p *countingRejectingPoolPicker) Put(conn *Conn) error {
	p.rejected.Add(1)
	return p.rejectingPoolPicker.Put(conn)
}

func TestHostConnPoolRejectedRefillDoesNotNotify(t *testing.T) {
	dialer := &poolFillDialer{started: make(chan struct{}), release: make(chan struct{})}
	close(dialer.release)
	policy := &poolFillPolicy{up: make(chan struct{}, 1)}
	session, host := newPoolFillTestSession(t, dialer, policy)
	host.setState(NodeDown)
	pool := newHostConnPool(session, host, 3, "")
	t.Cleanup(pool.Close)
	picker := newDefaultConnPicker(3)
	picker.conns = []*Conn{nil}
	rejecting := &countingRejectingPoolPicker{
		rejectingPoolPicker: rejectingPoolPicker{ConnPicker: picker, err: errors.New("local rejection")},
	}
	pool.connPicker = rejecting
	select {
	case <-pool.fill():
		// The refill worker has completed its notification decision and callback.
	case <-time.After(5 * time.Second):
		t.Fatal("rejected refill did not finish")
	}
	if got := rejecting.rejected.Load(); got != 2 {
		t.Fatalf("refill rejected %d connections, want 2", got)
	}
	select {
	case <-policy.up:
		t.Fatal("all-rejected refill announced the host UP")
	default:
	}
	if host.IsUp() || pool.GetConnectionCount() != 1 {
		t.Fatalf("rejected refill: up=%v count=%d", host.IsUp(), pool.GetConnectionCount())
	}
}

func TestHostConnPoolMixedFailures(t *testing.T) {
	for _, outcome := range []string{"accepted/rejected", "failure/rejected", "rejected/rejected"} {
		t.Run(outcome, func(t *testing.T) {
			dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("unreachable host")}
			inner := &poolFillDialer{started: make(chan struct{}), release: make(chan struct{})}
			close(inner.release)
			var dialer HostDialer = inner
			if outcome == "failure/rejected" {
				dialer = &poolOneFailureDialer{HostDialer: inner, failure: dialErr}
			}
			policy := &poolFillPolicy{up: make(chan struct{}, 1)}
			session, host := newPoolFillTestSession(t, dialer, policy)
			pool := newHostConnPool(session, host, 3, "")
			t.Cleanup(pool.Close)
			picker := newDefaultConnPicker(3)
			picker.conns = []*Conn{nil}
			if outcome == "accepted/rejected" {
				pool.connPicker = &poolOneRejectionPicker{ConnPicker: picker}
			} else {
				pool.connPicker = rejectingPoolPicker{ConnPicker: picker, err: errors.New("local rejection")}
			}
			type result struct {
				err      error
				accepted bool
			}
			done := make(chan result, 1)
			go func() { accepted, err := pool.connectMany(2); done <- result{err, accepted} }()
			select {
			case got := <-done:
				if got.accepted != (outcome == "accepted/rejected") {
					t.Fatalf("%s accepted=%v", outcome, got.accepted)
				}
				if outcome == "failure/rejected" {
					if !errors.Is(got.err, dialErr) || !isHostFailure(got.err) {
						t.Fatalf("mixed failures lost the genuine dial error: %v", got.err)
					}
				} else if got.err == nil || isHostFailure(got.err) {
					t.Fatalf("local rejection classification lost: %v", got.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("mixed connection attempts did not finish")
			}
		})
	}
}

func TestPreferredPoolConnectError(t *testing.T) {
	dialErr := errors.New("dial failed")
	rejected := connRejectedError{errors.New("local rejection")}
	for _, order := range [][]error{{dialErr, rejected}, {rejected, dialErr},
		{dialErr, errPoolClosed}, {errPoolClosed, dialErr},
		{dialErr, fmt.Errorf("wrapped rejection: %w", rejected)}} {
		var got error
		for _, err := range order {
			got = preferredPoolConnectError(got, err)
		}
		if got != dialErr {
			t.Fatalf("order %v lost genuine failure: %v", order, got)
		}
	}
}
