package gocql

import (
	"context"
	"errors"
	"fmt"
)

// SingleHostQueryExecutor allows to quickly execute diagnostic queries while
// connected to only a single node.
// The executor opens only a single connection to a node and does not use
// connection pools.
// Queries start at consistency ONE and use the cluster's retry policy and
// default idempotence. Retry reuses the same connection. RetryNextHost
// selects the current connection, which may still be the same one.
// Attempts are visible in query metrics but the query observer is not notified.
type SingleHostQueryExecutor struct {
	session *Session
	control *controlConn
}

// Exec executes the query without returning any rows.
func (e SingleHostQueryExecutor) Exec(stmt string, values ...any) error {
	return e.Iter(stmt, values...).Close()
}

// Iter executes the query and returns an iterator capable of iterating
// over all results.
func (e SingleHostQueryExecutor) Iter(stmt string, values ...any) *Iter {
	qry := e.session.Query(stmt, values...).Consistency(One).RoutingKey([]byte{}).Trace(nil)
	policy := qry.retryPolicy()
	if policy == nil {
		policy = defaultRetryPolicy
	}
	ch := e.control.getConn()
	var potentiallyExecuted bool
	for {
		iter := ch.attemptQuery(qry)
		if iter.err == nil {
			return iter
		}

		cancelled := errors.Is(iter.err, context.Canceled) || errors.Is(iter.err, context.DeadlineExceeded)
		qErr := queryErrorForRetry(iter.err, potentiallyExecuted || cancelled, qry.IsIdempotent())
		iter.err = qErr
		if cancelled || !policy.Attempt(qry) {
			return iter
		}
		switch policy.GetRetryType(qErr) {
		case Retry:
			// Keep the connection used for this attempt.
		case RetryNextHost:
			ch = e.control.getConn()
		case Rethrow, Ignore:
			return iter
		default:
			iter.err = ErrUnknownRetryType
			return iter
		}
		potentiallyExecuted = qErr.PotentiallyExecuted()
		iter.finalize(true)
	}
}

func (e SingleHostQueryExecutor) Close() {
	if e.control != nil {
		e.control.close()
	}
	if e.session != nil {
		e.session.Close()
	}
}

// NewSingleHostQueryExecutor creates a SingleHostQueryExecutor by connecting
// to one of the hosts specified in the ClusterConfig.
// If ProtoVersion is not specified version 4 is used.
// Caller is responsible for closing the executor after use.
func NewSingleHostQueryExecutor(cfg *ClusterConfig) (e SingleHostQueryExecutor, err error) {
	// Check that hosts in the ClusterConfig is not empty
	if len(cfg.Hosts) < 1 {
		err = ErrNoHosts
		return
	}

	c := *cfg

	// If protocol version not set assume 4 and skip discovery
	if c.ProtoVersion == 0 {
		c.ProtoVersion = protoVersion4
	}

	// Close in case of error
	defer func() {
		if err != nil {
			e.Close()
		}
	}()

	// Create uninitialised session
	c.disableInit = true
	if e.session, err = NewSession(c); err != nil {
		err = fmt.Errorf("new session: %w", err)
		return
	}

	var hosts []*HostInfo
	// Use the port resolved by Validate() (stored in the session config) rather
	// than the original c.Port which may still be 0 if the user did not set it
	// explicitly.
	if hosts, err = resolveInitialEndpoints(c.DNSResolver, c.Hosts, e.session.cfg.Port, c.Logger); err != nil {
		err = fmt.Errorf("addrs to hosts: %w", err)
		return
	}

	// Create control connection to one of the hosts
	e.control = createControlConn(e.session)

	// shuffle endpoints so not all drivers will connect to the same initial
	// node.
	hosts = shuffleHosts(hosts)

	conncfg := e.session.controlConnConfig()

	var conn *Conn

	for _, host := range hosts {
		conn, err = e.control.session.dial(e.control.session.ctx, host, conncfg, e.control)
		if err != nil {
			e.control.session.logger.Printf("gocql: unable to dial control conn %v:%v: %v\n", host.ConnectAddress(), host.Port(), err)
			continue
		}
		err = e.control.setupConn(conn)
		if err == nil {
			conn.finalizeConnection()
			break
		}
		e.control.session.logger.Printf("gocql: unable setup control conn %v:%v: %v\n", host.ConnectAddress(), host.Port(), err)
		conn.Close()
		conn = nil
	}

	if conn == nil {
		err = fmt.Errorf("setup: %w", err)
		return
	}

	return
}
