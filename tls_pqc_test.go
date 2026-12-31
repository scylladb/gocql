//go:build unit
// +build unit

package gocql

import (
	"context"
	"crypto/tls"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

// pqcHandshake runs a TLS handshake between a client built from opts and an
// in-memory server limited to serverCurves (nil means Go's defaults).
func pqcHandshake(t *testing.T, opts *SslOptions, serverCurves []tls.CurveID) (tls.ConnectionState, error) {
	t.Helper()
	cert, key, err := generateCertificate(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	clientCfg, err := setupTLSConfig(opts, &defaultLogger{})
	if err != nil {
		t.Fatal(err)
	}
	// A TCP listener, not net.Pipe: unbuffered pipes deadlock on TLS 1.3 session tickets.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		s, err := ln.Accept()
		if err != nil {
			return
		}
		defer s.Close()
		_ = tls.Server(s, &tls.Config{
			Certificates:     []tls.Certificate{{Certificate: [][]byte{cert.Raw}, PrivateKey: key}},
			CurvePreferences: serverCurves,
		}).Handshake()
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	client := tls.Client(c, clientCfg)
	err = client.Handshake()
	return client.ConnectionState(), err
}

func TestPQCEnforced(t *testing.T) {
	t.Parallel()

	t.Run("negotiates ML-KEM", func(t *testing.T) {
		st, err := pqcHandshake(t, &SslOptions{PQCEnforced: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if st.Version != tls.VersionTLS13 || !slices.Contains(pqcCurvePreferences, st.CurveID) {
			t.Fatalf("got version %x curve %v, want TLS 1.3 with ML-KEM", st.Version, st.CurveID)
		}
	})

	t.Run("fails against classical-only server", func(t *testing.T) {
		if _, err := pqcHandshake(t, &SslOptions{PQCEnforced: true}, []tls.CurveID{tls.CurveP256}); err == nil {
			t.Fatal("expected handshake to fail")
		}
	})

	t.Run("default off falls back to classical", func(t *testing.T) {
		st, err := pqcHandshake(t, &SslOptions{}, []tls.CurveID{tls.CurveP256})
		if err != nil {
			t.Fatal(err)
		}
		if st.CurveID != tls.CurveP256 {
			t.Fatalf("got curve %v, want P-256", st.CurveID)
		}
	})

	t.Run("overrides user config without mutating it", func(t *testing.T) {
		user := &tls.Config{MinVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP256}}
		cfg, err := setupTLSConfig(&SslOptions{Config: user, PQCEnforced: true}, &defaultLogger{})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.MinVersion != tls.VersionTLS13 || !slices.Equal(cfg.CurvePreferences, pqcCurvePreferences) {
			t.Fatalf("got MinVersion %x curves %v", cfg.MinVersion, cfg.CurvePreferences)
		}
		if user.MinVersion != tls.VersionTLS12 || !slices.Equal(user.CurvePreferences, []tls.CurveID{tls.CurveP256}) {
			t.Fatal("user tls.Config was mutated")
		}
	})

	t.Run("keeps a narrower ML-KEM choice", func(t *testing.T) {
		user := &tls.Config{CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}}
		cfg, err := setupTLSConfig(&SslOptions{Config: user, PQCEnforced: true}, &defaultLogger{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.CurvePreferences, []tls.CurveID{tls.SecP384r1MLKEM1024}) {
			t.Fatalf("got curves %v, want only SecP384r1MLKEM1024", cfg.CurvePreferences)
		}
	})

	t.Run("rejects MaxVersion below TLS 1.3", func(t *testing.T) {
		_, err := setupTLSConfig(&SslOptions{Config: &tls.Config{MaxVersion: tls.VersionTLS12}, PQCEnforced: true}, &defaultLogger{})
		if err == nil {
			t.Fatal("expected error")
		}
	})
}

func TestCheckPQCKeyExchange(t *testing.T) {
	t.Parallel()

	// serve accepts one connection and runs a TLS server limited to serverCurves.
	serve := func(t *testing.T, serverCurves []tls.CurveID) string {
		t.Helper()
		cert, key, err := generateCertificate(true, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			s, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { s.Close() })
			_ = tls.Server(s, &tls.Config{
				Certificates:     []tls.Certificate{{Certificate: [][]byte{cert.Raw}, PrivateKey: key}},
				CurvePreferences: serverCurves,
			}).Handshake()
		}()
		return ln.Addr().String()
	}
	dial := func(t *testing.T, addr string) net.Conn {
		t.Helper()
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	// lazyTLS returns a client whose handshake has not run yet.
	lazyTLS := func(t *testing.T, serverCurves []tls.CurveID) *tls.Conn {
		return tls.Client(dial(t, serve(t, serverCurves)), &tls.Config{InsecureSkipVerify: true})
	}
	ctx := context.Background()

	t.Run("rejects classical", func(t *testing.T) {
		err := checkPQCKeyExchange(ctx, lazyTLS(t, []tls.CurveID{tls.CurveP256}), pqcCurvePreferences)
		if err == nil || !strings.Contains(err.Error(), "uses key exchange") {
			t.Fatalf("got %v, want key exchange error", err)
		}
	})

	t.Run("accepts ML-KEM after completing a lazy handshake", func(t *testing.T) {
		c := lazyTLS(t, nil)
		if err := checkPQCKeyExchange(ctx, c, pqcCurvePreferences); err != nil {
			t.Fatal(err)
		}
		if !c.ConnectionState().HandshakeComplete {
			t.Fatal("handshake not completed")
		}
	})

	t.Run("rejects classical behind a wrapper", func(t *testing.T) {
		c := lazyTLS(t, []tls.CurveID{tls.CurveP256})
		if err := c.Handshake(); err != nil {
			t.Fatal(err)
		}
		wrapped := struct{ *tls.Conn }{c}
		if err := checkPQCKeyExchange(ctx, wrapped, pqcCurvePreferences); err == nil || !strings.Contains(err.Error(), "uses key exchange") {
			t.Fatalf("got %v, want key exchange error", err)
		}
	})

	t.Run("rejects a non-TLS connection", func(t *testing.T) {
		err := checkPQCKeyExchange(ctx, dial(t, serve(t, nil)), pqcCurvePreferences)
		if err == nil || !strings.Contains(err.Error(), "not a crypto/tls connection") {
			t.Fatalf("got %v, want not-TLS error", err)
		}
	})

	t.Run("rejects an ML-KEM group outside a narrowed list", func(t *testing.T) {
		err := checkPQCKeyExchange(ctx, lazyTLS(t, nil), []tls.CurveID{tls.SecP384r1MLKEM1024})
		if err == nil || !strings.Contains(err.Error(), "X25519MLKEM768") {
			t.Fatalf("got %v, want X25519MLKEM768 rejected", err)
		}
	})

	t.Run("a stalled handshake ends with the context", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			s, err := ln.Accept()
			if err == nil {
				t.Cleanup(func() { s.Close() }) // accept, never answer
			}
		}()
		c := tls.Client(dial(t, ln.Addr().String()), &tls.Config{InsecureSkipVerify: true})
		tctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		if err := checkPQCKeyExchange(tctx, c, pqcCurvePreferences); err == nil {
			t.Fatal("expected a handshake error")
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Fatalf("handshake took %v, want it bounded by the context", d)
		}
	})
}
