package control

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/ledger"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// Issue a short-lived test identity for both sides. No certificate or
// private key is checked in or fetched from an external service.
func loopbackIdentity(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "control.test"}, DNSNames: []string{"control.test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}), 0600); err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func TestM6ControlTLS(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx := t.Context()
	cert, key := loopbackIdentity(t)
	now := time.Unix(500, 0)
	store := ledger.NewMemStoreWithClock(func() time.Time { return now })
	if err := store.SeedKey(ctx, strings.Repeat("b", 64), ledger.Key{TenantID: "t", KeyID: "k", BalanceMicros: 100, RPMLimit: 2, TPMLimit: 12, AllowedModels: []string{"m"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewServerWithOptions(store, ServerOptions{TLSEnabled: true}); err == nil {
		t.Fatal("missing identity")
	}
	for _, o := range []ClientOptions{{TLSCAFile: cert}, {TLSEnabled: true, TLSCAFile: "missing"}, {TLSEnabled: true, TLSCAFile: key}, {TLSEnabled: true, TLSKeyFile: cert, TLSCertFile: key}} {
		if _, err := NewClientWithOptions("localhost:1", time.Second, o); err == nil {
			t.Fatal("invalid credentials")
		}
	}
	for _, mutual := range []bool{false, true} {
		opts := ServerOptions{AuthToken: "test", TLSEnabled: true, TLSCertFile: cert, TLSKeyFile: key}
		if mutual {
			opts.TLSCAFile = cert
		}
		srv, err := NewServerWithOptions(store, opts)
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go srv.Serve(ln)
		defer Stop(ctx, srv)
		o := ClientOptions{TLSCAFile: cert, TLSEnabled: true, TLSServerName: "control.test"}
		dial := func(o ClientOptions) *Client {
			c, err := NewClientWithOptions(ln.Addr().String(), 2*time.Second, o)
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		if mutual {
			c := dial(o)
			if _, err := health.NewHealthClient(c.conn).Check(ctx, &health.HealthCheckRequest{}); err == nil {
				t.Fatal("accepted missing client cert")
			}
			c.Close()
			o.TLSCertFile, o.TLSKeyFile = cert, key
		}
		for _, token := range []string{"", "wrong"} {
			o.AuthToken = token
			bad := dial(o)
			if _, err := bad.GetKeyPolicy(ctx, "k"); status.Code(err) != codes.Unauthenticated {
				t.Fatal(err)
			}
			if _, err := health.NewHealthClient(bad.conn).Check(ctx, &health.HealthCheckRequest{}); err != nil {
				t.Fatal(err)
			}
			bad.Close()
		}
		o.AuthToken = "test"
		c := dial(o)
		defer c.Close()
		if k, err := c.GetKeyPolicy(ctx, "k"); err != nil || k.TenantID != "t" || k.KeyID != "k" || k.RPMLimit != 2 || k.TPMLimit != 12 || k.AllowedModels[0] != "m" {
			t.Fatal(k, err)
		}
		if _, err := c.GetKeyPolicy(ctx, "bad"); err != ledger.ErrNotFound {
			t.Fatal(err)
		}
		if _, err := c.ExpireReservations(ctx, now, 0); err != ledger.ErrInvalid {
			t.Fatal(err)
		}
		if _, err := c.ReserveWithTTL(ctx, rand.Text(), "t", "k", "m", 50, time.Second); err != nil {
			t.Fatal(err)
		}
		if n, err := c.ExpireReservations(ctx, now, 1); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if n, err := c.ExpireReservations(ctx, now.Add(time.Second), 1); err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
}
