package yolink

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"log/slog"
	"testing"
	"time"
)

func TestCertificateRenewal(t *testing.T) {
	f := newFakeCloud(t)
	f.startBroker()
	c := f.connect(Config{Logger: slog.New(slog.DiscardHandler)})
	certs, err := newClientCerts(c)
	if err != nil {
		t.Fatal(err)
	}
	get := func(after time.Duration) (*tls.Certificate, error) {
		now := time.Now().Add(after)
		c.now = func() time.Time { return now }
		c.dropToken(c.token) // so that only the certificate's age matters
		return certs.get(t.Context())
	}
	first, err := get(0)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := get(certLifetime / 2); err != nil || again != first {
		t.Errorf("halfway through its life: new certificate or err %v, want the same one", err)
	}
	f.certDown = true
	if again, err := get(certLifetime - time.Hour); err != nil || again != first {
		t.Errorf("renewal failed but still valid: err = %v, want the same certificate", err)
	}
	if _, err := get(certLifetime + time.Hour); err == nil {
		t.Error("renewal failed and expired: err = nil")
	}
	f.certDown = false
	f.certLife = 2 * certLifetime
	if renewed, err := get(certLifetime + time.Hour); err != nil || renewed == first {
		t.Errorf("renewal: err = %v, want a new certificate", err)
	}
}

func TestCertKeyIsStable(t *testing.T) {
	key, err := certKey(testUAID, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.PublicKey.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	const want = "0034c2f7f2efe5c9568d3c0c615dd1866f51c1586be5523ef2b775ef7a81feae"
	if got := fmt.Sprintf("%x", sha256.Sum256(pub)); got != want {
		t.Errorf("public key fingerprint = %s, want %s", got, want)
	}
}
