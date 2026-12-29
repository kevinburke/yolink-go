package yolink

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	certLifetime    = 30 * 24 * time.Hour
	certRenewBefore = 24 * time.Hour
)

// clientCerts supplies the client certificate the TLS broker requires. YoLink
// issues one for a key we generate, through Home.requestUacCertificate.
type clientCerts struct {
	c   *Client
	key *ecdsa.PrivateKey

	mu   sync.Mutex
	cert *tls.Certificate
}

func newClientCerts(c *Client) (*clientCerts, error) {
	key, err := certKey(c.uaid, c.secret)
	if err != nil {
		return nil, err
	}
	return &clientCerts{c: c, key: key}, nil
}

// certKey derives the certificate's private key from the UAC. YoLink requires
// every certificate requested for one UAC to use the same key, so a random key
// would have to be stored, and losing the file would mean making a new UAC.
// Deriving it stores nothing, and gives nothing away: anyone who has the secret
// can already request a certificate of their own.
func certKey(uaid, secret string) (*ecdsa.PrivateKey, error) {
	// A P-256 key is a 32-byte number below the curve's order. Nearly every
	// 32-byte string is; try the next one if this one is not.
	for i := range 8 {
		info := fmt.Sprintf("yolink-go mqtt client key %d", i)
		b, err := hkdf.Key(sha256.New, []byte(secret), []byte(uaid), info, 32)
		if err != nil {
			return nil, fmt.Errorf("yolink: derive certificate key: %w", err)
		}
		if key, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), b); err == nil {
			return key, nil
		}
	}
	return nil, errors.New("yolink: could not derive a certificate key")
}

// forHandshake is for tls.Config.GetClientCertificate.
func (cc *clientCerts) forHandshake(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return cc.get(info.Context())
}

// get returns the current certificate. It requests one the first time and when
// the current one is about to expire.
func (cc *clientCerts) get(ctx context.Context) (*tls.Certificate, error) {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.cert != nil && cc.c.now().Before(cc.cert.Leaf.NotAfter.Add(-certRenewBefore)) {
		return cc.cert, nil
	}
	cert, err := cc.request(ctx)
	if err != nil {
		if cc.cert != nil && cc.c.now().Before(cc.cert.Leaf.NotAfter) {
			cc.c.logger.Warn("yolink: certificate renewal failed; using the current one", "expires_at", cc.cert.Leaf.NotAfter, "err", err)
			return cc.cert, nil
		}
		return nil, fmt.Errorf("yolink: get MQTT client certificate: %w", err)
	}
	cc.cert = cert
	return cert, nil
}

func (cc *clientCerts) request(ctx context.Context) (*tls.Certificate, error) {
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: "yolink-go"},
	}, cc.key)
	if err != nil {
		return nil, err
	}
	params := struct {
		Expire int64  `json:"expire"` // seconds
		CSR    string `json:"csr"`
	}{
		Expire: int64(certLifetime.Seconds()),
		CSR:    string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr})),
	}
	var data struct {
		Cert struct {
			PEM string `json:"pem"`
		} `json:"cert"`
	}
	if err := cc.c.call(ctx, request{Method: "Home.requestUacCertificate", Params: params}, &data); err != nil {
		return nil, err
	}
	cert := &tls.Certificate{PrivateKey: cc.key}
	for rest := []byte(data.Cert.PEM); ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type == "CERTIFICATE" {
			cert.Certificate = append(cert.Certificate, block.Bytes)
		}
	}
	if len(cert.Certificate) == 0 {
		return nil, errors.New("response has no PEM certificate")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("parse issued certificate: %w", err)
	}
	if !cc.key.PublicKey.Equal(leaf.PublicKey) {
		return nil, errors.New("issued certificate is for a different key")
	}
	if !cc.c.now().Before(leaf.NotAfter) {
		return nil, fmt.Errorf("issued certificate expired at %s; check this computer's clock", leaf.NotAfter)
	}
	cert.Leaf = leaf
	return cert, nil
}
