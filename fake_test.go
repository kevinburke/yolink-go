package yolink

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

const (
	testUAID   = "ua_TEST"
	testSecret = "sec_v1_TEST"
)

// fakeCloud is the YoLink HTTP API and, after startBroker, its TLS MQTT broker.

// Like the real broker, it only accepts clients with a certificate its own API

// issued.

type fakeCloud struct {
	t      *testing.T
	http   *httptest.Server
	broker net.Listener
	ca     *x509.Certificate
	caKey  *ecdsa.PrivateKey

	mu         sync.Mutex
	tokens     int // tokens issued
	tokenDown  bool
	certKeys   []any // public key of each certificate issued
	certDown   bool
	certLife   time.Duration
	refuseSubs bool
	userAgent  string // expected on every request
	onToken    func() // if set, runs before a token is issued
	methods    []string
	conns      []net.Conn
	usernames  []string
	subscribed chan string // topic of each subscription granted
}

func newFakeCloud(t *testing.T) *fakeCloud {
	t.Helper()
	f := &fakeCloud{t: t, certLife: certLifetime, userAgent: "yolink-go/" + Version, subscribed: make(chan string, 10)}
	f.http = httptest.NewTLSServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.http.Close)
	return f
}

func (f *fakeCloud) startBroker() {
	f.t.Helper()
	var err error
	f.caKey, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		f.t.Fatal(err)
	}
	f.ca = f.issue(&x509.Certificate{
		Subject:               pkix.Name{CommonName: "test CA"},
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}, f.caKey.Public())
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		f.t.Fatal(err)
	}
	serverCert := f.issue(&x509.Certificate{
		Subject:     pkix.Name{CommonName: "localhost"},
		DNSNames:    []string{"localhost"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, serverKey.Public())
	f.broker, err = tls.Listen("tcp4", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{serverCert.Raw}, PrivateKey: serverKey}},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    f.pool(),
	})
	if err != nil {
		f.t.Fatal(err)
	}
	go func() {
		for {
			conn, err := f.broker.Accept()
			if err != nil {
				return
			}
			go f.serveMQTT(conn)
		}
	}()
	f.t.Cleanup(func() {
		f.broker.Close()
		f.dropConns()
	})
}

func (f *fakeCloud) pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(f.ca)
	return p
}

func (f *fakeCloud) issue(tmpl *x509.Certificate, pub any) *x509.Certificate {
	parent := f.ca
	if parent == nil {
		parent = tmpl
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore = time.Now().Add(-time.Hour)
	tmpl.NotAfter = time.Now().Add(f.certLife)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, f.caKey)
	if err != nil {
		f.t.Error(err)
		return nil
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		f.t.Error(err)
	}
	return cert
}

func (f *fakeCloud) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		f.t.Errorf("%s %s, want POST", r.Method, r.URL.Path)
	}
	if ua := r.UserAgent(); !strings.HasPrefix(ua, f.userAgent+" rest-client/") {
		f.t.Errorf("User-Agent = %q", ua)
	}
	if r.URL.Path == "/open/yolink/token" && f.onToken != nil {
		f.onToken()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.URL.Path == "/open/yolink/token" {
		if got := r.FormValue("grant_type"); got != "client_credentials" {
			f.t.Errorf("grant_type = %q", got)
		}
		if f.tokenDown {
			http.Error(w, "try later", http.StatusBadGateway)
			return
		}
		if r.FormValue("client_id") != testUAID || r.FormValue("client_secret") != testSecret {
			fmt.Fprint(w, `{"state":"error","msg":"Not Support"}`) // what the real one says
			return
		}
		f.tokens++
		fmt.Fprintf(w, `{"access_token":%q,"token_type":"bearer","expires_in":7200}`, f.validToken())
		return
	}
	if r.URL.Path != "/open/yolink/v2/api" {
		f.t.Errorf("request to %s", r.URL.Path)
	}
	var req struct {
		Method       string `json:"method"`
		TargetDevice string `json:"targetDevice"`
		Token        string `json:"token"`
		Params       struct {
			Expire int64  `json:"expire"`
			CSR    string `json:"csr"`
		} `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		f.t.Error(err)
	}
	f.methods = append(f.methods, req.Method)
	if r.Header.Get("Authorization") != "Bearer "+f.validToken() {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprintf(w, `{"code":"010103","method":%q,"desc":"Invalid request: Authorization is invalid!","data":{}}`, req.Method)
		return
	}
	reply := func(data string) {
		fmt.Fprintf(w, `{"code":"000000","method":%q,"desc":"Success","data":%s}`, req.Method, data)
	}
	switch req.Method {
	case "Home.getGeneralInfo":
		reply(`{"id":"home1"}`)
	case "Home.getDeviceList":
		reply(`{"devices":[
			{"deviceId":"hub1","name":"Hub","type":"Hub","modelName":"YS1603-UC","token":"t0"},
			{"deviceId":"th1","name":"Garage freezer","type":"THSensor","modelName":"YS8004-UC","token":"t1"}]}`)
	case "THSensor.getState":
		if req.TargetDevice != "th1" || req.Token != "t1" {
			fmt.Fprint(w, `{"code":"020101","method":"THSensor.getState","desc":"The device does not exist"}`)
			return
		}
		reply(`{"online":true,"reportAt":"2026-12-20T04:05:06.000Z","state":{"state":"normal","battery":4,"temperature":-18.5,"humidity":0}}`)
	case "Home.requestUacCertificate":
		if f.certDown {
			http.Error(w, "try later", http.StatusBadGateway)
			return
		}
		block, _ := pem.Decode([]byte(req.Params.CSR))
		if block == nil {
			f.t.Error("csr is not PEM")
			return
		}
		csr, err := x509.ParseCertificateRequest(block.Bytes)
		if err != nil || csr.CheckSignature() != nil {
			f.t.Errorf("bad csr: %v", err)
			return
		}
		f.certKeys = append(f.certKeys, csr.PublicKey)
		cert := f.issue(&x509.Certificate{
			Subject:     csr.Subject,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}, csr.PublicKey)
		b, _ := json.Marshal(string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})))
		reply(fmt.Sprintf(`{"cert":{"pem":%s},"expires_in":%d}`, b, req.Params.Expire))
	default:
		fmt.Fprintf(w, `{"code":"010203","method":%q,"desc":"Method is not supported"}`, req.Method)
	}
}

// validToken is the only token the cloud currently accepts.

func (f *fakeCloud) validToken() string { return fmt.Sprintf("token-%d", f.tokens) }

func (f *fakeCloud) revokeToken() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokens++
}

func (f *fakeCloud) serveMQTT(conn net.Conn) {
	defer conn.Close()
	for {
		p, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		switch p := p.(type) {
		case *packets.ConnectPacket:
			ack := packets.NewControlPacket(packets.Connack).(*packets.ConnackPacket)
			f.mu.Lock()
			f.usernames = append(f.usernames, p.Username)
			if p.Username != f.validToken() {
				ack.ReturnCode = packets.ErrRefusedNotAuthorised
			}
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			ack.Write(conn)
		case *packets.SubscribePacket:
			ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
			ack.MessageID = p.MessageID
			f.mu.Lock()
			refuse := f.refuseSubs
			f.mu.Unlock()
			if refuse {
				ack.ReturnCodes = []byte{0x80}
				ack.Write(conn)
				continue
			}
			ack.ReturnCodes = []byte{1}
			ack.Write(conn)
			f.subscribed <- p.Topics[0]
		case *packets.PingreqPacket:
			packets.NewControlPacket(packets.Pingresp).Write(conn)
		}
	}
}

// publish sends a report to the most recent connection.

func (f *fakeCloud) publish(topic, payload string) {
	p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	p.TopicName = topic
	p.Payload = []byte(payload)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := p.Write(f.conns[len(f.conns)-1]); err != nil {
		f.t.Error(err)
	}
}

func (f *fakeCloud) dropConns() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		c.Close()
	}
}

func (f *fakeCloud) connect(cfg Config) *Client {
	f.t.Helper()
	cfg.BaseURL = f.http.URL
	cfg.HTTPClient = f.http.Client()
	if f.broker != nil {
		_, port, err := net.SplitHostPort(f.broker.Addr().String())
		if err != nil {
			f.t.Fatal(err)
		}
		cfg.MQTTURL = "ssl://localhost:" + port
	}
	c, err := Connect(f.t.Context(), testUAID, testSecret, &cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	if f.broker != nil {
		c.testRootCAs = f.pool()
	}
	f.t.Cleanup(func() { c.Close() })
	return c
}

// wantSubscription waits for the broker to grant a subscription.

func (f *fakeCloud) wantSubscription() {
	f.t.Helper()
	select {
	case topic := <-f.subscribed:
		if topic != "yl-home/home1/+/report" {
			f.t.Errorf("subscribed to %q", topic)
		}
	case <-time.After(10 * time.Second):
		f.t.Fatal("timed out waiting for a subscription")
	}
}

// syncBuffer is a bytes.Buffer that is safe to log to from other goroutines.

// Neither failure is returned to the caller, so each has to be logged.

// A token YoLink revokes must be replaced at the next connection attempt, not

// when it was due to be refreshed.

// Waiting for another caller's token request must not outlast one's own context.

// YoLink refuses a second certificate request for a UAC that uses a new key, so

// a change to this value would lock out every UAC already in use.

// A dropped connection can be noticed while its subscription is still being

// refused or retried. Whatever the order, the last connection must end up

// subscribed, with connected and disconnected events alternating.

// Following a redirect would send the secret key wherever it points.
