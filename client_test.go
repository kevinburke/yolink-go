package yolink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConnectInvalidCredentials(t *testing.T) {
	f := newFakeCloud(t)
	_, err := Connect(context.Background(), testUAID, "wrong-secret", &Config{BaseURL: f.http.URL, HTTPClient: f.http.Client()})
	if !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("err = %v, want ErrInvalidCredentials", err)
	}
	if strings.Contains(err.Error(), "wrong-secret") {
		t.Errorf("error includes the secret: %v", err)
	}
}

func TestDevicesAndState(t *testing.T) {
	f := newFakeCloud(t)
	c := f.connect(Config{})
	ctx := context.Background()
	devices, err := c.Devices.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(devices) != 2 || devices[0].Supported() || !devices[1].Supported() {
		t.Fatalf("devices = %+v, want an unsupported hub and a supported sensor", devices)
	}
	st, err := c.Devices.GetState(ctx, devices[1])
	if err != nil {
		t.Fatal(err)
	}
	if got := st.Reading.String(); got != "-18.5°C" || !st.Online {
		t.Errorf("state = %q online=%v", got, st.Online)
	}
	if want := time.Date(2026, 12, 20, 4, 5, 6, 0, time.UTC); !st.Reading.Time.Equal(want) {
		t.Errorf("Time = %v, want the report time %v", st.Reading.Time, want)
	}
	if _, err := c.Devices.GetState(ctx, devices[0]); err == nil {
		t.Error("State of a hub: err = nil")
	}
	_, err = c.Devices.GetState(ctx, Device{ID: "gone", Type: DeviceTypeTHSensor, token: "t1"})
	if apiErr, ok := errors.AsType[*Error](err); !ok || apiErr.Code != "020101" || apiErr.StatusCode != http.StatusOK {
		t.Errorf("State of an unknown device: err = %v, want code 020101", err)
	}
}

func TestTokenLifecycle(t *testing.T) {
	f := newFakeCloud(t)
	c := f.connect(Config{})
	ctx := context.Background()
	issued := func() int { f.mu.Lock(); defer f.mu.Unlock(); return f.tokens }
	if _, err := c.Devices.List(ctx); err != nil || issued() != 1 {
		t.Fatalf("err = %v, tokens issued = %d; want the first token reused", err, issued())
	}

	// Past half its life the token is refreshed. If that fails it still works.
	now := time.Now()
	c.now = func() time.Time { return now.Add(90 * time.Minute) }
	f.mu.Lock()
	f.tokenDown = true
	f.mu.Unlock()
	if _, err := c.Devices.List(ctx); err != nil {
		t.Fatalf("token endpoint down, token still valid: %v", err)
	}
	c.now = func() time.Time { return now.Add(3 * time.Hour) }
	if _, err := c.Devices.List(ctx); err == nil {
		t.Fatal("token endpoint down, token expired: err = nil")
	}
	f.mu.Lock()
	f.tokenDown = false
	f.mu.Unlock()
	if _, err := c.Devices.List(ctx); err != nil || issued() != 2 {
		t.Fatalf("err = %v, tokens issued = %d, want 2", err, issued())
	}

	// A token the API stops accepting fails one call, not every call until it
	// was due to expire.
	f.revokeToken()
	if _, err := c.Devices.List(ctx); err == nil {
		t.Fatal("revoked token: err = nil")
	}
	if _, err := c.Devices.List(ctx); err != nil {
		t.Fatalf("after a revoked token: %v", err)
	}
}

func TestTokenWaitHonorsContext(t *testing.T) {
	f := newFakeCloud(t)
	c := f.connect(Config{})
	c.dropToken("token-1")
	started, release := make(chan struct{}), make(chan struct{})
	f.onToken = func() { close(started); <-release }
	defer time.AfterFunc(10*time.Second, func() { panic("timed out") }).Stop()
	first := make(chan error, 1)
	go func() {
		_, err := c.Devices.List(context.Background())
		first <- err
	}()
	<-started
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Devices.List(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Errorf("first caller: %v", err)
	}
}

func TestConnectRequiresEncryption(t *testing.T) {
	for _, cfg := range []Config{
		{BaseURL: "http://api.yosmart.com"},
		{BaseURL: "api.yosmart.com"},
		{MQTTURL: "tcp://api.yosmart.com:8003"},
		{MQTTURL: "mqtt://api.yosmart.com:8003"},
		{MQTTURL: "api.yosmart.com:8883"},
		{MQTTURL: "ssl://:8883"},
	} {
		_, err := Connect(t.Context(), testUAID, testSecret, &cfg)
		if err == nil || !strings.Contains(err.Error(), "want a URL starting with") {
			t.Errorf("BaseURL %q, MQTTURL %q: err = %v", cfg.BaseURL, cfg.MQTTURL, err)
		}
	}
}

func TestRedirectIsRefused(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("followed a redirect")
	}))
	defer target.Close()
	srv := httptest.NewTLSServer(http.RedirectHandler(target.URL, http.StatusTemporaryRedirect))
	defer srv.Close()
	_, err := Connect(t.Context(), testUAID, testSecret, &Config{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err == nil || !strings.Contains(err.Error(), "unexpected redirect") {
		t.Errorf("err = %v, want one about the redirect", err)
	}
}

func TestCustomUserAgent(t *testing.T) {
	f := newFakeCloud(t)
	f.userAgent = "my-app/1.0"
	f.connect(Config{UserAgent: "my-app/1.0"})
}

func TestFormattingHidesCredentials(t *testing.T) {
	f := newFakeCloud(t)
	c := f.connect(Config{})
	devices, err := c.Devices.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(devices)
	if err != nil {
		t.Fatal(err)
	}
	out := fmt.Sprintf("%v %+v %+v %s", c, c, devices, b)
	for _, secret := range []string{testSecret, "token-1", "t0", "t1"} {
		if strings.Contains(out, secret) {
			t.Errorf("output contains %q: %s", secret, out)
		}
	}
	if _, err := c.Devices.GetState(t.Context(), Device{ID: "th1", Type: DeviceTypeTHSensor}); err == nil || !strings.Contains(err.Error(), "Devices.List") {
		t.Errorf("GetState without a token: err = %v", err)
	}
}
