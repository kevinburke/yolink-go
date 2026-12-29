package yolink

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func nextEvent(t *testing.T, ch <-chan Event) Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("event channel closed")
		}
		return ev
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for an event")
	}
	panic("unreachable")
}

func TestSubscribe(t *testing.T) {
	f := newFakeCloud(t)
	f.startBroker()
	c := f.connect(Config{})
	events, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, events); ev.Kind != EventConnected {
		t.Fatalf("first event = %v, want connected", ev.Kind)
	}
	f.wantSubscription()
	report := `{"event":"DoorSensor.Alert","time":1798000000123,"data":{"state":"open"}}`
	f.publish("yl-home/home1/door1/report", report)
	ev := nextEvent(t, events)
	if ev.Kind != EventReport || ev.DeviceID != "door1" || len(ev.Readings) != 1 || !*ev.Readings[0].Open {
		t.Errorf("event = %+v, want door1 open", ev)
	}
	if string(ev.Raw) != report {
		t.Errorf("Raw = %s", ev.Raw)
	}

	// Drop the connection: it must reconnect and subscribe again by itself,
	// without asking for another certificate.
	f.dropConns()
	if ev := nextEvent(t, events); ev.Kind != EventDisconnected {
		t.Fatalf("after a drop: event = %v, want disconnected", ev.Kind)
	}
	if ev := nextEvent(t, events); ev.Kind != EventConnected {
		t.Fatalf("after a drop: event = %v, want connected", ev.Kind)
	}
	f.wantSubscription()
	f.publish("yl-home/home1/door1/report", report)
	if ev := nextEvent(t, events); ev.Kind != EventReport {
		t.Errorf("after reconnecting: event = %v, want a report", ev.Kind)
	}
	f.mu.Lock()
	if len(f.certKeys) != 1 {
		t.Errorf("certificates issued = %d, want 1", len(f.certKeys))
	}
	f.mu.Unlock()

	c.Close()
	for range events { // ends when Close closes the channel
	}
	if _, err := c.Subscribe(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("Subscribe after Close: err = %v, want ErrClosed", err)
	}
	if _, err := c.Devices.List(context.Background()); !errors.Is(err, ErrClosed) {
		t.Errorf("Devices after Close: err = %v, want ErrClosed", err)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func waitForLog(t *testing.T, b *syncBuffer, want string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if strings.Contains(b.String(), want) {
			return
		}
	}
	t.Fatalf("log never contained %q; got:\n%s", want, b.String())
}

func TestSubscribeFailuresAreLogged(t *testing.T) {
	t.Run("refused subscription", func(t *testing.T) {
		f := newFakeCloud(t)
		f.startBroker()
		f.refuseSubs = true
		var log syncBuffer
		c := f.connect(Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
		if _, err := c.Subscribe(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitForLog(t, &log, "broker refused the subscription")
	})
	t.Run("broker down", func(t *testing.T) {
		f := newFakeCloud(t)
		f.startBroker()
		f.broker.Close()
		var log syncBuffer
		c := f.connect(Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
		if _, err := c.Subscribe(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitForLog(t, &log, "mqtt connect failed")
	})
}

func TestReconnectAfterTokenRevoked(t *testing.T) {
	f := newFakeCloud(t)
	f.startBroker()
	var log syncBuffer
	c := f.connect(Config{Logger: slog.New(slog.NewTextHandler(&log, nil))})
	events, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, events); ev.Kind != EventConnected {
		t.Fatalf("event = %v, want connected", ev.Kind)
	}
	f.revokeToken()
	f.dropConns()
	for _, want := range []EventKind{EventDisconnected, EventConnected} {
		if ev := nextEvent(t, events); ev.Kind != want {
			t.Fatalf("event = %v, want %v", ev.Kind, want)
		}
	}
	waitForLog(t, &log, "mqtt connect failed")
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.usernames) != 3 || f.usernames[1] != f.usernames[0] || f.usernames[2] == f.usernames[1] {
		t.Errorf("connected as %q, want the revoked token tried again once", f.usernames)
	}
}

func TestSubscribeContext(t *testing.T) {
	f := newFakeCloud(t)
	f.startBroker()
	c := f.connect(Config{})
	ctx, cancel := context.WithCancel(t.Context())
	short, err := c.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, short); ev.Kind != EventConnected {
		t.Fatalf("event = %v, want connected", ev.Kind)
	}
	// A later subscriber must also learn that reports are flowing.
	long, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, long); ev.Kind != EventConnected {
		t.Fatalf("late subscriber: event = %v, want connected", ev.Kind)
	}
	cancel()
	select {
	case _, ok := <-short:
		if ok {
			t.Error("event after cancel, want a closed channel")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("channel not closed after its context was canceled")
	}
	f.publish("yl-home/home1/th1/report", `{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":3}}`)
	if ev := nextEvent(t, long); ev.Kind != EventReport {
		t.Errorf("other subscriber got %v, want a report", ev.Kind)
	}
	if _, err := c.Subscribe(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Subscribe with a canceled context: err = %v", err)
	}
}

func TestConnectLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var l connectLimiter
		start := time.Now()
		for range maxConnects {
			if err := l.wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("first %d attempts took %s, want no delay", maxConnects, d)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := l.wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("attempt %d with a minute to wait: err = %v", maxConnects+1, err)
		}
		if err := l.wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != connectWindow {
			t.Errorf("attempt %d came after %s, want %s", maxConnects+1, d, connectWindow)
		}
	})
}

func TestReconnectRepeatedly(t *testing.T) {
	f := newFakeCloud(t)
	f.startBroker()
	c := f.connect(Config{Logger: slog.New(slog.DiscardHandler)})
	events, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	want := EventConnected
	next := func() {
		t.Helper()
		if ev := nextEvent(t, events); ev.Kind != want {
			t.Fatalf("event = %v, want %v", ev.Kind, want)
		}
		if want == EventConnected {
			want = EventDisconnected
		} else {
			want = EventConnected
		}
	}
	next()
	for range 3 {
		f.dropConns()
		next()
		next()
	}
	f.publish("yl-home/home1/th1/report", `{"event":"THSensor.Report","time":1798000000123,"data":{"temperature":3}}`)
	if ev := nextEvent(t, events); ev.Kind != EventReport {
		t.Errorf("event = %v, want a report", ev.Kind)
	}
}
