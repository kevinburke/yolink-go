package yolink

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

const (
	defaultSubscriberCap = 256
	dialTimeout          = 30 * time.Second
	maxReconnectDelay    = 2 * time.Minute
	subscribeTimeout     = 30 * time.Second
	connectRetryDelay    = time.Minute

	// The broker allows a credential 10 new connections in 5 minutes.
	maxConnects   = 10
	connectWindow = 5 * time.Minute
)

// EventKind says what an Event is about.
type EventKind string

const (
	// EventReport is a report from a sensor.
	EventReport EventKind = "report"
	// EventConnected means reports are being delivered. It follows every
	// connection to the broker, including reconnects, and is the first event for
	// a subscriber that arrives while connected. Reports sent while disconnected
	// are not delivered later; Devices.GetState gets each sensor's latest, but
	// not what it reported in between.
	EventConnected EventKind = "connected"
	// EventDisconnected follows an EventConnected when the session drops. It
	// reconnects on its own unless Close was called.
	EventDisconnected EventKind = "disconnected"
)

// Event is delivered on the channels returned by Subscribe. Every channel gets
// the same Readings and Raw, so do not modify them.
type Event struct {
	At   time.Time // when this process received it
	Kind EventKind

	// DeviceID, Readings and Raw are set for EventReport. Readings is oldest
	// first and usually holds one. It is empty for a report with nothing this
	// package reads: another type of device, a change of settings, or a sensor
	// fault (logged).
	DeviceID string
	Readings []Reading
	Raw      []byte // the undecoded JSON
}

// Subscribe returns a channel of sensor reports and connection changes, which is
// closed when ctx is done or the Client is closed. The first call opens the MQTT
// session, in the background. A broker that cannot be reached is logged and
// retried, not returned as an error; EventConnected shows that it worked.
//
// The channel is buffered. If a consumer falls behind, new events of any kind are
// dropped (logged). The session stays open until Close, with or without subscribers.
func (c *Client) Subscribe(ctx context.Context) (<-chan Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if c.mqtt == nil {
		mc, err := c.newMQTT()
		if err != nil {
			return nil, err
		}
		c.mqtt = mc
		mc.Connect() // retries on its own; onConnectionChange logs failures
	}
	ch := make(chan Event, defaultSubscriberCap)
	if c.connected {
		ch <- Event{Kind: EventConnected, At: c.now()}
	}
	c.subscribers[ch] = context.AfterFunc(ctx, func() { c.unsubscribe(ch) })
	return ch, nil
}

func (c *Client) unsubscribe(ch chan Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.subscribers[ch]; ok { // not already closed by Close
		delete(c.subscribers, ch)
		close(ch)
	}
}

func (c *Client) broadcast(ev Event) {
	dropped := 0
	c.mu.Lock()
	switch ev.Kind {
	case EventConnected:
		c.connected = true
	case EventDisconnected:
		c.connected = false
	}
	for ch := range c.subscribers {
		select {
		case ch <- ev:
		default:
			dropped++
		}
	}
	c.mu.Unlock()
	// Log without the lock, in case the caller's handler uses the Client.
	if dropped > 0 {
		c.logger.Warn("yolink: subscriber buffer full; dropped event", "subscribers", dropped, "kind", ev.Kind, "device_id", ev.DeviceID)
	}
}

// connectLimiter spaces out connection attempts. It is not safe for concurrent
// use.
type connectLimiter struct {
	recent []time.Time // the last maxConnects attempts, oldest first
}

// wait returns once another attempt is within the broker's limit, or with an
// error if ctx is done first.
func (l *connectLimiter) wait(ctx context.Context) error {
	if len(l.recent) == maxConnects {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(l.recent[0].Add(connectWindow))):
		}
		l.recent = l.recent[1:]
	}
	l.recent = append(l.recent, time.Now())
	return nil
}

// brokerConn is a connection that says when it has been closed.
type brokerConn struct {
	net.Conn
	closeOnce sync.Once
	closed    chan struct{}
	handled   atomic.Bool // an onConnect call has taken it
}

func (b *brokerConn) Close() error {
	b.closeOnce.Do(func() { close(b.closed) })
	return b.Conn.Close()
}

// brokerAddr returns the host:port of a broker URL, which checkURL has accepted.
func brokerAddr(u *url.URL) string {
	return net.JoinHostPort(u.Hostname(), cmp.Or(u.Port(), "8883"))
}

func (c *Client) newMQTT() (mqtt.Client, error) {
	u, err := url.Parse(c.cfg.MQTTURL)
	if err != nil {
		return nil, fmt.Errorf("yolink: parse MQTT URL: %w", err)
	}
	certs, err := newClientCerts(c)
	if err != nil {
		return nil, err
	}
	dialer := &tls.Dialer{Config: &tls.Config{
		ServerName:           u.Hostname(),
		RootCAs:              c.testRootCAs,
		GetClientCertificate: certs.forHandshake,
	}}
	var limiter connectLimiter
	open := func(*url.URL, mqtt.ClientOptions) (net.Conn, error) {
		if err := limiter.wait(c.ctx); err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(c.ctx, dialTimeout)
		defer cancel()
		conn, err := dialer.DialContext(ctx, "tcp", brokerAddr(u))
		if err != nil {
			return nil, err
		}
		bc := &brokerConn{Conn: conn, closed: make(chan struct{})}
		c.mu.Lock()
		c.conn = bc
		c.mu.Unlock()
		return bc, nil
	}
	opts := mqtt.NewClientOptions().
		AddBroker(c.cfg.MQTTURL).
		SetClientID("yolink-go-" + rand.Text()).
		// Otherwise paho tries again with MQTT 3.1 whenever it is refused.
		SetProtocolVersion(4).
		SetCustomOpenConnectionFn(open).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(maxReconnectDelay).
		SetConnectRetry(true).
		SetConnectRetryInterval(connectRetryDelay).
		SetCredentialsProvider(func() (string, string) {
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.HTTPTimeout)
			defer cancel()
			token, err := c.accessToken(ctx)
			if err != nil {
				c.logger.Error("yolink: no access token for mqtt; the broker will refuse the connection", "err", err)
			}
			c.tokenMu.Lock()
			c.mqttToken = token
			c.tokenMu.Unlock()
			return token, ""
		}).
		SetOnConnectHandler(c.onConnect).
		SetConnectionNotificationHandler(c.onConnectionChange)
	return mqtt.NewClient(opts), nil
}

// onConnectionChange logs failures, and replaces a token the broker refused.
func (c *Client) onConnectionChange(_ mqtt.Client, n mqtt.ConnectionNotification) {
	switch n := n.(type) {
	case mqtt.ConnectionNotificationFailed:
		if c.ctx.Err() != nil {
			return // Close was called
		}
		c.logger.Error("yolink: mqtt connect failed; will retry", "err", n.Reason)
		if errors.Is(n.Reason, packets.ErrorRefusedNotAuthorised) || errors.Is(n.Reason, packets.ErrorRefusedBadUsernameOrPassword) {
			c.tokenMu.Lock()
			refused := c.mqttToken
			c.tokenMu.Unlock()
			c.dropToken(refused)
		}
	case mqtt.ConnectionNotificationLost:
		c.logger.Warn("yolink: mqtt disconnected", "err", n.Reason)
	}
}

// onConnect subscribes to the home's reports and stays until the connection
// closes. paho calls it in a new goroutine for each connection, which can start
// late, so the calls take turns and each connection is handled once.
func (c *Client) onConnect(mc mqtt.Client) {
	c.sessionMu.Lock()
	defer c.sessionMu.Unlock()
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn.handled.Swap(true) {
		return
	}
	// A connection with no subscription looks healthy and delivers nothing, so
	// keep trying.
	topic := "yl-home/" + c.homeID + "/+/report"
	for {
		err := c.subscribeTopic(mc, conn, topic)
		if err == nil {
			break
		}
		select {
		case <-conn.closed:
			return
		default:
		}
		c.logger.Error("yolink: mqtt subscribe failed", "retry_after", connectRetryDelay, "err", err)
		select {
		case <-conn.closed:
			return
		case <-time.After(connectRetryDelay):
		}
	}
	c.logger.Info("yolink: mqtt connected and subscribed")
	c.broadcast(Event{Kind: EventConnected, At: c.now()})
	<-conn.closed
	c.broadcast(Event{Kind: EventDisconnected, At: c.now()})
}

func (c *Client) subscribeTopic(mc mqtt.Client, conn *brokerConn, topic string) error {
	tok := mc.Subscribe(topic, 1, c.onMessage)
	select {
	case <-tok.Done():
	case <-conn.closed:
		return errors.New("connection closed")
	case <-time.After(subscribeTimeout):
		// paho cannot give up on one request, only on the whole connection.
		c.logger.Error("yolink: mqtt broker did not answer a subscription; reconnecting")
		conn.Close()
		return errors.New("no answer")
	}
	if err := tok.Error(); err != nil {
		return err
	}
	// paho does not treat a refused subscription as an error.
	st, ok := tok.(*mqtt.SubscribeToken)
	if !ok {
		return fmt.Errorf("unexpected token type %T", tok)
	}
	if code, ok := st.Result()[topic]; !ok || code > 2 {
		return fmt.Errorf("broker refused the subscription (code %#x)", code)
	}
	return nil
}

func (c *Client) onMessage(_ mqtt.Client, msg mqtt.Message) {
	id, ok := parseTopic(msg.Topic())
	if !ok {
		c.logger.Warn("yolink: unexpected mqtt topic", "topic", msg.Topic())
		return
	}
	readings, err := parseReport(msg.Payload())
	if err != nil {
		c.logger.Error("yolink: could not read mqtt report", "device_id", id, "err", err)
	}
	c.broadcast(Event{Kind: EventReport, At: c.now(), DeviceID: id, Readings: readings, Raw: msg.Payload()})
}
