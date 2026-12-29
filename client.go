package yolink

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/kevinburke/rest/v2/restclient"
)

// Errors returned by Client methods.
var (
	// ErrInvalidCredentials is returned when YoLink refuses the UAID and
	// secret key.
	ErrInvalidCredentials = errors.New("yolink: invalid credentials")
	// ErrClosed is returned by calls made after Close.
	ErrClosed = errors.New("yolink: client closed")
)

const (
	// DefaultBaseURL is the US API. Devices sold for the EU (model names
	// ending in -EC) live on https://api-eu.yosmart.com, which this package
	// has not been tested with.
	DefaultBaseURL = "https://api.yosmart.com"

	// DefaultMQTTURL is the broker's TLS port. It is the same server as
	// mqtt.api.yosmart.com, the name in YoLink's documentation, but its
	// certificate is only valid for this one.
	//
	// The better-known port, 8003, is plaintext. The access token is the MQTT
	// username, and it can control every device on the account, so connecting
	// there sends a working credential across the internet in the clear.
	DefaultMQTTURL = "ssl://api.yosmart.com:8883"

	defaultHTTPTimeout = 15 * time.Second
	defaultUserAgent   = "yolink-go/" + Version

	apiPath   = "/open/yolink/v2/api"
	tokenPath = "/open/yolink/token"
)

// Config changes how a Client connects. The zero value of each field selects its
// default.
type Config struct {
	// UserAgent identifies your program in the User-Agent header of HTTP
	// requests. Defaults to this package's name and version.
	UserAgent string
	// HTTPTimeout bounds each HTTP request. Defaults to 15s. It has no effect
	// on requests from an HTTPClient you supply, which keeps its own timeout,
	// except to bound getting a token for an MQTT connection.
	HTTPTimeout time.Duration
	// Logger receives reconnects and background errors. Defaults to
	// slog.Default().
	Logger *slog.Logger
	// HTTPClient sends the HTTP requests. Defaults to a new client. Redirects are
	// refused either way, since following one could send the secret key elsewhere.
	HTTPClient *http.Client
	// BaseURL is the HTTP API. Defaults to DefaultBaseURL. It must be https:
	// requests carry the secret key.
	BaseURL string
	// MQTTURL is the broker. Defaults to DefaultMQTTURL. It must use TLS, as
	// ssl://, tls:// or mqtts://: the username is an access token.
	MQTTURL string
}

// Client is a long-lived authenticated YoLink session. It is safe for
// concurrent use.
type Client struct {
	// Devices lists the account's devices and reads their state.
	Devices *DeviceService

	cfg    Config
	uaid   string
	secret string
	homeID string
	api    *restclient.Client
	form   *restclient.Client
	logger *slog.Logger
	now    func() time.Time

	testRootCAs *x509.CertPool // trusts a test broker; nil for the system roots

	// ctx is canceled by Close, which ends background work.
	ctx    context.Context
	cancel context.CancelFunc

	tokenFetch chan struct{} // holds one value while a token is being fetched

	tokenMu   sync.Mutex
	token     string
	refreshAt time.Time
	expiresAt time.Time
	mqttToken string // the token the last MQTT connection attempt used

	sessionMu sync.Mutex // held by the onConnect call handling a connection

	mu        sync.Mutex
	closed    bool
	mqtt      mqtt.Client
	conn      *brokerConn // the newest connection
	connected bool        // subscribed to reports
	// subscribers maps each Subscribe channel to a function that detaches it
	// from its context.
	subscribers map[chan Event]func() bool
}

// Connect checks the credentials and looks up the account's home. uaid and
// secretKey are the two halves of a User Access Credential.
//
// ctx bounds setup only. Once Connect returns, the Client is independent of
// ctx; to bound its lifetime, defer Close.
func Connect(ctx context.Context, uaid, secretKey string, cfg *Config) (*Client, error) {
	if cfg == nil {
		cfg = &Config{}
	}
	c := &Client{
		cfg:         *cfg,
		uaid:        uaid,
		secret:      secretKey,
		logger:      cfg.Logger,
		now:         time.Now,
		tokenFetch:  make(chan struct{}, 1),
		subscribers: make(map[chan Event]func() bool),
	}
	c.Devices = &DeviceService{client: c}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	if c.cfg.BaseURL == "" {
		c.cfg.BaseURL = DefaultBaseURL
	}
	if c.cfg.MQTTURL == "" {
		c.cfg.MQTTURL = DefaultMQTTURL
	}
	if c.cfg.HTTPTimeout == 0 {
		c.cfg.HTTPTimeout = defaultHTTPTimeout
	}
	if err := checkURL(c.cfg.BaseURL, "https"); err != nil {
		return nil, fmt.Errorf("yolink: BaseURL: %w", err)
	}
	if err := checkURL(c.cfg.MQTTURL, "ssl", "tls", "mqtts"); err != nil {
		return nil, fmt.Errorf("yolink: MQTTURL: %w", err)
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: c.cfg.HTTPTimeout, Transport: restclient.DefaultTransport}
	}
	noRedirects := *hc
	noRedirects.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("unexpected redirect")
	}
	hc = &noRedirects
	base := strings.TrimSuffix(c.cfg.BaseURL, "/")
	c.api = &restclient.Client{Client: hc, Base: base, UploadType: restclient.JSON, ErrorParser: parseError}
	c.form = &restclient.Client{Client: hc, Base: base, UploadType: restclient.FormURLEncoded, ErrorParser: parseError}
	c.ctx, c.cancel = context.WithCancel(context.Background())

	var home struct {
		ID string `json:"id"`
	}
	err := c.call(ctx, request{Method: "Home.getGeneralInfo"}, &home)
	if err == nil && home.ID == "" {
		err = errors.New("yolink: Home.getGeneralInfo: response has no home ID")
	}
	if err != nil {
		c.cancel()
		return nil, err
	}
	c.homeID = home.ID
	return c, nil
}

// checkURL returns an error unless raw has a host and one of the schemes, all of
// which are encrypted. The error leaves out raw, which could hold a password.
func checkURL(raw string, schemes ...string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("not a valid URL")
	}
	if !slices.Contains(schemes, u.Scheme) || u.Hostname() == "" {
		return fmt.Errorf("want a URL starting with %s://", strings.Join(schemes, ":// or "))
	}
	return nil
}

// Close ends the MQTT session and closes the Subscribe channels. Calling it
// again does nothing.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	mc := c.mqtt
	c.mqtt = nil
	for ch, detach := range c.subscribers {
		detach()
		close(ch)
	}
	clear(c.subscribers)
	c.mu.Unlock()

	c.cancel()
	if mc != nil {
		mc.Disconnect(250)
	}
	return nil
}

// String identifies c without the credentials it holds.
func (c *Client) String() string { return "yolink.Client for home " + c.homeID }

// HomeID returns the ID of the account's home.
func (c *Client) HomeID() string { return c.homeID }

// Error is a request the YoLink API refused.
type Error struct {
	Method      string // API method, e.g. "Home.getDeviceList"
	Code        string // e.g. "010301"
	Description string // e.g. "Access denied due to limits reached, Please retry later"
	StatusCode  int    // HTTP status, which is 200 for many refusals
}

func (e *Error) Error() string {
	if e.Description == "" {
		return fmt.Sprintf("yolink: %s: refused with code %s", e.Method, e.Code)
	}
	return fmt.Sprintf("yolink: %s: %s (code %s)", e.Method, e.Description, e.Code)
}

// API result codes, from https://doc.yosmart.com/docs/protocol/Code.
const (
	codeSuccess      = "000000"
	codeInvalidAuth  = "010103"
	codeTokenExpired = "010104"
)

// response is the envelope around every API response.
type response struct {
	Code   string          `json:"code"`
	Method string          `json:"method"`
	Desc   string          `json:"desc"`
	Data   json.RawMessage `json:"data"`
}

// parseError turns a 4xx or 5xx response into an error. An API method that is
// refused has the usual envelope as its body.
func parseError(resp *http.Response) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return fmt.Errorf("HTTP %s: read body: %w", resp.Status, err)
	}
	var r response
	if err := json.Unmarshal(body, &r); err == nil && r.Code != "" {
		return &Error{Method: r.Method, Code: r.Code, Description: r.Desc, StatusCode: resp.StatusCode}
	}
	return fmt.Errorf("HTTP %s: %s", resp.Status, bytes.TrimSpace(body))
}

// accessToken returns a current access token, fetching one if needed. It is the
// bearer token for the HTTP API and the MQTT username.
func (c *Client) accessToken(ctx context.Context) (string, error) {
	token, refreshErr, err := c.currentToken(ctx)
	if refreshErr != nil {
		c.logger.Warn("yolink: token refresh failed; using the current token", "err", refreshErr)
	}
	return token, err
}

// currentToken does the work of accessToken. If a refresh failed but the token
// it was to replace still works, it returns that token and refreshErr.
func (c *Client) currentToken(ctx context.Context) (token string, refreshErr, err error) {
	// One caller fetches while the rest wait, each for only as long as its own
	// context allows.
	select {
	case c.tokenFetch <- struct{}{}:
		defer func() { <-c.tokenFetch }()
	case <-ctx.Done():
		return "", nil, fmt.Errorf("yolink: get access token: %w", ctx.Err())
	}
	start := c.now()
	c.tokenMu.Lock()
	token, fresh := c.token, start.Before(c.refreshAt)
	c.tokenMu.Unlock()
	if token != "" && fresh {
		return token, nil, nil
	}
	token, lifetime, err := c.fetchToken(ctx)
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if err != nil {
		// Refreshing at half the token's life leaves time to retry while the
		// old one still works, unless it was dropped meanwhile.
		if c.token != "" && c.now().Before(c.expiresAt) && !errors.Is(err, ErrInvalidCredentials) {
			return c.token, err, nil
		}
		return "", nil, err
	}
	c.token = token
	c.refreshAt = start.Add(lifetime / 2)
	c.expiresAt = start.Add(lifetime)
	return token, nil, nil
}

// dropToken forgets token after YoLink refused it, so the next call fetches a
// new one instead of failing until the refused token's stated expiry.
func (c *Client) dropToken(token string) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if c.token == token {
		c.token = ""
	}
}

func (c *Client) fetchToken(ctx context.Context) (string, time.Duration, error) {
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {c.uaid},
		"client_secret": {c.secret},
	}
	req, err := c.form.NewRequestWithContext(ctx, http.MethodPost, tokenPath, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	c.setUserAgent(req)
	var tok struct {
		AccessToken string  `json:"access_token"`
		ExpiresIn   float64 `json:"expires_in"` // seconds
		// Refused credentials come back as HTTP 200 with state "error".
		State string `json:"state"`
		Msg   string `json:"msg"`
	}
	if err := c.form.Do(req, &tok); err != nil {
		return "", 0, fmt.Errorf("yolink: get access token: %w", err)
	}
	if tok.State == "error" {
		return "", 0, fmt.Errorf("%w: %s", ErrInvalidCredentials, tok.Msg)
	}
	if tok.AccessToken == "" || tok.ExpiresIn <= 0 {
		return "", 0, errors.New("yolink: get access token: response has no usable token")
	}
	return tok.AccessToken, time.Duration(tok.ExpiresIn * float64(time.Second)), nil
}

func (c *Client) setUserAgent(req *http.Request) {
	ua := c.cfg.UserAgent
	if ua == "" {
		ua = defaultUserAgent
	}
	req.Header.Set("User-Agent", ua+" "+req.Header.Get("User-Agent"))
}

// request is the body of every API call.
type request struct {
	Method       string `json:"method"`
	Time         int64  `json:"time"` // unix milliseconds
	TargetDevice string `json:"targetDevice,omitempty"`
	Token        string `json:"token,omitempty"` // the device's own token
	Params       any    `json:"params,omitempty"`
}

// call sends one API request and decodes the response's data into v.
func (c *Client) call(ctx context.Context, r request, v any) error {
	if c.ctx.Err() != nil {
		return ErrClosed
	}
	token, err := c.accessToken(ctx)
	if err != nil {
		return err
	}
	r.Time = c.now().UnixMilli()
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	req, err := c.api.NewRequestWithContext(ctx, http.MethodPost, apiPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	c.setUserAgent(req)
	req.Header.Set("Authorization", "Bearer "+token)
	var resp response
	err = c.api.Do(req, &resp)
	if err == nil && resp.Code == "" {
		err = errors.New("response has no result code")
	}
	if err == nil && resp.Code != codeSuccess {
		err = &Error{Method: r.Method, Code: resp.Code, Description: resp.Desc, StatusCode: http.StatusOK}
	}
	if apiErr, ok := errors.AsType[*Error](err); ok {
		if apiErr.Code == codeInvalidAuth || apiErr.Code == codeTokenExpired {
			c.dropToken(token)
		}
		return err
	}
	if err != nil {
		return fmt.Errorf("yolink: %s: %w", r.Method, err)
	}
	if err := json.Unmarshal(resp.Data, v); err != nil {
		return fmt.Errorf("yolink: %s: decode data: %w", r.Method, err)
	}
	return nil
}
