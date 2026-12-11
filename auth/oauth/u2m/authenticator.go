package u2m

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/pkg/browser"

	"github.com/databricks/databricks-sql-go/v2/auth"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth"
	"github.com/databricks/databricks-sql-go/v2/logger"
	"golang.org/x/oauth2"
)

const (
	azureClientId    = "96eecda7-19ea-49cc-abb5-240097d554f5"
	azureRedirectURL = "localhost:8030"

	awsClientId    = "databricks-sql-connector"
	awsRedirectURL = "localhost:8030"

	gcpClientId    = "databricks-sql-connector"
	gcpRedirectURL = "localhost:8030"
)

func NewAuthenticator(hostName string, timeout time.Duration) (auth.Authenticator, error) {

	cloud := oauth.InferCloudFromHost(hostName)

	var clientID, redirectURL string
	switch cloud {
	case oauth.AWS:
		clientID = awsClientId
		redirectURL = awsRedirectURL
	case oauth.Azure:
		clientID = azureClientId
		redirectURL = azureRedirectURL
	case oauth.GCP:
		clientID = gcpClientId
		redirectURL = gcpRedirectURL
	default:
		return nil, errors.New("unhandled cloud type: " + cloud.String())
	}

	// Discovery is deferred to the first Authenticate so that WithHTTPClient can
	// supply the caller's client (custom CA, proxy) before the first request.
	return &u2mAuthenticator{
		clientID:    clientID,
		hostName:    hostName,
		redirectURL: redirectURL,
		timeout:     timeout,
	}, nil
}

type u2mAuthenticator struct {
	clientID    string
	hostName    string
	redirectURL string
	timeout     time.Duration
	// httpClient is the caller-configured client for discovery, the code exchange
	// and refreshes; nil keeps the default client.
	httpClient       *http.Client
	discoveryStarted bool
	// scopes      []string
	tokenSource oauth2.TokenSource
	tsp         *tokenSourceProvider
	mx          sync.Mutex
}

// WithHTTPClient configures a shared authenticator before its first discovery.
// The first client wins; calls while authentication or configuration is active are ignored.
func (c *u2mAuthenticator) WithHTTPClient(client *http.Client) auth.Authenticator {
	if client == nil || !c.mx.TryLock() {
		return c
	}
	defer c.mx.Unlock()
	if c.httpClient == nil && !c.discoveryStarted {
		c.httpClient = client
	}
	return c
}

// newTokenSourceProvider runs OAuth discovery with the authenticator's client.
func (c *u2mAuthenticator) newTokenSourceProvider() (*tokenSourceProvider, error) {
	ctx := context.Background()
	if c.httpClient != nil {
		ctx = context.WithValue(ctx, oauth2.HTTPClient, c.httpClient)
	}
	config, err := GetConfig(ctx, c.hostName, c.clientID, "", c.redirectURL, nil)
	if err != nil {
		return nil, fmt.Errorf("unable to generate oauth2.Config: %w", err)
	}
	return GetTokenSourceProvider(ctx, config, c.timeout)
}

// U2MClientID exposes the cloud-inferred OAuth client id, keeping
// cfg.Authenticator the single source of truth for auth mode. It structurally
// satisfies the U2MCredentialsProvider interface the kernel backend asserts
// (defined in internal/backend/kernel, off the public API).
//
// NOTE: the kernel path asserts this interface only to DETECT that the U2M flow is
// selected; it does NOT forward this cloud-inferred client id. The kernel runs one
// in-house workspace-federated flow on every cloud, so resolveKernelAuth uses the
// fixed built-in databricks-sql-connector client and offline_access + sql scopes
// instead (see resolveKernelAuth's U2M case). On AWS/GCP that equals this value;
// on Azure it deliberately differs.
func (c *u2mAuthenticator) U2MClientID() string { return c.clientID }

// Auth will start the OAuth Authorization Flow to authenticate the cli client
// using the users credentials in the browser. Compatible with SSO.
func (c *u2mAuthenticator) Authenticate(r *http.Request) error {
	c.mx.Lock()
	defer c.mx.Unlock()
	if c.tokenSource != nil {
		token, err := c.tokenSource.Token()
		if err == nil {
			token.SetAuthHeader(r)
			return nil
		} else if !strings.Contains(err.Error(), "invalid_grant") {
			return err
		}

		token.SetAuthHeader(r)
		return nil
	}

	if c.tsp == nil {
		c.discoveryStarted = true
		tsp, err := c.newTokenSourceProvider()
		if err != nil {
			return fmt.Errorf("unable to get token source: %w", err)
		}
		c.tsp = tsp
	}

	tokenSource, err := c.tsp.GetTokenSource()
	if err != nil {
		return fmt.Errorf("unable to get token source: %w", err)
	}
	c.tokenSource = tokenSource

	token, err := tokenSource.Token()
	if err != nil {
		return fmt.Errorf("unable to get token source: %w", err)
	}

	token.SetAuthHeader(r)

	return nil
}

type authResponse struct {
	err     string
	details string
	state   string
	code    string
}

type tokenSourceProvider struct {
	timeout     time.Duration
	state       string
	sigintCh    chan os.Signal
	authDoneCh  chan authResponse
	redirectURL *url.URL
	config      oauth2.Config
	// ctx carries the caller's HTTP client into the code exchange and token refreshes.
	ctx context.Context
}

func (tsp *tokenSourceProvider) GetTokenSource() (oauth2.TokenSource, error) {
	state, err := randString(16)
	if err != nil {
		err = fmt.Errorf("unable to generate random number: %w", err)
		return nil, err
	}

	challenge, challengeMethod, verifier, err := GetAuthCodeOptions()
	if err != nil {
		return nil, err
	}

	loginURL := tsp.config.AuthCodeURL(state, challenge, challengeMethod)
	tsp.state = state

	logger.Info().Msgf("listening on %s://%s/", tsp.redirectURL.Scheme, tsp.redirectURL.Host)
	listener, err := net.Listen("tcp", tsp.redirectURL.Host)
	if err != nil {
		return nil, err
	}
	defer listener.Close() //nolint:errcheck

	srv := &http.Server{
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      30 * time.Second,
	}

	defer srv.Close() //nolint:errcheck

	// Start local server to wait for callback
	go func() {
		err := srv.Serve(listener)

		// in case port is in use
		if err != nil && err != http.ErrServerClosed {
			tsp.authDoneCh <- authResponse{err: err.Error()}
		}
	}()

	fmt.Printf("\nOpen URL in Browser to Continue: %s\n\n", loginURL)
	err = browser.OpenURL(loginURL)
	if err != nil {
		fmt.Println("Unable to open browser automatically. Please open manually: ", loginURL)
	}

	ctx := tsp.ctx
	// Wait for callback to be received, Wait for either the callback to finish, SIGINT to be received or up to 2 minutes
	select {
	case authResponse := <-tsp.authDoneCh:
		if authResponse.err != "" {
			return nil, fmt.Errorf("identity provider error: %s: %s", authResponse.err, authResponse.details)
		}
		token, err := tsp.config.Exchange(ctx, authResponse.code, verifier)
		if err != nil {
			return nil, fmt.Errorf("failed to exchange token: %w", err)
		}

		return tsp.config.TokenSource(ctx, token), nil

	case <-tsp.sigintCh:
		return nil, errors.New("interrupted while waiting for auth callback")

	case <-time.After(tsp.timeout):
		return nil, errors.New("timed out waiting for response from provider")
	}
}

func (tsp *tokenSourceProvider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	resp := authResponse{
		err:     r.URL.Query().Get("error"),
		details: r.URL.Query().Get("error_description"),
		state:   r.URL.Query().Get("state"),
		code:    r.URL.Query().Get("code"),
	}

	// Send the response back to the to cli
	defer func() { tsp.authDoneCh <- resp }()

	// Do some checking of the response here to show more relevant content
	if resp.err != "" {
		logger.Error().Msg(resp.err)
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte(errorHTML("Identity Provider returned an error: " + resp.err))) //nolint:gosec // XSS not a concern for local OAuth callback
		if err != nil {
			logger.Error().Err(err).Msg("unable to write error response")
		}
		return
	}
	if resp.state != tsp.state && r.URL.String() != "/favicon.ico" {
		msg := "Authentication state received did not match original request. Please try to login again."
		logger.Error().Msg(msg)
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte(errorHTML(msg)))
		if err != nil {
			logger.Error().Err(err).Msg("unable to write error response")
		}
		return
	}

	_, err := w.Write([]byte(infoHTML("CLI Login Success", "You may close this window anytime now and go back to terminal")))
	if err != nil {
		logger.Error().Err(err).Msg("unable to write success response")
	}
}

var register sync.Once = sync.Once{}

func GetTokenSourceProvider(ctx context.Context, config oauth2.Config, timeout time.Duration) (*tokenSourceProvider, error) {
	if timeout == 0 {
		timeout = 2 * time.Minute
	}

	// handle ctrl-c while waiting for the callback
	sigintCh := make(chan os.Signal, 1)
	signal.Notify(sigintCh, os.Interrupt)

	// receive auth callback response
	authDoneCh := make(chan authResponse)

	u, _ := url.Parse(config.RedirectURL)
	if u.Path == "" {
		u.Path = "/"
	}

	tsp := &tokenSourceProvider{
		timeout:     timeout,
		sigintCh:    sigintCh,
		authDoneCh:  authDoneCh,
		redirectURL: u,
		config:      config,
		ctx:         ctx,
	}

	f := func() { http.Handle(u.Path, tsp) }
	register.Do(f)

	return tsp, nil
}

func randString(nByte int) (string, error) {
	b := make([]byte, nByte)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
