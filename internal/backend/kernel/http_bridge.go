package kernel

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// it is the pure-Go half of the WithTransport bridge (the kernel's host HTTP
// callback), so its request, response and error-kind rules are unit-tested under
// CGO_ENABLED=0. http_callback.go (tagged) only copies the kernel's request in and
// the result out.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// hostErrorKind mirrors the C ABI's KernelHttpErrorKind (asserted in
// http_callback.go). The kind decides the kernel's retry: connect is retried for
// every request, timeout and other only for idempotent ones, tls and permanent
// never.
type hostErrorKind int32

const (
	hostErrorOther     hostErrorKind = 0
	hostErrorConnect   hostErrorKind = 1
	hostErrorTimeout   hostErrorKind = 2
	hostErrorTLS       hostErrorKind = 3
	hostErrorPermanent hostErrorKind = 4
)

const (
	hostDiagnosticTLS              = "TLS failure"
	hostDiagnosticHostNotFound     = "host not found"
	hostDiagnosticDNS              = "DNS lookup failed"
	hostDiagnosticProxyConnect     = "proxy connection failed"
	hostDiagnosticProxyCredentials = "proxy rejected credentials"
	hostDiagnosticTimeout          = "timeout"
	hostDiagnosticConnect          = "connection failed"
	hostDiagnosticOther            = "request failed"
)

// hostRequest is one kernel HTTP request, copied out of the C ABI.
type hostRequest struct {
	Method  string
	URL     string
	Header  [][2]string
	Body    []byte
	Timeout time.Duration // the kernel's deadline for the whole request
}

// hostResponse is what the bridge hands back to the kernel: a status, headers
// and the whole, decoded body.
type hostResponse struct {
	Status int
	Header [][2]string
	Body   []byte
}

// hostError is a failed request: a kind for the kernel's retry decision and a
// fixed diagnostic that does not expose transport error text.
type hostError struct {
	Kind    hostErrorKind
	Message string
}

// newHostError prefixes a fixed diagnostic with the method and safe request URL.
func newHostError(kind hostErrorKind, req hostRequest, diagnostic string) *hostError {
	return &hostError{Kind: kind, Message: fmt.Sprintf("%s %s: %s", req.Method, redactURL(req.URL), diagnostic)}
}

// maxRedirects is http.Client's default redirect limit.
const maxRedirects = 10

// httpBridge performs kernel HTTP requests with the caller's WithTransport. An
// http.Client over the transport gives the same redirect handling as the Thrift
// path; the kernel's deadline becomes the request context's timeout.
type httpBridge struct {
	transport http.RoundTripper
}

func newHTTPBridge(transport http.RoundTripper) *httpBridge {
	return &httpBridge{transport: transport}
}

// do runs one request. It never panics: a panic in the transport (or in a body
// it returns) is recovered and reported as an error of kind other. Only the
// panic value's type is reported: the value is arbitrary and may hold the
// request URL.
func (b *httpBridge) do(req hostRequest) (resp hostResponse, herr *hostError) {
	var redirected bool
	defer func() {
		if r := recover(); r != nil {
			resp = hostResponse{}
			diagnostic := fmt.Sprintf("the custom HTTP transport panicked (panic value of type %T)", r)
			herr = newHostError(hostErrorOther, req, diagnostic)
		}
	}()
	client := &http.Client{
		Transport: b.transport,
		// http.Client's default policy (at most 10 redirects), plus one refusal:
		// net/http keeps Authorization on a same-host redirect even
		// when it leaves HTTPS, which the kernel's own client never does.
		CheckRedirect: func(next *http.Request, via []*http.Request) error {
			redirected = true
			if len(via) >= maxRedirects {
				return fmt.Errorf("stopped after %d redirects", maxRedirects)
			}
			if via[len(via)-1].URL.Scheme == "https" && next.URL.Scheme != "https" {
				return errors.New("refused a redirect from https to http")
			}
			return nil
		},
	}

	// Kernel cancellation does not cancel an in-flight Go transport call; it keeps
	// running until this request timeout expires, and its result is discarded.
	ctx, cancel := context.Background(), context.CancelFunc(func() {})
	if req.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
	}
	defer cancel()

	// bytes.Reader lets http.NewRequest set ContentLength and GetBody, so a 307/308
	// redirect can resend the body.
	hreq, err := http.NewRequestWithContext(ctx, req.Method, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return hostResponse{}, newHostError(hostErrorOther, req, hostDiagnosticOther)
	}
	for _, h := range req.Header {
		if strings.EqualFold(h[0], "Host") {
			hreq.Host = h[1]
			continue
		}
		hreq.Header.Add(h[0], h[1])
	}

	r, err := client.Do(hreq)
	if err != nil {
		// A redirect means a server already answered the original request.
		return hostResponse{}, transportError(req, err, redirected)
	}
	defer r.Body.Close() //nolint:errcheck // read error is reported below
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return hostResponse{}, transportError(req, err, true)
	}

	// net/http's Transport asks for gzip and decodes it itself when the request
	// carries no Accept-Encoding. A transport that returns a gzip body anyway is
	// decoded here, because the kernel requires a decoded body. Any other
	// encoding is passed through, and the kernel fails the request.
	dropBodyHeaders := false
	if enc := strings.ToLower(strings.TrimSpace(strings.Join(r.Header.Values("Content-Encoding"), ","))); enc == "gzip" || enc == "x-gzip" {
		// An empty body (a 204, or Content-Length: 0) has nothing to decode.
		if len(body) > 0 {
			decoded, derr := gunzip(body)
			if derr != nil {
				return hostResponse{}, newHostError(hostErrorOther, req, hostDiagnosticOther)
			}
			body = decoded
		}
		dropBodyHeaders = true
	}

	resp = hostResponse{Status: r.StatusCode, Body: body}
	for name, values := range r.Header {
		bodyHeader := strings.EqualFold(name, "Content-Encoding") || strings.EqualFold(name, "Content-Length")
		for _, value := range values {
			// The decoded body makes a valid Content-Encoding or Content-Length
			// obsolete. A malformed one is kept, so the kernel validates it and
			// fails the response as invalid, as it does for any other header.
			if dropBodyHeaders && bodyHeader && validHeaderValue(value) {
				continue
			}
			resp.Header = append(resp.Header, [2]string{cHeaderString(name), cHeaderString(value)})
		}
	}
	return resp, nil
}

// validHeaderValue reports whether the kernel accepts value as a header value
// (the http crate's rule: no control character other than tab, no DEL).
func validHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		if c := value[i]; (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

// cHeaderString prepares a response header name or value for the C ABI, which
// takes NUL-terminated strings: a NUL would silently truncate the header.
// net/http never parses one; only a custom transport can return it. Each NUL
// becomes DEL (0x7F), which the kernel's header validation also rejects, so the
// kernel fails the request as an invalid response without a retry, as its
// callback contract does for NUL.
func cHeaderString(s string) string {
	return strings.ReplaceAll(s, "\x00", "\x7f")
}

func gunzip(body []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer zr.Close() //nolint:errcheck // read error is returned
	return io.ReadAll(zr)
}

// transportError maps a transport or body-read failure to a kernel error kind.
// TLS failures are checked first (never retried), then failures another attempt
// cannot fix (a host name that does not exist, a proxy that rejects the
// credentials: never retried, as in the kernel's own client), then connection
// setup (dial, DNS, proxy connect: retried for every request, like the kernel's
// own connect errors, even when the dial timed out), then timeouts.
//
// sent reports that a server may already have received the original request: a
// redirect hop answered it, or its response body was being read. Connect means
// "never reached a server", which the kernel retries even for a non-idempotent
// ExecuteStatement, so a connection failure after that point is reported as
// other (retried for idempotent requests only).
func transportError(req hostRequest, err error, sent bool) *hostError {
	kind := transportErrorKind(err)
	if sent && kind == hostErrorConnect {
		kind = hostErrorOther
	}
	return newHostError(kind, req, transportErrorMessage(err))
}

// transportErrorMessage keeps useful error categories without exposing arbitrary
// text supplied by a transport, which may include credentials or signed URLs.
func transportErrorMessage(err error) string {
	switch {
	case transportErrorKind(err) == hostErrorTLS:
		return hostDiagnosticTLS
	case proxyAuthRejected(err):
		return hostDiagnosticProxyCredentials
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		if dnsErr.IsNotFound {
			return hostDiagnosticHostNotFound
		}
		return hostDiagnosticDNS
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "proxyconnect" {
		return hostDiagnosticProxyConnect
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
		return hostDiagnosticTimeout
	}
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return hostDiagnosticConnect
	}
	return hostDiagnosticOther
}

func transportErrorKind(err error) hostErrorKind {
	var (
		verifyErr    *tls.CertificateVerificationError
		unknownAuth  x509.UnknownAuthorityError
		hostnameErr  x509.HostnameError
		invalidCert  x509.CertificateInvalidError
		recordErr    tls.RecordHeaderError
		alertErr     tls.AlertError
		echRejectErr *tls.ECHRejectionError
		dnsErr       *net.DNSError
		opErr        *net.OpError
		netErr       net.Error
	)
	switch {
	case errors.As(err, &verifyErr), errors.As(err, &unknownAuth), errors.As(err, &hostnameErr),
		errors.As(err, &invalidCert), errors.As(err, &recordErr), errors.As(err, &alertErr),
		errors.As(err, &echRejectErr), peerTLSAlert(err):
		return hostErrorTLS
	case errors.As(err, &dnsErr) && dnsErr.IsNotFound, proxyAuthRejected(err):
		return hostErrorPermanent
	case errors.As(err, &dnsErr), errors.As(err, &opErr) && (opErr.Op == "dial" || opErr.Op == "proxyconnect"):
		return hostErrorConnect
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return hostErrorTimeout
	default:
		return hostErrorOther
	}
}

// proxyAuthRejected reports whether a proxy answered the CONNECT for an HTTPS
// destination with 407. net/http returns that as a "proxyconnect" net.OpError
// whose cause is the response's status text.
func proxyAuthRejected(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "proxyconnect" && opErr.Err != nil &&
		strings.Contains(opErr.Err.Error(), http.StatusText(http.StatusProxyAuthRequired))
}

// peerTLSAlert reports whether err is a TLS alert the server sent, for example
// a server that requires a client certificate rejecting a connection without
// one. crypto/tls returns it as a net.OpError with Op "remote error" around its
// unexported alert type; tls.AlertError is only used for QUIC. Ordinary socket
// errors have other Ops, so they keep their own kinds.
func peerTLSAlert(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "remote error" && fmt.Sprintf("%T", opErr.Err) == "tls.alert"
}

// redactURL keeps the scheme, host and path of a request URL for error text and
// drops the query and fragment.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid URL>"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}
