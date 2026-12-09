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
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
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
// message without the URL's query string (a presigned CloudFetch URL's query is
// a credential). Build it with newHostError, which sanitizes the message.
type hostError struct {
	Kind    hostErrorKind
	Message string
}

// newHostError formats a failure of req. The caller decides the kind before any
// text is formatted; the whole message is then sanitized, because it crosses
// the C ABI and the kernel logs it and returns it to the application. hops are
// the redirect targets the request reached: their query values are as secret as
// the original URL's (a redirect can lead to a presigned URL). The request's
// credentials (auth headers, OAuth form values) are removed too, in case the
// transport's error repeats them.
func newHostError(kind hostErrorKind, req hostRequest, hops []string, format string, args ...any) *hostError {
	message := fmt.Sprintf("%s %s: ", req.Method, redactURL(req.URL)) + fmt.Sprintf(format, args...)
	s := urlSecrets(append([]string{req.URL}, hops...))
	r := requestSecrets(req)
	s.known = append(s.known, r.known...)
	s.ambiguous = append(s.ambiguous, r.ambiguous...)
	return &hostError{Kind: kind, Message: redactSecrets(urlInText.ReplaceAllStringFunc(message, redactURL), s)}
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
	// Every redirect target, recorded before it is requested, so an error on
	// that hop is redacted with its URL too.
	var hops []string
	defer func() {
		if r := recover(); r != nil {
			resp = hostResponse{}
			herr = newHostError(hostErrorOther, req, hops, "the custom HTTP transport panicked (panic value of type %T)", r)
		}
	}()
	client := &http.Client{
		Transport: b.transport,
		// http.Client's default policy (at most 10 redirects), plus recording and
		// one refusal: net/http keeps Authorization on a same-host redirect even
		// when it leaves HTTPS, which the kernel's own client never does.
		CheckRedirect: func(next *http.Request, via []*http.Request) error {
			hops = append(hops, next.URL.String())
			if len(via) >= maxRedirects {
				return fmt.Errorf("stopped after %d redirects", maxRedirects)
			}
			if via[len(via)-1].URL.Scheme == "https" && next.URL.Scheme != "https" {
				return errors.New("refused a redirect from https to http")
			}
			return nil
		},
	}

	ctx, cancel := context.Background(), context.CancelFunc(func() {})
	if req.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
	}
	defer cancel()

	// bytes.Reader lets http.NewRequest set ContentLength and GetBody, so a 307/308
	// redirect can resend the body.
	hreq, err := http.NewRequestWithContext(ctx, req.Method, req.URL, bytes.NewReader(req.Body))
	if err != nil {
		return hostResponse{}, newHostError(hostErrorOther, req, nil, "invalid request")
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
		return hostResponse{}, transportError(req, hops, err, len(hops) > 0)
	}
	defer r.Body.Close() //nolint:errcheck // read error is reported below
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return hostResponse{}, transportError(req, hops, err, true)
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
				return hostResponse{}, newHostError(hostErrorOther, req, hops, "decode gzip response body: %v", derr)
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
func transportError(req hostRequest, hops []string, err error, sent bool) *hostError {
	kind := transportErrorKind(err)
	if sent && kind == hostErrorConnect {
		kind = hostErrorOther
	}
	inner := err
	var uerr *url.Error
	if errors.As(err, &uerr) {
		// url.Error's text repeats the full URL of the failed hop, query included.
		// Text deeper in the chain can hold that URL, its query or a value alone,
		// so the failed hop's URL stays redaction context for sanitizeDiagnostic.
		inner = uerr.Err
		hops = append(hops, uerr.URL)
	}
	return newHostError(kind, req, hops, "%v", inner)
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

// urlInText matches an absolute URL inside free-form error text.
var urlInText = regexp.MustCompile(`(?i)[a-z][a-z0-9+.\-]*://[^\s"'<>]+`)

// minSecretLen is the shortest ambiguous value (a URL query value, or a form
// value whose name is not a credential's) treated as a secret when it appears
// in error text on its own. Presigned signatures and credentials are long;
// shorter values (page sizes, expiry seconds, flags) are not, and replacing
// them would garble unrelated text such as addresses. Known credentials (auth
// headers, Basic and URL passwords, cookies, named OAuth secrets) are redacted
// whatever their length.
const minSecretLen = 8

const redactedText = "<redacted>"

// secrets is the text to remove from an error message: known credentials at
// any length, ambiguous values only from minSecretLen bytes.
type secrets struct {
	known, ambiguous []string
}

// sanitizeDiagnostic removes credentials from error text before it crosses the
// C ABI. Every absolute URL in the text loses its user info, query and
// fragment. For each of rawURLs (the request's URL and the redirect hops it
// reached), its raw query, each of its query values (raw and decoded) and its
// password are also replaced wherever they appear, so a transport that prints
// only the query, or a signature on its own, cannot leak it either.
func sanitizeDiagnostic(text string, rawURLs ...string) string {
	return redactSecrets(urlInText.ReplaceAllStringFunc(text, redactURL), urlSecrets(rawURLs))
}

// urlSecrets returns the raw query and each query value (raw and decoded) of
// every URL in rawURLs as ambiguous values, and its password as a known one.
func urlSecrets(rawURLs []string) secrets {
	var s secrets
	for _, rawURL := range rawURLs {
		u, err := url.Parse(rawURL)
		if rawURL == "" || err != nil {
			continue
		}
		s.ambiguous = append(s.ambiguous, u.RawQuery)
		for _, v := range formValues(u.RawQuery) {
			s.ambiguous = append(s.ambiguous, v.values...)
		}
		if password, ok := u.User.Password(); ok {
			s.known = append(s.known, password)
		}
	}
	return s
}

// formValue is one name=value pair of a URL query or form body: the decoded
// name, and the raw and decoded value.
type formValue struct {
	name   string
	values []string
}

func formValues(encoded string) []formValue {
	var out []formValue
	for _, part := range strings.FieldsFunc(encoded, func(r rune) bool { return r == '&' || r == ';' }) {
		name, value, _ := strings.Cut(part, "=")
		if decoded, err := url.QueryUnescape(name); err == nil {
			name = decoded
		}
		v := formValue{name: name, values: []string{value}}
		if decoded, err := url.QueryUnescape(value); err == nil {
			v.values = append(v.values, decoded)
		}
		out = append(out, v)
	}
	return out
}

// credentialName reports whether a header or form field name is named like a
// credential: a token, secret, password, key, assertion or PKCE verifier (for
// example X-Databricks-Azure-SP-Management-Token, client_secret, refresh_token,
// client_assertion, code_verifier).
func credentialName(name string) bool {
	name = strings.ToLower(name)
	for _, word := range []string{"token", "secret", "password", "api-key", "apikey", "assertion", "verifier"} {
		if strings.Contains(name, word) {
			return true
		}
	}
	return name == "code" // the OAuth authorization code
}

// credentialHeader reports whether a request header carries a credential: the
// standard auth and cookie headers, and any header named like a credential.
func credentialHeader(name string) bool {
	switch strings.ToLower(name) {
	case "authorization", "proxy-authorization", "cookie":
		return true
	}
	return credentialName(name)
}

// requestSecrets returns the credentials a kernel request carries, so a
// transport's error that repeats them (for example middleware that prints the
// request) cannot carry them across the C ABI. Known, at any length: the value
// of every credential header and its credential words (the token of
// "Bearer <token>", not the scheme), for Basic the decoded "user:password" and
// the password, each cookie value, and the value of each credential-named field
// of a form-encoded body (OAuth client_secret, refresh_token, assertion,
// code_verifier). The body's other values (grant_type, scope, client_id) are
// ambiguous.
func requestSecrets(req hostRequest) secrets {
	var s secrets
	form := false
	for _, h := range req.Header {
		if strings.EqualFold(h[0], "Content-Type") && strings.Contains(strings.ToLower(h[1]), "application/x-www-form-urlencoded") {
			form = true
		}
		if !credentialHeader(h[0]) {
			continue
		}
		s.known = append(s.known, h[1], strings.TrimSpace(h[1]))
		fields := strings.Fields(h[1])
		auth := strings.EqualFold(h[0], "Authorization") || strings.EqualFold(h[0], "Proxy-Authorization")
		if auth && len(fields) >= 2 {
			s.known = append(s.known, fields[1:]...) // fields[0] is the scheme
		} else {
			s.known = append(s.known, fields...)
		}
		if auth && len(fields) == 2 && strings.EqualFold(fields[0], "Basic") {
			if decoded, err := base64.StdEncoding.DecodeString(fields[1]); err == nil {
				s.known = append(s.known, string(decoded))
				if _, password, ok := strings.Cut(string(decoded), ":"); ok {
					s.known = append(s.known, password)
				}
			}
		}
		if strings.EqualFold(h[0], "Cookie") {
			for _, cookie := range strings.Split(h[1], ";") {
				_, value, _ := strings.Cut(strings.TrimSpace(cookie), "=")
				s.known = append(s.known, value)
			}
		}
	}
	if form {
		for _, v := range formValues(string(req.Body)) {
			if credentialName(v.name) {
				s.known = append(s.known, v.values...)
			} else {
				s.ambiguous = append(s.ambiguous, v.values...)
			}
		}
	}
	return s
}

// redactSecrets replaces in text every secret of at least minSecretLen bytes,
// known or ambiguous, wherever it appears, then every shorter known secret
// wherever it stands on its own: not inside a longer run of letters and digits,
// so a two-letter cookie value does not garble every word that contains it,
// while "Bearer abc", "password=abc", "user:abc@" and "[abc]" all lose it.
func redactSecrets(text string, s secrets) string {
	var long, short []string
	for _, secret := range s.known {
		switch {
		case len(secret) >= minSecretLen:
			long = append(long, secret)
		case secret != "":
			short = append(short, secret)
		}
	}
	for _, secret := range s.ambiguous {
		if len(secret) >= minSecretLen {
			long = append(long, secret)
		}
	}
	// Longest first, so a value inside a longer secret does not split it.
	// strings.Replacer tries its pairs in order at each position, in one pass.
	byLength := func(v []string) { sort.SliceStable(v, func(i, j int) bool { return len(v[i]) > len(v[j]) }) }
	byLength(long)
	byLength(short)
	if len(long) > 0 {
		pairs := make([]string, 0, 2*len(long))
		for _, secret := range long {
			pairs = append(pairs, secret, redactedText)
		}
		text = strings.NewReplacer(pairs...).Replace(text)
	}
	for _, secret := range short {
		text = replaceStandalone(text, secret)
	}
	return text
}

// replaceStandalone replaces each occurrence of secret in text that is not
// preceded or followed by an ASCII letter or digit.
func replaceStandalone(text, secret string) string {
	var b strings.Builder
	last, from := 0, 0
	for {
		i := strings.Index(text[from:], secret)
		if i < 0 {
			break
		}
		i += from
		end := i + len(secret)
		if (i == 0 || !alphanumeric(text[i-1])) && (end == len(text) || !alphanumeric(text[end])) {
			b.WriteString(text[last:i])
			b.WriteString(redactedText)
			last, from = end, end
		} else {
			from = i + 1
		}
	}
	b.WriteString(text[last:])
	return b.String()
}

func alphanumeric(c byte) bool {
	return ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9')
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
