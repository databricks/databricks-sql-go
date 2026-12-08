package kernel

// This file is intentionally NOT behind the `cgo && databricks_kernel` build tag:
// Config is a plain data struct with no cgo, so it compiles in the default build
// too. That lets the connector's pure config-assembly (buildKernelConfig, package
// dbsql) name kernel.Config and be unit-tested under CGO_ENABLED=0; OpenSession
// (tagged) is what maps the assembled Config onto the kernel's C setters.

import (
	"fmt"
	"net/http"
	"time"
)

// Config is the flat connection config for the kernel backend. The connector
// fills it from the driver's config so the user-facing options are unchanged.
// Zero-valued fields are simply not applied unless documented otherwise.
type Config struct {
	Host        string // workspace hostname, no scheme; passed to the kernel unchanged
	Port        int    // connection port, passed to the kernel unchanged; 0 means unset. The kernel validates it (kernel_session_config_set_port)
	HTTPPath    string // e.g. /sql/1.0/warehouses/abc123 (carries ?o= org routing)
	WarehouseID string // bare warehouse id; preferred over HTTPPath when set
	Auth        Auth   // PAT / OAuth M2M / OAuth U2M

	// UserAgent is forwarded as the User-Agent header so the kernel path is
	// attributed to this driver (not the kernel's built-in UA). Empty leaves it unset.
	UserAgent string

	// RequestTimeout is the total HTTP request deadline, from connect through
	// response-body completion. Zero selects the kernel's 120s default; it is
	// neither unlimited nor an immediate timeout.
	RequestTimeout time.Duration

	// ClientQueryTimeout is nil when the connector option was omitted. That
	// distinction is behavioral: nil uses kernel_statement_execute and retains
	// its legacy 600s polling ceiling, while any non-nil value (including zero)
	// uses kernel_statement_execute_with_timeout_ms. The pointer is copied while
	// assembling this Config and each execution snapshots its value.
	ClientQueryTimeout *time.Duration

	// MaxConnections is the maximum number of idle HTTP connections retained
	// per host. Zero keeps the kernel default (100).
	MaxConnections int

	// SessionConf carries server-bound session confs verbatim — the same map the
	// Thrift backend forwards (STATEMENT_TIMEOUT, QUERY_TAGS, TIMEZONE, …).
	SessionConf map[string]string

	// Nil preserves the kernel default and any raw session configuration.
	CloudFetchEnabled *bool

	// TLSSkipVerify accepts any server cert (maps the driver's
	// WithSkipTLSHostVerify / TLSConfig.InsecureSkipVerify). crypto/tls's
	// InsecureSkipVerify disables both chain validation and the hostname check,
	// so the kernel path relaxes both to match.
	TLSSkipVerify bool

	// Experimental kernel-only TLS knobs (from the WithKernel* options). These
	// have no Thrift-path equivalent and are set via config.KernelExperimental.
	// Empty/false fields are simply not applied. TLSTrustedCertsPEM is a custom CA
	// bundle added on top of the system roots; TLSClientCertPEM/TLSClientKeyPEM
	// are the paired mTLS client identity; TLSSkipHostnameVerify skips only the
	// hostname check (finer-grained than the blanket TLSSkipVerify above).
	TLSTrustedCertsPEM    []byte
	TLSClientCertPEM      []byte
	TLSClientKeyPEM       []byte
	TLSSkipHostnameVerify bool

	// ProxyURL configures an HTTP or SOCKS proxy for every kernel destination. It
	// is either resolved from the same HTTP(S)_PROXY / NO_PROXY environment the
	// Thrift path uses, or set explicitly via WithKernelProxy. Empty leaves proxy
	// selection to the kernel's own environment handling.
	//
	// ProxyUsername / ProxyPassword are out-of-band proxy credentials (an
	// alternative to embedding them in ProxyURL's userinfo); only WithKernelProxy
	// sets them, since the env-var path keeps credentials in the URL.
	// ProxyBypassHosts is a comma-separated no-proxy list honored kernel-side:
	// WithKernelProxy's list, or on the env-var path NO_PROXY translated to the
	// kernel's matching rules (plus loopback, and the warehouse when NO_PROXY
	// bypasses it). Empty fields are passed as NULL (kernel default).
	ProxyURL         string
	ProxyUsername    string
	ProxyPassword    string
	ProxyBypassHosts string

	// HTTPTransport is the caller's WithTransport. When non-nil, OpenSession
	// registers it as the kernel's host HTTP callback, so every HTTP request of
	// the session (SQL API, OAuth, CloudFetch, telemetry, feature flags) goes
	// through it and the kernel's own TLS and proxy settings are unused.
	HTTPTransport http.RoundTripper

	// Retry carries the driver's WithRetries backoff/attempt policy (RetryWaitMin
	// / RetryWaitMax / RetryMax) plus the kernel-only overall retry budget. nil
	// leaves the kernel on its own default retry policy; non-nil forwards to
	// set_retry_config so the caller's policy is authoritative. A pointer so
	// "unset" is distinct from an explicit zero-retry (disable) request.
	Retry *RetryConfig

	// Location is the session time zone used to render DATE / TIMESTAMP values,
	// matching the Thrift path which returns them in this location. nil means UTC.
	Location *time.Location

	// Catalog / Schema select the initial namespace. The kernel C ABI has no
	// catalog/schema config setter, so OpenSession applies them post-connect by
	// running USE CATALOG / USE SCHEMA. Empty leaves the session in the server
	// default namespace.
	Catalog string
	Schema  string

	// DecimalAsFloat scans top-level DECIMAL columns to a lossy float64 instead of
	// the exact string (from WithKernelDecimalAsFloat). Kernel still sends Decimal128.
	DecimalAsFloat bool

	// EnableGeoSpatialSupport selects the local GEOMETRY / GEOGRAPHY result
	// representation. True requests the canonical struct<srid,wkb> Arrow
	// representation; false requests WKT / EWKT strings. The connector always
	// sets this field and defaults it to false.
	EnableGeoSpatialSupport bool

	// TokenCacheEnabled controls the kernel's on-disk OAuth U2M token-cache persistence
	// (WithTokenCache / tokenCache DSN param). When false (the default), tokens are held
	// in memory only; when true, the refresh token is persisted encrypted to
	// ~/.config/databricks-sql-kernel/oauth/. U2M-only: PAT and M2M ignore this.
	// Note the zero value is not "unapplied": on the U2M path false is still
	// forwarded to the setter to explicitly disable on-disk persistence by default.
	// Maps to kernel_session_config_set_u2m_token_cache_config.
	TokenCacheEnabled bool

	// Telemetry carries the kernel-owned telemetry collection settings. The Go
	// wrapper telemetry interceptor is disabled on the kernel path; these fields
	// are the configuration the kernel must use for its own telemetry runtime.
	Telemetry *TelemetryConfig

	// DriverSystemConfiguration is the driver/runtime identity stamped onto
	// kernel-owned telemetry. Nil lets the kernel use its built-in defaults.
	DriverSystemConfiguration *DriverSystemConfiguration
}

// MaxClientQueryTimeoutMilliseconds is the C ABI's largest finite timeout.
// Keep it in lockstep with DATABRICKS_KERNEL_MAX_CLIENT_QUERY_TIMEOUT_MS.
const MaxClientQueryTimeoutMilliseconds uint64 = 9_223_372_036_854

const unlimitedClientQueryTimeout = time.Duration(1<<63 - 1)

// ClientQueryTimeoutMilliseconds converts the public time.Duration to the C ABI
// value. Zero and time.Duration's maximum are explicit unlimited sentinels.
// Positive fractional milliseconds round up so they cannot accidentally become
// unlimited. Values whose rounded form exceeds the C ABI maximum are rejected.
func ClientQueryTimeoutMilliseconds(timeout time.Duration) (uint64, error) {
	if timeout < 0 {
		return 0, fmt.Errorf("client query timeout must not be negative")
	}
	if timeout == 0 || timeout == unlimitedClientQueryTimeout {
		return 0, nil
	}

	milliseconds := uint64(timeout / time.Millisecond)
	if timeout%time.Millisecond != 0 {
		milliseconds++
	}
	if milliseconds > MaxClientQueryTimeoutMilliseconds {
		return 0, fmt.Errorf("client query timeout rounds above the maximum of %d ms", MaxClientQueryTimeoutMilliseconds)
	}
	return milliseconds, nil
}

// configuredClientQueryTimeoutMilliseconds preserves option presence while
// snapshotting its value for one execution. nil means use the legacy execute
// entry point; a non-nil pointer (including one containing zero) means use the
// timeout-aware entry point.
func configuredClientQueryTimeoutMilliseconds(timeout *time.Duration) (*uint64, error) {
	if timeout == nil {
		return nil, nil
	}
	configured := *timeout
	milliseconds, err := ClientQueryTimeoutMilliseconds(configured)
	if err != nil {
		return nil, err
	}
	return &milliseconds, nil
}

// RetryConfig is the driver's HTTP retry policy forwarded to the kernel: the
// backoff-wait bounds, the maximum number of retries after the initial attempt
// (MaxRetries == 0 disables retries), and the cumulative retry budget across all
// attempts (OverallTimeout; zero keeps the kernel's default 900s budget). The
// connector fills MinWait/MaxWait/MaxRetries from WithRetries and OverallTimeout
// from WithKernelRetryOverallTimeout; the kernel's own retry policy applies when
// Config.Retry is nil. Maps to kernel_session_config_set_retry_config.
type RetryConfig struct {
	MinWait    time.Duration
	MaxWait    time.Duration
	MaxRetries uint32
	// OverallTimeout is the cumulative retry budget; zero => keep the kernel
	// default (900s). Mirrors the pyo3/napi retry_overall_timeout knob.
	OverallTimeout time.Duration
}

// requestTimeoutMilliseconds returns the value sent to the C ABI. Zero selects
// the kernel default; positive sub-millisecond values round up to 1ms.
func requestTimeoutMilliseconds(timeout time.Duration) int64 {
	if timeout <= 0 {
		return 0
	}
	if timeout < time.Millisecond {
		return 1
	}
	return timeout.Milliseconds()
}

// TelemetryConfig is the kernel telemetry subset exposed by the Go driver. It
// mirrors the kernel telemetry C ABI: Enabled is nil when enableTelemetry is
// unset so the kernel feature flag decides, and non-nil for an explicit client
// override. Zero-valued tuning fields keep the kernel defaults until
// applyTelemetry fills them for the setter.
type TelemetryConfig struct {
	Enabled           *bool
	BatchSize         int
	FlushInterval     time.Duration
	MaxRetries        uint32
	RetryDelay        time.Duration
	CloseFlushTimeout time.Duration
}

// DriverSystemConfiguration mirrors the kernel's DriverSystemConfiguration
// fields without importing the Go telemetry package into this lower-level
// backend package.
type DriverSystemConfiguration struct {
	DriverVersion   string
	RuntimeName     string
	RuntimeVersion  string
	RuntimeVendor   string
	OSName          string
	OSVersion       string
	OSArch          string
	DriverName      string
	ClientAppName   string
	LocaleName      string
	CharSetEncoding string
	ProcessName     string
}
