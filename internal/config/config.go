package config

import (
	"context"
	"crypto/tls"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/pkg/errors"

	"github.com/databricks/databricks-sql-go/v2/auth"
	"github.com/databricks/databricks-sql-go/v2/auth/noop"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth/m2m"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth/u2m"
	"github.com/databricks/databricks-sql-go/v2/auth/pat"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
	dbsqlerrint "github.com/databricks/databricks-sql-go/v2/internal/errors"
	"github.com/databricks/databricks-sql-go/v2/logger"
)

// Each deprecated DSN telemetry param logs at most one warning per process.
// Apps that open many connections with the same DSN should not flood the
// log with the same deprecation notice on every parse.
var (
	telemetryRetryCountWarnOnce sync.Once
	telemetryRetryDelayWarnOnce sync.Once
)

// Driver Configurations.
// Only UserConfig are currently exposed to users
type Config struct {
	UserConfig
	TLSConfig *tls.Config // nil disables TLS
	ArrowConfig
	PollInterval              time.Duration
	ClientTimeout             time.Duration // max time the http request can last
	PingTimeout               time.Duration // max time allowed for ping
	CanUseMultipleCatalogs    bool
	DriverName                string
	DriverVersion             string
	ThriftProtocol            string
	ThriftTransport           string
	ThriftProtocolVersion     cli_service.TProtocolVersion
	ThriftDebugClientProtocol bool

	// ClientQueryTimeout is the connector-only, kernel execution deadline set by
	// WithClientQueryTimeout. nil means the option was omitted, which preserves
	// the legacy kernel_statement_execute contract. A non-nil zero explicitly
	// selects unlimited execution through the timeout-aware C API.
	ClientQueryTimeout *time.Duration

	// KernelExperimental carries experimental, kernel-backend-only options that
	// have no equivalent on the default (Thrift) path — currently the richer TLS
	// surface (a trusted-CA bundle and an independent hostname-skip) the kernel
	// exposes over its C ABI. It lives here on Config, NOT on UserConfig, so it
	// stays off the stable exported/DSN surface (the same treatment TLSConfig and
	// ArrowConfig get). nil means no experimental option was set. The Thrift
	// backend rejects a non-nil value loudly; the kernel backend forwards it to
	// the kernel C ABI. Mirrors Node's non-exported InternalConnectionOptions /
	// Python's underscore-prefixed kwargs.
	KernelExperimental *KernelExperimentalConfig
}

// KernelExperimentalConfig holds the experimental, kernel-only connection knobs
// set via the WithKernel* options. Every field is either forwarded to the kernel
// C ABI (kernel backend) or rejected (Thrift backend) — never silently dropped;
// the exhaustiveness guard TestKernelExperimentalFieldsClassified asserts this so
// a newly-added field can't slip through unclassified.
type KernelExperimentalConfig struct {
	// TLSTrustedCertsPEM is a PEM CA bundle added to the kernel's trust store on
	// top of the system roots (maps to kernel_session_config_set_tls_trusted_certs).
	// Needed because the kernel's rustls stack ignores SSL_CERT_FILE, so a custom
	// CA must be handed to the kernel explicitly.
	TLSTrustedCertsPEM []byte
	// TLSClientCertPEM / TLSClientKeyPEM are the paired mTLS client identity
	// forwarded through kernel_session_config_set_tls_client_certificate.
	// TLSClientCertConfigured distinguishes an explicit call with empty values
	// from the option never being set, so invalid input cannot fail open.
	TLSClientCertPEM        []byte
	TLSClientKeyPEM         []byte
	TLSClientCertConfigured bool
	// TLSSkipHostnameVerify skips only the certificate hostname check, independent
	// of the blanket InsecureSkipVerify (which relaxes both chain and hostname).
	// Maps to kernel_session_config_set_tls_skip_hostname_verification.
	TLSSkipHostnameVerify bool

	// ProxyURL / ProxyUsername / ProxyPassword / ProxyBypassHosts configure an
	// explicit HTTP proxy on the kernel path (WithKernelProxy), overriding the
	// HTTP(S)_PROXY / NO_PROXY environment the driver otherwise mirrors. The
	// credentials and bypass list are the "advanced" fields the env-var path
	// can't express (a structured no-proxy list, out-of-band basic auth). Empty
	// ProxyURL leaves the environment-derived proxy in effect. Maps to
	// kernel_session_config_set_proxy(url, username, password, bypass_hosts).
	ProxyURL         string
	ProxyUsername    string
	ProxyPassword    string
	ProxyBypassHosts string

	// RetryOverallTimeout is the cumulative retry budget across all attempts on
	// the kernel path (WithKernelRetryOverallTimeout). Zero = keep the kernel
	// default (900s). WithRetries only carries the per-attempt backoff bounds +
	// max attempts (mirroring the Thrift RetryWaitMin/Max/RetryMax surface); the
	// overall budget is a kernel-only knob the Thrift path has no equivalent for,
	// so it lives here and maps to the 4th arg of
	// kernel_session_config_set_retry_config (matching the pyo3/napi
	// retry_overall_timeout knob).
	RetryOverallTimeout time.Duration

	// MaxConnections is the maximum number of idle HTTP connections retained per
	// host by the kernel. Nil keeps the kernel default (100).
	MaxConnections *int

	// MaxChunksInMemory bounds downloading and queued CloudFetch chunks ahead of
	// consumption, excluding consumer buffers. Zero keeps an explicit session
	// parameter, WithMaxDownloadThreads or the kernel default of 16.
	// A positive value is forwarded as the client-only
	// "cloudfetch_max_chunks_in_memory" session conf, which the kernel folds into
	// its result config and strips before the SEA wire; it is kernel-only because
	// the Thrift path has no such in-memory-chunk knob.
	MaxChunksInMemory int

	// DecimalAsFloat scans top-level DECIMAL columns to a lossy float64 instead of
	// the exact string (WithKernelDecimalAsFloat). Kernel-only; off by default.
	DecimalAsFloat bool

	// TokenCacheEnabled controls the kernel's on-disk OAuth U2M token-cache persistence
	// (WithTokenCache). When false (the default), tokens are held in memory only;
	// when true, the refresh token is persisted encrypted to ~/.config/databricks-sql-kernel/oauth/.
	// U2M-only: PAT and M2M ignore this setting. Maps to
	// kernel_session_config_set_u2m_token_cache_config; a nil KernelExperimental or
	// false TokenCacheEnabled calls the setter with enabled=false so the kernel does
	// NOT persist to disk by default.
	TokenCacheEnabled bool

	// EnableGeoSpatialSupport selects the kernel's client-side GEOMETRY /
	// GEOGRAPHY result representation. True requests the canonical
	// struct<srid,wkb> Arrow value; false requests WKT / EWKT strings. A pointer
	// distinguishes the omitted value (default false) from an explicit setting.
	EnableGeoSpatialSupport *bool
}

// DeepCopy returns a deep copy of the experimental config, or nil for a nil
// receiver. The byte slice is copied so a mutation of the copy can't reach back
// into the original (the connector may DeepCopy the whole Config per conn).
func (k *KernelExperimentalConfig) DeepCopy() *KernelExperimentalConfig {
	if k == nil {
		return nil
	}
	cp := &KernelExperimentalConfig{
		TLSClientCertConfigured: k.TLSClientCertConfigured,
		TLSSkipHostnameVerify:   k.TLSSkipHostnameVerify,
		ProxyURL:                k.ProxyURL,
		ProxyUsername:           k.ProxyUsername,
		ProxyPassword:           k.ProxyPassword,
		ProxyBypassHosts:        k.ProxyBypassHosts,
		RetryOverallTimeout:     k.RetryOverallTimeout,
		MaxChunksInMemory:       k.MaxChunksInMemory,
		DecimalAsFloat:          k.DecimalAsFloat,
		TokenCacheEnabled:       k.TokenCacheEnabled,
	}
	if k.EnableGeoSpatialSupport != nil {
		enabled := *k.EnableGeoSpatialSupport
		cp.EnableGeoSpatialSupport = &enabled
	}
	if k.MaxConnections != nil {
		max := *k.MaxConnections
		cp.MaxConnections = &max
	}
	if k.TLSTrustedCertsPEM != nil {
		cp.TLSTrustedCertsPEM = append([]byte(nil), k.TLSTrustedCertsPEM...)
	}
	if k.TLSClientCertPEM != nil {
		cp.TLSClientCertPEM = append([]byte(nil), k.TLSClientCertPEM...)
	}
	if k.TLSClientKeyPEM != nil {
		cp.TLSClientKeyPEM = append([]byte(nil), k.TLSClientKeyPEM...)
	}
	return cp
}

// MetricViewMetadataConfKey is the server session conf that enables metric-view
// metadata (WithEnableMetricViewMetadata). Despite the "thriftserver" in its name
// — a historical server-side name — it is an ordinary Spark SQL session conf the
// server honors regardless of client transport, so both the Thrift and kernel
// backends send the identical key/value. Defined once here so no backend hardcodes
// the literal (see EffectiveSessionParams).
const MetricViewMetadataConfKey = "spark.sql.thriftserver.metadata.metricview.enabled"

// KernelMaxChunksInMemoryConfKey is the CLIENT-only session conf the kernel reads
// to bound how many decompressed CloudFetch chunks it holds in memory
// (WithKernelMaxChunksInMemory). Unlike MetricViewMetadataConfKey this is NOT a
// server SET parameter and is NOT added by EffectiveSessionParams: the kernel
// backend injects it into its own SessionConf only, and the kernel strips it
// before the SEA wire. It must
// match the key the kernel's apply_client_result_overrides looks for.
const KernelMaxChunksInMemoryConfKey = "cloudfetch_max_chunks_in_memory"

// EffectiveSessionParams returns the session confs to send to the server: the
// user-supplied SessionParams plus any conf derived from a higher-level option
// (currently metric-view metadata). Both backends call this, so the derivation is
// backend-neutral — neither special-cases the option nor hardcodes the conf
// literal. The returned map is always a fresh copy the caller may mutate freely.
func (c *Config) EffectiveSessionParams() map[string]string {
	params := make(map[string]string, len(c.SessionParams)+1)
	for k, v := range c.SessionParams {
		params[k] = v
	}
	if c.EnableMetricViewMetadata {
		params[MetricViewMetadataConfKey] = "true"
	}
	return params
}

// ToEndpointURL generates the endpoint URL from Config that a Thrift client will connect to
func (c *Config) ToEndpointURL() (string, error) {
	var userInfo string
	endpointUrl := fmt.Sprintf("%s://%s%s:%d%s", c.Protocol, userInfo, c.Host, c.Port, c.HTTPPath)
	if c.Host == "" {
		return endpointUrl, errors.New("databricks: missing Hostname")
	}
	if c.Port == 0 {
		return endpointUrl, errors.New("databricks: missing Port")
	}
	if c.HTTPPath == "" && c.Host != "localhost" {
		return endpointUrl, errors.New("databricks: missing HTTP Path")
	}
	return endpointUrl, nil
}

// DeepCopy returns a true deep copy of Config
func (c *Config) DeepCopy() *Config {
	if c == nil {
		return nil
	}

	cp := &Config{
		UserConfig:                c.UserConfig.DeepCopy(),
		TLSConfig:                 c.TLSConfig.Clone(),
		ArrowConfig:               c.ArrowConfig.DeepCopy(),
		PollInterval:              c.PollInterval,
		ClientTimeout:             c.ClientTimeout,
		PingTimeout:               c.PingTimeout,
		CanUseMultipleCatalogs:    c.CanUseMultipleCatalogs,
		DriverName:                c.DriverName,
		DriverVersion:             c.DriverVersion,
		ThriftProtocol:            c.ThriftProtocol,
		ThriftTransport:           c.ThriftTransport,
		ThriftProtocolVersion:     c.ThriftProtocolVersion,
		ThriftDebugClientProtocol: c.ThriftDebugClientProtocol,
		KernelExperimental:        c.KernelExperimental.DeepCopy(),
	}
	if c.ClientQueryTimeout != nil {
		timeout := *c.ClientQueryTimeout
		cp.ClientQueryTimeout = &timeout
	}
	return cp
}

// UserConfig is the set of configurations exposed to users
type UserConfig struct {
	Protocol       string
	Host           string // from databricks UI
	Port           int    // from databricks UI
	HTTPPath       string // from databricks UI
	Catalog        string
	Schema         string
	Authenticator  auth.Authenticator
	AccessToken    string        // from databricks UI
	MaxRows        int           // max rows per page
	QueryTimeout   time.Duration // Timeout passed to server for query processing
	UserAgentEntry string
	Location       *time.Location
	SessionParams  map[string]string
	RetryWaitMin   time.Duration
	RetryWaitMax   time.Duration
	RetryMax       int
	// Telemetry configuration
	// Uses config overlay pattern: client > server > default.
	// Unset = check server feature flag; explicitly true/false overrides the server.
	EnableTelemetry           ConfigValue[bool]
	TelemetryBatchSize        int           // 0 = use default (200)
	TelemetryFlushInterval    time.Duration // 0 = use default (30s)
	Transport                 http.RoundTripper
	UseLz4Compression         bool
	UseLz4CompressionSet      bool // Preserves the kernel default when omitted.
	EnableMetricViewMetadata  bool
	ReportUnknownRowsAffected bool
	// UseArrowNativeDecimalDSN is a DSN-only carrier for the useArrowNativeDecimal
	// parameter. The authoritative setting lives on ArrowConfig; ParseDSN records
	// the DSN value here (because it can only return a UserConfig) and the
	// connector copies it into Config.ArrowConfig.UseArrowNativeDecimal when it is
	// assembled. The name intentionally differs from ArrowConfig's field so the
	// promoted selector Config.UseArrowNativeDecimal stays unambiguous.
	UseArrowNativeDecimalDSN bool
	CloudFetchConfig
	// UseKernel selects the SEA-via-kernel backend instead of Thrift. See the
	// WithUseKernel connector option for the build requirements. DSN: useKernel=true.
	UseKernel bool
	// WarehouseID is the bare SQL warehouse id, used by the kernel backend (which
	// addresses a warehouse by id) in preference to HTTPPath. The Thrift backend
	// ignores it and routes by HTTPPath. DSN: warehouseId=<id>.
	WarehouseID string
	// TokenCacheEnabledDSN is a DSN-only carrier for the tokenCache parameter (U2M-only).
	// The authoritative setting lives on KernelExperimentalConfig; ParseDSN records the
	// DSN value here (because it can only return a UserConfig) and the connector copies
	// it into Config.KernelExperimental.TokenCacheEnabled when it is assembled. The name
	// intentionally differs from KernelExperimentalConfig's field so the setting stays
	// unambiguous. False by default; when true, enables on-disk token-cache persistence
	// for U2M OAuth. DSN: tokenCache=true.
	TokenCacheEnabledDSN bool
	// EnableGeoSpatialSupportDSN is a DSN-only carrier for
	// enableGeoSpatialSupport=true|false. Nil means omitted (the default is
	// false); the connector copies a present value into KernelExperimental.
	EnableGeoSpatialSupportDSN *bool
}

// DeepCopy returns a true deep copy of UserConfig
func (ucfg UserConfig) DeepCopy() UserConfig {
	var sessionParams map[string]string
	if ucfg.SessionParams != nil {
		sessionParams = make(map[string]string)
		for k, v := range ucfg.SessionParams {
			sessionParams[k] = v
		}
	}
	var loccp *time.Location
	if ucfg.Location != nil {
		var err error
		loccp, err = time.LoadLocation(ucfg.Location.String())
		if err != nil {
			logger.Warn().Msg("could not copy location")
		}

	}

	result := UserConfig{
		Protocol:                  ucfg.Protocol,
		Host:                      ucfg.Host,
		Port:                      ucfg.Port,
		HTTPPath:                  ucfg.HTTPPath,
		Catalog:                   ucfg.Catalog,
		Schema:                    ucfg.Schema,
		Authenticator:             ucfg.Authenticator,
		AccessToken:               ucfg.AccessToken,
		MaxRows:                   ucfg.MaxRows,
		QueryTimeout:              ucfg.QueryTimeout,
		UserAgentEntry:            ucfg.UserAgentEntry,
		Location:                  loccp,
		SessionParams:             sessionParams,
		RetryWaitMin:              ucfg.RetryWaitMin,
		RetryWaitMax:              ucfg.RetryWaitMax,
		RetryMax:                  ucfg.RetryMax,
		Transport:                 ucfg.Transport,
		UseLz4Compression:         ucfg.UseLz4Compression,
		UseLz4CompressionSet:      ucfg.UseLz4CompressionSet,
		EnableMetricViewMetadata:  ucfg.EnableMetricViewMetadata,
		ReportUnknownRowsAffected: ucfg.ReportUnknownRowsAffected,
		UseArrowNativeDecimalDSN:  ucfg.UseArrowNativeDecimalDSN,
		CloudFetchConfig:          ucfg.CloudFetchConfig,
		EnableTelemetry:           ucfg.EnableTelemetry,
		TelemetryBatchSize:        ucfg.TelemetryBatchSize,
		TelemetryFlushInterval:    ucfg.TelemetryFlushInterval,
		UseKernel:                 ucfg.UseKernel,
		WarehouseID:               ucfg.WarehouseID,
		TokenCacheEnabledDSN:      ucfg.TokenCacheEnabledDSN,
	}
	if ucfg.EnableGeoSpatialSupportDSN != nil {
		enabled := *ucfg.EnableGeoSpatialSupportDSN
		result.EnableGeoSpatialSupportDSN = &enabled
	}
	return result
}

var defaultMaxRows = 100000

// WithDefaults provides default settings for optional fields in UserConfig
func (ucfg UserConfig) WithDefaults() UserConfig {
	if ucfg.MaxRows <= 0 {
		ucfg.MaxRows = defaultMaxRows
	}
	if ucfg.Protocol == "" {
		ucfg.Protocol = "https"
		ucfg.Port = 443
	}
	if ucfg.Port == 0 {
		ucfg.Port = 443
	}
	if ucfg.Authenticator == nil {
		ucfg.Authenticator = &noop.NoopAuth{}
	}
	if ucfg.SessionParams == nil {
		ucfg.SessionParams = make(map[string]string)
	}
	if ucfg.RetryMax == 0 {
		ucfg.RetryMax = 4
	}
	if ucfg.RetryWaitMin == 0 {
		ucfg.RetryWaitMin = 1 * time.Second
	}
	if ucfg.RetryWaitMax == 0 {
		ucfg.RetryWaitMax = 30 * time.Second
	}
	ucfg.UseLz4Compression = false
	ucfg.UseLz4CompressionSet = false
	ucfg.CloudFetchConfig = CloudFetchConfig{}.WithDefaults()

	// EnableTelemetry defaults to unset (ConfigValue zero value),
	// meaning telemetry is controlled by server feature flags.

	return ucfg
}

// WithDefaults provides default settings for Config
func WithDefaults() *Config {
	return &Config{
		UserConfig:                UserConfig{}.WithDefaults(),
		TLSConfig:                 &tls.Config{MinVersion: tls.VersionTLS12},
		ArrowConfig:               ArrowConfig{}.WithDefaults(),
		PollInterval:              1 * time.Second,
		ClientTimeout:             900 * time.Second,
		PingTimeout:               60 * time.Second,
		CanUseMultipleCatalogs:    true,
		DriverName:                "godatabrickssqlconnector", // important. Do not change
		ThriftProtocol:            "binary",
		ThriftTransport:           "http",
		ThriftProtocolVersion:     cli_service.TProtocolVersion_SPARK_CLI_SERVICE_PROTOCOL_V8,
		ThriftDebugClientProtocol: false,
	}

}

// Bounds of the DSN timeout param, in whole seconds representable as a time.Duration.
const (
	maxTimeoutSeconds = int64(math.MaxInt64 / time.Second)
	minTimeoutSeconds = int64(math.MinInt64 / time.Second)
)

// ParseDSN constructs UserConfig and CloudFetchConfig by parsing DSN string supplied to `sql.Open()`
func ParseDSN(dsn string) (UserConfig, error) {
	fullDSN := dsn
	if !strings.HasPrefix(dsn, "https://") && !strings.HasPrefix(dsn, "http://") {
		fullDSN = "https://" + dsn
	}
	parsedURL, err := url.Parse(fullDSN)
	if err != nil {
		return UserConfig{}, dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.ErrInvalidDSNFormat, err)
	}
	ucfg := UserConfig{}.WithDefaults()
	ucfg.Protocol = parsedURL.Scheme
	ucfg.Host = parsedURL.Hostname()
	port, err := strconv.Atoi(parsedURL.Port())
	if err != nil {
		return UserConfig{}, dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.ErrInvalidDSNPort, err)
	}
	ucfg.Port = port

	ucfg.HTTPPath = parsedURL.Path

	// Any params that are not specifically handled are assumed to be session params.
	// Use extractableParams so that the processed values are deleted as we go.
	params := &extractableParams{Values: parsedURL.Query()}

	// A warehouse path copied from a shared host can end in ?o=<workspace-id>.
	// Keep that routing parameter on the endpoint, not in the SQL session.
	if id := params.Get("o"); id != "" && strings.Trim(id, "0123456789") == "" && !strings.Contains(ucfg.HTTPPath, "?") {
		ucfg.HTTPPath += "?o=" + id
		params.Del("o")
	}

	// Create an authenticator based on the url and params
	err = makeAuthenticator(parsedURL, params, &ucfg)
	if err != nil {
		return UserConfig{}, err
	}

	if maxRows, ok, err := params.extractAsInt("maxRows"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		if maxRows > 0 {
			ucfg.MaxRows = maxRows
		}
	}

	if timeoutSeconds, ok, err := params.extractAsInt("timeout"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		// Reject seconds whose nanosecond count would overflow time.Duration.
		if s := int64(timeoutSeconds); s > maxTimeoutSeconds || s < minTimeoutSeconds {
			msg := fmt.Sprintf("invalid DSN: param timeout with value %d is out of range [%d, %d] seconds",
				timeoutSeconds, minTimeoutSeconds, maxTimeoutSeconds)
			return UserConfig{}, dbsqlerrint.NewRequestError(context.TODO(), msg, nil)
		}
		ucfg.QueryTimeout = time.Duration(timeoutSeconds) * time.Second
	}

	if catalog, ok := params.extract("catalog"); ok {
		ucfg.Catalog = catalog
	}
	if userAgent, ok := params.extract("userAgentEntry"); ok {
		ucfg.UserAgentEntry = userAgent
		params.Del("userAgentEntry")
	}
	if schema, ok := params.extract("schema"); ok {
		ucfg.Schema = schema
	}

	// Cloud Fetch parameters
	if useLz4Compression, ok, err := params.extractAsBool("useLz4Compression"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.UseLz4Compression = useLz4Compression
		ucfg.UseLz4CompressionSet = true
	}

	if useCloudFetch, ok, err := params.extractAsBool("useCloudFetch"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.UseCloudFetch = useCloudFetch
	}

	if numThreads, ok, err := params.extractAsInt("maxDownloadThreads"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.MaxDownloadThreads = numThreads
		ucfg.MaxDownloadThreadsSet = true
	}

	// Metric View Metadata parameter
	if enableMetricViewMetadata, ok, err := params.extractAsBool("enableMetricViewMetadata"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.EnableMetricViewMetadata = enableMetricViewMetadata
	}

	if reportUnknownRowsAffected, ok, err := params.extractAsBool("reportUnknownRowsAffected"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.ReportUnknownRowsAffected = reportUnknownRowsAffected
	}

	// Arrow parameters
	if useArrowNativeDecimal, ok, err := params.extractAsBool("useArrowNativeDecimal"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.UseArrowNativeDecimalDSN = useArrowNativeDecimal
	}

	// Kernel backend parameters
	if useKernel, ok, err := params.extractAsBool("useKernel"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.UseKernel = useKernel
	}
	if warehouseID, ok := params.extract("warehouseId"); ok {
		ucfg.WarehouseID = warehouseID
	}
	if tokenCache, ok, err := params.extractAsBool("tokenCache"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.TokenCacheEnabledDSN = tokenCache
	}
	if enableGeoSpatialSupport, ok, err := params.extractAsBool("enableGeoSpatialSupport"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.EnableGeoSpatialSupportDSN = &enableGeoSpatialSupport
	}

	// Telemetry parameters
	if enableTelemetry, ok, err := params.extractAsBool("enableTelemetry"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		ucfg.EnableTelemetry = NewConfigValue(enableTelemetry)
	}
	if batchSize, ok, err := params.extractAsInt("telemetry_batch_size"); ok {
		if err != nil {
			return UserConfig{}, err
		}
		if batchSize > 0 {
			ucfg.TelemetryBatchSize = batchSize
		}
	}
	if flushInterval, ok := params.extract("telemetry_flush_interval"); ok {
		if d, err := time.ParseDuration(flushInterval); err == nil && d > 0 {
			ucfg.TelemetryFlushInterval = d
		}
	}
	// telemetry_retry_count and telemetry_retry_delay are accepted for
	// backwards compatibility but no longer applied — retries for
	// telemetry traffic are owned by the underlying retryable HTTP
	// client and the circuit breaker's open-state interval. Extract and
	// discard the values so they don't fall through into session params
	// below, and log a one-time-per-process warning so operators
	// carrying legacy DSNs notice the silent change in behaviour
	// without flooding the log on connection pools that reparse the DSN.
	if v, ok := params.extract("telemetry_retry_count"); ok {
		telemetryRetryCountWarnOnce.Do(func() {
			logger.Warn().Msgf("DSN param telemetry_retry_count=%q is deprecated and ignored; telemetry retries are now managed by the HTTP client and circuit breaker", v)
		})
	}
	if v, ok := params.extract("telemetry_retry_delay"); ok {
		telemetryRetryDelayWarnOnce.Do(func() {
			logger.Warn().Msgf("DSN param telemetry_retry_delay=%q is deprecated and ignored; telemetry retries are now managed by the HTTP client and circuit breaker", v)
		})
	}

	// for timezone we do a case insensitive key match.
	// We use getNoCase because we want to leave timezone in the params so that it will also
	// be used as a session param.
	if timezone, ok := params.getNoCase("timezone"); ok {
		ucfg.Location, err = time.LoadLocation(timezone)
	}

	// any left over params are treated as session params
	if len(params.Values) > 0 {
		sessionParams := make(map[string]string)
		for k := range params.Values {
			sessionParams[k] = params.Get(k)
		}
		ucfg.SessionParams = sessionParams
	}

	return ucfg, err
}

// update the config with an authenticator based on the value from the parsed DSN
func makeAuthenticator(parsedURL *url.URL, params *extractableParams, config *UserConfig) error {
	name := parsedURL.User.Username()
	// if the user name is set to 'token' we will interpret the password as an acess token
	if name == "token" {
		pass, _ := parsedURL.User.Password()
		return addPatAuthenticator(pass, config)
	} else if name != "" {
		// Currently don't support user name/password authentication
		return dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.ErrBasicAuthNotSupported, nil)
	} else {
		// Process parameters that specify the authentication type.  They are removed from params
		// Get the optional authentication type param
		authTypeS, _ := params.extract("authType")
		authType := auth.ParseAuthType(authTypeS)

		// Get optional parameters for creating an authenticator
		clientId, hasClientId := params.extract("clientId")
		if !hasClientId {
			clientId, hasClientId = params.extract("clientID")
		}

		clientSecret, hasClientSecret := params.extract("clientSecret")
		accessToken, hasAccessToken := params.extract("accessToken")

		switch authType {
		case auth.AuthTypeUnknown:
			// if no authentication type is specified create an authenticator based on which
			// params have values
			if hasAccessToken {
				return addPatAuthenticator(accessToken, config)
			}

			if hasClientId || hasClientSecret {
				return addOauthM2MAuthenticator(clientId, clientSecret, config)
			}
		case auth.AuthTypePat:
			return addPatAuthenticator(accessToken, config)
		case auth.AuthTypeOauthM2M:
			return addOauthM2MAuthenticator(clientId, clientSecret, config)
		case auth.AuthTypeOauthU2M:
			return addOauthU2MAuthenticator(config)
		}

	}

	return nil
}

func addPatAuthenticator(accessToken string, config *UserConfig) error {
	if accessToken == "" {
		return dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.ErrInvalidDSNPATIsEmpty, nil)
	}
	config.AccessToken = accessToken
	pat := &pat.PATAuth{
		AccessToken: accessToken,
	}
	config.Authenticator = pat
	return nil
}

func addOauthM2MAuthenticator(clientId, clientSecret string, config *UserConfig) error {
	if clientId == "" || clientSecret == "" {
		return dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.ErrInvalidDSNM2m, nil)
	}

	m2m := m2m.NewAuthenticator(clientId, clientSecret, config.Host)
	config.Authenticator = m2m
	return nil
}

func addOauthU2MAuthenticator(config *UserConfig) error {
	u2m, err := u2m.NewAuthenticator(config.Host, 0)
	if err == nil {
		config.Authenticator = u2m
	}
	return err
}

type extractableParams struct {
	url.Values
}

// returns the value corresponding to the key, if any, and a bool flag indicating if
// there was a set value and it is not the empty string
// deletes the key/value from params
func (params *extractableParams) extract(key string) (string, bool) {
	return extractParam(key, params, false, true)
}

func (params *extractableParams) extractAsInt(key string) (int, bool, error) {
	if intString, ok := extractParam(key, params, false, true); ok {
		i, err := strconv.Atoi(intString)
		if err != nil {
			return 0, true, dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.InvalidDSNFormat(key, intString, "int"), err)
		}

		return i, true, nil
	}

	return 0, false, nil
}

func (params *extractableParams) extractAsBool(key string) (bool, bool, error) {
	if boolString, ok := extractParam(key, params, false, true); ok {
		b, err := strconv.ParseBool(boolString)
		if err != nil {
			return false, true, dbsqlerrint.NewRequestError(context.TODO(), dbsqlerr.InvalidDSNFormat(key, boolString, "bool"), err)
		}

		return b, true, nil
	}
	return false, false, nil
}

// returns the value corresponding to the key using case insensitive key matching and a bool flag
// indicating if the value was set and is not the empty string
func (params *extractableParams) getNoCase(key string) (string, bool) {
	return extractParam(key, params, true, false)
}

func extractParam(key string, params *extractableParams, ignoreCase bool, delValue bool) (string, bool) {
	if ignoreCase {
		key = strings.ToLower(key)
	}

	for k := range params.Values {
		kc := k
		if ignoreCase {
			kc = strings.ToLower(k)
		}
		if kc == key {
			val := params.Get(k)
			if delValue {
				params.Del(k)
			}
			return val, val != ""
		}
	}

	return "", false
}

type ArrowConfig struct {
	UseArrowBatches         bool
	UseArrowNativeDecimal   bool
	UseArrowNativeTimestamp bool

	// the following are currently not supported
	UseArrowNativeComplexTypes  bool
	UseArrowNativeIntervalTypes bool
}

func (ucfg ArrowConfig) WithDefaults() ArrowConfig {
	ucfg.UseArrowBatches = true
	ucfg.UseArrowNativeTimestamp = true
	ucfg.UseArrowNativeComplexTypes = true

	return ucfg
}

// DeepCopy returns a true deep copy of UserConfig
func (arrowConfig ArrowConfig) DeepCopy() ArrowConfig {
	return ArrowConfig{
		UseArrowBatches:             arrowConfig.UseArrowBatches,
		UseArrowNativeDecimal:       arrowConfig.UseArrowNativeDecimal,
		UseArrowNativeTimestamp:     arrowConfig.UseArrowNativeTimestamp,
		UseArrowNativeComplexTypes:  arrowConfig.UseArrowNativeComplexTypes,
		UseArrowNativeIntervalTypes: arrowConfig.UseArrowNativeIntervalTypes,
	}
}

// DefaultMaxDownloadThreads is the CloudFetch download concurrency used when the
// configured value is unset or not positive.
const DefaultMaxDownloadThreads = 10

type CloudFetchConfig struct {
	UseCloudFetch                bool
	MaxDownloadThreads           int
	MaxDownloadThreadsSet        bool
	MaxFilesInMemory             int
	MinTimeToExpiry              time.Duration
	CloudFetchSpeedThresholdMbps float64 // Minimum download speed in MBps before WARN logging (default: 0.1)
	HTTPClient                   *http.Client
}

func (cfg CloudFetchConfig) WithDefaults() CloudFetchConfig {
	cfg.UseCloudFetch = true

	if cfg.MaxDownloadThreads <= 0 {
		cfg.MaxDownloadThreads = DefaultMaxDownloadThreads
	}

	if cfg.MaxFilesInMemory < 1 {
		cfg.MaxFilesInMemory = 10
	}

	if cfg.MinTimeToExpiry < 0 {
		cfg.MinTimeToExpiry = 0 * time.Second
	}

	if cfg.CloudFetchSpeedThresholdMbps <= 0 {
		cfg.CloudFetchSpeedThresholdMbps = 0.1
	}

	return cfg
}

func (cfg CloudFetchConfig) DeepCopy() CloudFetchConfig {
	return CloudFetchConfig{
		UseCloudFetch:                cfg.UseCloudFetch,
		MaxDownloadThreads:           cfg.MaxDownloadThreads,
		MaxDownloadThreadsSet:        cfg.MaxDownloadThreadsSet,
		MaxFilesInMemory:             cfg.MaxFilesInMemory,
		MinTimeToExpiry:              cfg.MinTimeToExpiry,
		CloudFetchSpeedThresholdMbps: cfg.CloudFetchSpeedThresholdMbps,
	}
}
