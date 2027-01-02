package config

import (
	"crypto/tls"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/databricks/databricks-sql-go/v2/auth/noop"
	"github.com/databricks/databricks-sql-go/v2/auth/oauth/m2m"
	"github.com/databricks/databricks-sql-go/v2/auth/pat"
	"github.com/databricks/databricks-sql-go/v2/internal/cli_service"
)

func TestParseConfig(t *testing.T) {
	type args struct {
		dsn string
	}

	defCloudConfig := CloudFetchConfig{}.WithDefaults()

	tz, _ := time.LoadLocation("America/Vancouver")
	tests := []struct {
		name            string
		args            args
		wantCfg         UserConfig
		wantURL         string
		wantErr         bool
		wantEndpointErr bool
	}{
		{
			name: "base case",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				MaxRows:          defaultMaxRows,
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				AccessToken:      "supersecret",
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with https scheme",
			args: args{dsn: "https://token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a"}, //nolint:gosec // G101: test DSN with example password, not a real credential
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				MaxRows:          defaultMaxRows,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with http scheme",
			args: args{dsn: "http://localhost:8080/sql/1.0/endpoints/12346a5b5b0e123a"},
			wantCfg: UserConfig{
				Protocol:         "http",
				Host:             "localhost",
				Port:             8080,
				MaxRows:          defaultMaxRows,
				Authenticator:    &noop.NoopAuth{},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantErr: false,
			wantURL: "http://localhost:8080/sql/1.0/endpoints/12346a5b5b0e123a",
		},
		{
			name: "with localhost",
			args: args{dsn: "http://localhost:8080"},
			wantCfg: UserConfig{
				Protocol:         "http",
				Host:             "localhost",
				Port:             8080,
				Authenticator:    &noop.NoopAuth{},
				MaxRows:          defaultMaxRows,
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantErr: false,
			wantURL: "http://localhost:8080",
		},
		{
			name: "with query params",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?timeout=100&maxRows=1000"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with query params and session params",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?timeout=100&maxRows=1000&timezone=America/Vancouver&QUERY_TAGS=team:testing,driver:go"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				Location:         tz,
				SessionParams:    map[string]string{"timezone": "America/Vancouver", "QUERY_TAGS": "team:testing,driver:go"},
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "bare",
			args: args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Authenticator:    &noop.NoopAuth{},
				Port:             8000,
				MaxRows:          defaultMaxRows,
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with catalog",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b?catalog=default"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				MaxRows:          defaultMaxRows,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123b",
				Catalog:          "default",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b",
			wantErr: false,
		},
		{
			name: "with user agent entry",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b?userAgentEntry=partner-name"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				MaxRows:          defaultMaxRows,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123b",
				UserAgentEntry:   "partner-name",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b",
			wantErr: false,
		},
		{
			name: "with schema",
			args: args{dsn: "token:supersecret2@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?schema=system"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				MaxRows:          defaultMaxRows,
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				Schema:           "system",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with useCloudFetch",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b?useCloudFetch=true"},
			wantCfg: UserConfig{
				Protocol:      "https",
				Host:          "example.cloud.databricks.com",
				Port:          8000,
				MaxRows:       defaultMaxRows,
				AccessToken:   "supersecret",
				Authenticator: &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:      "/sql/1.0/endpoints/12346a5b5b0e123b",
				SessionParams: make(map[string]string),
				RetryMax:      4,
				RetryWaitMin:  1 * time.Second,
				RetryWaitMax:  30 * time.Second,
				CloudFetchConfig: CloudFetchConfig{
					UseCloudFetch:                true,
					MaxDownloadThreads:           10,
					MaxFilesInMemory:             10,
					CloudFetchSpeedThresholdMbps: 0.1,
				},
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b",
			wantErr: false,
		},
		{
			name: "with useArrowNativeDecimal",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b?useArrowNativeDecimal=true"},
			wantCfg: UserConfig{
				Protocol:                 "https",
				Host:                     "example.cloud.databricks.com",
				Port:                     8000,
				MaxRows:                  defaultMaxRows,
				AccessToken:              "supersecret",
				Authenticator:            &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:                 "/sql/1.0/endpoints/12346a5b5b0e123b",
				SessionParams:            make(map[string]string),
				RetryMax:                 4,
				RetryWaitMin:             1 * time.Second,
				RetryWaitMax:             30 * time.Second,
				UseArrowNativeDecimalDSN: true,
				CloudFetchConfig:         defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b",
			wantErr: false,
		},
		{
			name: "with useCloudFetch and maxDownloadThreads",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b?useCloudFetch=true&maxDownloadThreads=15"},
			wantCfg: UserConfig{
				Protocol:      "https",
				Host:          "example.cloud.databricks.com",
				Port:          8000,
				MaxRows:       defaultMaxRows,
				AccessToken:   "supersecret",
				Authenticator: &pat.PATAuth{AccessToken: "supersecret"},
				HTTPPath:      "/sql/1.0/endpoints/12346a5b5b0e123b",
				SessionParams: make(map[string]string),
				RetryMax:      4,
				RetryWaitMin:  1 * time.Second,
				RetryWaitMax:  30 * time.Second,
				CloudFetchConfig: CloudFetchConfig{
					UseCloudFetch:                true,
					MaxDownloadThreads:           15,
					MaxDownloadThreadsSet:        true,
					MaxFilesInMemory:             10,
					CloudFetchSpeedThresholdMbps: 0.1,
				},
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123b",
			wantErr: false,
		},
		{
			name: "with everything",
			args: args{dsn: "token:supersecret2@example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true&useCloudFetch=true&maxDownloadThreads=15"},
			wantCfg: UserConfig{
				Protocol:       "https",
				Host:           "example.cloud.databricks.com",
				Port:           8000,
				AccessToken:    "supersecret2",
				Authenticator:  &pat.PATAuth{AccessToken: "supersecret2"},
				HTTPPath:       "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:   100 * time.Second,
				MaxRows:        1000,
				UserAgentEntry: "partner-name",
				Catalog:        "default",
				Schema:         "system",
				SessionParams:  map[string]string{"ANSI_MODE": "true"},
				RetryMax:       4,
				RetryWaitMin:   1 * time.Second,
				RetryWaitMax:   30 * time.Second,
				CloudFetchConfig: CloudFetchConfig{
					UseCloudFetch:                true,
					MaxDownloadThreads:           15,
					MaxDownloadThreadsSet:        true,
					MaxFilesInMemory:             10,
					CloudFetchSpeedThresholdMbps: 0.1,
				},
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "missing http path",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				MaxRows:          defaultMaxRows,
				AccessToken:      "supersecret",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL:         "https://example.cloud.databricks.com:443",
			wantErr:         false,
			wantEndpointErr: true,
		},
		{
			name: "missing http path 2",
			args: args{dsn: "token:supersecret2@example.cloud.databricks.com:443?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL:         "https://example.cloud.databricks.com:443",
			wantErr:         false,
			wantEndpointErr: true,
		},
		{
			name:    "with wrong port",
			args:    args{dsn: "token:supersecret2@example.cloud.databricks.com:foo/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "missing port",
			args:    args{dsn: "token:supersecret2@example.cloud.databricks.com?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "with wrong username",
			args:    args{dsn: "jim:supersecret2@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "with wrong maxRows",
			args:    args{dsn: "token:supersecret2@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&timeout=100&maxRows=foo"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "with wrong timeout",
			args:    args{dsn: "token:supersecret2@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&timeout=foo&maxRows=100"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "with token but no secret",
			args:    args{dsn: "token@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name: "missing host",
			args: args{dsn: "token:supersecret2@:443?catalog=default&schema=system&timeout=100&maxRows=1000"},
			wantCfg: UserConfig{
				Port:             443,
				Protocol:         "https",
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				MaxRows:          1000,
				QueryTimeout:     100 * time.Second,
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL:         "https://:443",
			wantErr:         false,
			wantEndpointErr: true,
		},
		{
			name: "with accessToken param",
			args: args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true&accessToken=supersecret2"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				UserAgentEntry:   "partner-name",
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    map[string]string{"ANSI_MODE": "true"},
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "with accessToken param and client id/secret params",
			args: args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true&accessToken=supersecret2&clientId=client_id&clientSecret=client_secret"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				UserAgentEntry:   "partner-name",
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    map[string]string{"ANSI_MODE": "true"},
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "authType unknown with accessTokenParam",
			args: args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=unknown&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true&accessToken=supersecret2&clientId=client_id&clientSecret=client_secret"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				AccessToken:      "supersecret2",
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret2"},
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				UserAgentEntry:   "partner-name",
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    map[string]string{"ANSI_MODE": "true"},
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name:    "client id no secret",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=unknown&clientId=client_id&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "client secret no id",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=unknown&clientSecret=client_secret&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "authType Pat, no accessToken",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=pat&clientSecret=client_secret&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "authType m2m, no id",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=oauthm2m&clientSecret=client_secret&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name:    "authType m2m, no secret",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=oauthm2m&clientId=client_id&client_secret=&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name: "authType unknown with client id/secret",
			args: args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=unknown&clientId=client_id&clientSecret=client_secret&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             8000,
				Authenticator:    m2m.NewAuthenticator("client_id", "client_secret", "example.cloud.databricks.com"),
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				QueryTimeout:     100 * time.Second,
				MaxRows:          1000,
				UserAgentEntry:   "partner-name",
				Catalog:          "default",
				Schema:           "system",
				SessionParams:    map[string]string{"ANSI_MODE": "true"},
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			// telemetry_retry_count is accepted for backwards compatibility but
			// no longer applied; verify the DSN parses without error and the
			// param is not surfaced as a session param.
			name: "with telemetry_retry_count=0 (backwards-compat no-op)",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?telemetry_retry_count=0&telemetry_retry_delay=100ms"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				MaxRows:          defaultMaxRows,
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				AccessToken:      "supersecret",
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name:    "authType m2m with accessToken",
			args:    args{dsn: "example.cloud.databricks.com:8000/sql/1.0/endpoints/12346a5b5b0e123a?authType=oauthm2m&accessToken=supersecret2&catalog=default&schema=system&userAgentEntry=partner-name&timeout=100&maxRows=1000&ANSI_MODE=true"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name: "kernel backend params useKernel and warehouseId",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?useKernel=true&warehouseId=abc123"},
			wantCfg: UserConfig{
				Protocol:         "https",
				Host:             "example.cloud.databricks.com",
				Port:             443,
				MaxRows:          defaultMaxRows,
				Authenticator:    &pat.PATAuth{AccessToken: "supersecret"},
				AccessToken:      "supersecret",
				HTTPPath:         "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:    make(map[string]string),
				RetryMax:         4,
				RetryWaitMin:     1 * time.Second,
				RetryWaitMax:     30 * time.Second,
				CloudFetchConfig: defCloudConfig,
				UseKernel:        true,
				WarehouseID:      "abc123",
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name:    "malformed useKernel is an error",
			args:    args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?useKernel=notabool"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
		{
			name: "kernel backend param tokenCache=true sets TokenCacheEnabledDSN",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?tokenCache=true"},
			wantCfg: UserConfig{
				Protocol:             "https",
				Host:                 "example.cloud.databricks.com",
				Port:                 443,
				MaxRows:              defaultMaxRows,
				Authenticator:        &pat.PATAuth{AccessToken: "supersecret"},
				AccessToken:          "supersecret",
				HTTPPath:             "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:        make(map[string]string),
				RetryMax:             4,
				RetryWaitMin:         1 * time.Second,
				RetryWaitMax:         30 * time.Second,
				CloudFetchConfig:     defCloudConfig,
				TokenCacheEnabledDSN: true,
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name: "kernel backend param tokenCache=false sets TokenCacheEnabledDSN to false",
			args: args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?tokenCache=false"},
			wantCfg: UserConfig{
				Protocol:             "https",
				Host:                 "example.cloud.databricks.com",
				Port:                 443,
				MaxRows:              defaultMaxRows,
				Authenticator:        &pat.PATAuth{AccessToken: "supersecret"},
				AccessToken:          "supersecret",
				HTTPPath:             "/sql/1.0/endpoints/12346a5b5b0e123a",
				SessionParams:        make(map[string]string),
				RetryMax:             4,
				RetryWaitMin:         1 * time.Second,
				RetryWaitMax:         30 * time.Second,
				CloudFetchConfig:     defCloudConfig,
				TokenCacheEnabledDSN: false,
			},
			wantURL: "https://example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a",
			wantErr: false,
		},
		{
			name:    "malformed tokenCache is an error",
			args:    args{dsn: "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/12346a5b5b0e123a?tokenCache=notabool"},
			wantCfg: UserConfig{},
			wantErr: true,
		},
	}
	for i, tt := range tests {
		fmt.Println(i)
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseDSN(tt.args.dsn)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseConfig() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !reflect.DeepEqual(got, tt.wantCfg) {
				t.Errorf("ParseConfig() = %v, want %v", got, tt.wantCfg)
				return
			}

			if err == nil {
				cfg := &Config{UserConfig: got}
				gotUrl, err := cfg.ToEndpointURL()
				if (err != nil) != tt.wantEndpointErr {
					t.Errorf("ParseConfig() error = %v, wantErr %v", err, tt.wantErr)
					return
				}
				if gotUrl != tt.wantURL {
					t.Errorf("ToEndpointURL() = %v, want %v", got, tt.wantErr)
					return
				}
			}
		})
	}
}

func TestParseDSNReportUnknownRowsAffected(t *testing.T) {
	base := "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/abc"
	for _, test := range []struct {
		query string
		want  bool
	}{
		{"", false},
		{"?reportUnknownRowsAffected=true", true},
		{"?reportUnknownRowsAffected=false", false},
		{"?reportUnknownRowsAffected=1", true},
	} {
		t.Run(test.query, func(t *testing.T) {
			cfg, err := ParseDSN(base + test.query)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ReportUnknownRowsAffected != test.want || cfg.DeepCopy().ReportUnknownRowsAffected != test.want {
				t.Fatalf("ReportUnknownRowsAffected = %t, want %t (including DeepCopy)", cfg.ReportUnknownRowsAffected, test.want)
			}
			if _, leaked := cfg.SessionParams["reportUnknownRowsAffected"]; leaked {
				t.Fatal("client option leaked into session parameters")
			}
		})
	}
	if _, err := ParseDSN(base + "?reportUnknownRowsAffected=notabool"); err == nil {
		t.Fatal("malformed reportUnknownRowsAffected must fail DSN parsing")
	}
}

func TestParseDSNEnableGeoSpatialSupport(t *testing.T) {
	base := "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/abc"
	for _, tc := range []struct {
		name  string
		query string
		want  *bool
	}{
		{name: "omitted", query: "", want: nil},
		{name: "enabled", query: "?enableGeoSpatialSupport=true", want: func() *bool { v := true; return &v }()},
		{name: "disabled", query: "?enableGeoSpatialSupport=false", want: func() *bool { v := false; return &v }()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseDSN(base + tc.query)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == nil {
				if got.EnableGeoSpatialSupportDSN != nil {
					t.Errorf("EnableGeoSpatialSupportDSN = %v, want nil", *got.EnableGeoSpatialSupportDSN)
				}
				return
			}
			if got.EnableGeoSpatialSupportDSN == nil || *got.EnableGeoSpatialSupportDSN != *tc.want {
				t.Errorf("EnableGeoSpatialSupportDSN = %v, want %v", got.EnableGeoSpatialSupportDSN, *tc.want)
			}
		})
	}

	if _, err := ParseDSN(base + "?enableGeoSpatialSupport=notabool"); err == nil {
		t.Error("malformed enableGeoSpatialSupport should fail DSN parsing")
	}
}

func TestParseDSNQueryTimeoutRange(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("strconv.Atoi rejects these values before the range check on 32-bit platforms")
	}
	base := "token:supersecret@example.cloud.databricks.com:443/sql/1.0/endpoints/abc?timeout="
	for _, tc := range []struct {
		value   string
		want    time.Duration
		wantErr string
	}{
		{value: "0", want: 0},
		{value: "1", want: time.Second},
		{value: "9223372036", want: 9223372036 * time.Second},
		// Negative values within range are still accepted.
		{value: "-1", want: -time.Second},
		{value: "-9223372036", want: -9223372036 * time.Second},
		// These would wrap: the first two to negative, the rest to positive durations.
		{value: "9223372037", wantErr: "invalid DSN: param timeout with value 9223372037 is out of range"},
		{value: "9223372036854775807", wantErr: "invalid DSN: param timeout with value 9223372036854775807 is out of range"},
		{value: "18446744074", wantErr: "invalid DSN: param timeout with value 18446744074 is out of range"},
		{value: "-9223372037", wantErr: "invalid DSN: param timeout with value -9223372037 is out of range"},
		// Parse failures keep their existing error.
		{value: "9223372036854775808", wantErr: "invalid DSN: param timeout with value 9223372036854775808 is not of type int"},
		{value: "abc", wantErr: "invalid DSN: param timeout with value abc is not of type int"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := ParseDSN(base + tc.value)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("ParseDSN(timeout=%s) QueryTimeout = %v, want error containing %q", tc.value, got.QueryTimeout, tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ParseDSN(timeout=%s) error = %q, want it to contain %q", tc.value, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseDSN(timeout=%s) error = %v", tc.value, err)
			}
			if got.QueryTimeout != tc.want {
				t.Errorf("ParseDSN(timeout=%s) QueryTimeout = %v, want %v", tc.value, got.QueryTimeout, tc.want)
			}
		})
	}
}

func TestEffectiveSessionParams(t *testing.T) {
	t.Run("no metric view leaves params unchanged", func(t *testing.T) {
		c := &Config{UserConfig: UserConfig{SessionParams: map[string]string{"QUERY_TAGS": "a:1"}}}
		got := c.EffectiveSessionParams()
		if len(got) != 1 || got["QUERY_TAGS"] != "a:1" {
			t.Errorf("EffectiveSessionParams() = %v, want only QUERY_TAGS", got)
		}
		if _, ok := got[MetricViewMetadataConfKey]; ok {
			t.Errorf("metric-view conf must not be set when EnableMetricViewMetadata is false")
		}
	})
	t.Run("metric view adds the derived conf", func(t *testing.T) {
		c := &Config{UserConfig: UserConfig{
			SessionParams:            map[string]string{"QUERY_TAGS": "a:1"},
			EnableMetricViewMetadata: true,
		}}
		got := c.EffectiveSessionParams()
		if got[MetricViewMetadataConfKey] != "true" {
			t.Errorf("metric-view conf = %q, want \"true\"", got[MetricViewMetadataConfKey])
		}
		if got["QUERY_TAGS"] != "a:1" {
			t.Errorf("user SessionParams must be preserved, got %v", got)
		}
	})
	t.Run("returns a fresh copy the caller may mutate", func(t *testing.T) {
		orig := map[string]string{"QUERY_TAGS": "a:1"}
		c := &Config{UserConfig: UserConfig{SessionParams: orig}}
		got := c.EffectiveSessionParams()
		got["QUERY_TAGS"] = "mutated"
		if orig["QUERY_TAGS"] != "a:1" {
			t.Errorf("mutating the result mutated the source SessionParams: %v", orig)
		}
	})
	t.Run("nil SessionParams with metric view", func(t *testing.T) {
		c := &Config{UserConfig: UserConfig{EnableMetricViewMetadata: true}}
		got := c.EffectiveSessionParams()
		if got[MetricViewMetadataConfKey] != "true" {
			t.Errorf("metric-view conf must be set even with nil SessionParams, got %v", got)
		}
	})
}

func TestUserConfig_DeepCopy(t *testing.T) {
	t.Run("copy empty config", func(t *testing.T) {
		cfg := UserConfig{}

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
	t.Run("copy defaults config", func(t *testing.T) {
		cfg := UserConfig{}.WithDefaults()

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
	t.Run("copy config with all values", func(t *testing.T) {
		location, _ := time.LoadLocation("Asia/Seoul")
		cfg := UserConfig{
			Protocol:       "a",
			Host:           "b",
			Port:           2,
			HTTPPath:       "foo/bar",
			Catalog:        "cat",
			Schema:         "s",
			AccessToken:    "123",
			MaxRows:        10,
			QueryTimeout:   time.Minute,
			UserAgentEntry: "test",
			Location:       location,
			SessionParams:  map[string]string{"a": "32", "b": "4"},
			UseKernel:      true,
			WarehouseID:    "wh-abc123",
			CloudFetchConfig: CloudFetchConfig{
				MaxDownloadThreads:    10,
				MaxDownloadThreadsSet: true,
			},
		}

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
}

func TestConfig_DeepCopy(t *testing.T) {
	t.Run("copy empty config", func(t *testing.T) {
		cfg := &Config{}

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
	t.Run("copy nil config", func(t *testing.T) {
		var cfg *Config

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
	t.Run("copy defaults config", func(t *testing.T) {
		cfg := WithDefaults()

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
	})
	t.Run("copy config with all values", func(t *testing.T) {
		maxConnections := 37
		clientQueryTimeout := 2 * time.Second
		cfg := &Config{
			UserConfig:                UserConfig{}.WithDefaults(),
			TLSConfig:                 &tls.Config{MinVersion: tls.VersionTLS12},
			PollInterval:              1 * time.Second,
			ClientTimeout:             900 * time.Second,
			PingTimeout:               15 * time.Second,
			CanUseMultipleCatalogs:    true,
			DriverName:                "godatabrickssqlconnector", //important. Do not change
			DriverVersion:             "0.9.0",
			ThriftProtocol:            "binary",
			ThriftTransport:           "http",
			ThriftProtocolVersion:     cli_service.TProtocolVersion_SPARK_CLI_SERVICE_PROTOCOL_V8,
			ThriftDebugClientProtocol: false,
			ClientQueryTimeout:        &clientQueryTimeout,
			KernelExperimental: &KernelExperimentalConfig{
				TLSTrustedCertsPEM:      []byte("ca-bundle"),
				TLSClientCertPEM:        []byte("client-cert"),
				TLSClientKeyPEM:         []byte("client-key"),
				TLSClientCertConfigured: true,
				TLSSkipHostnameVerify:   true,
				MaxConnections:          &maxConnections,
			},
		}

		cfg_copy := cfg.DeepCopy()
		if !reflect.DeepEqual(cfg, cfg_copy) {
			t.Errorf("DeepCopy() = %v, want %v", cfg_copy, cfg)
		}
		// The experimental block must be deep-copied, not aliased.
		if cfg_copy.KernelExperimental == cfg.KernelExperimental {
			t.Error("DeepCopy aliased KernelExperimental pointer")
		}
		if cfg_copy.ClientQueryTimeout == cfg.ClientQueryTimeout {
			t.Error("DeepCopy aliased ClientQueryTimeout pointer")
		}
		*cfg_copy.ClientQueryTimeout = 9 * time.Second
		if *cfg.ClientQueryTimeout != 2*time.Second {
			t.Error("mutating the copy changed the original ClientQueryTimeout")
		}
		if cfg_copy.KernelExperimental.MaxConnections == cfg.KernelExperimental.MaxConnections {
			t.Error("DeepCopy aliased KernelExperimental MaxConnections pointer")
		}
		cfg_copy.KernelExperimental.TLSTrustedCertsPEM[0] = 'X'
		if cfg.KernelExperimental.TLSTrustedCertsPEM[0] == 'X' {
			t.Error("DeepCopy aliased the KernelExperimental CA byte slice")
		}
		cfg_copy.KernelExperimental.TLSClientCertPEM[0] = 'X'
		cfg_copy.KernelExperimental.TLSClientKeyPEM[0] = 'X'
		if cfg.KernelExperimental.TLSClientCertPEM[0] == 'X' ||
			cfg.KernelExperimental.TLSClientKeyPEM[0] == 'X' {
			t.Error("DeepCopy aliased the KernelExperimental mTLS byte slices")
		}
	})
}

func TestParseDSNWorkspaceRouting(t *testing.T) {
	const base = "token:secret@example.cloud.databricks.com:443/sql/1.0/warehouses/abc"
	for _, tc := range []struct {
		suffix   string
		wantPath string
	}{
		{"?o=123&", "?o=123"},
		{"%3Fo%3D123?", "?o=123"},
		{"?", ""},
	} {
		t.Run(tc.suffix, func(t *testing.T) {
			cfg, err := ParseDSN(base + tc.suffix + "catalog=main&ansi_mode=true")
			if err != nil {
				t.Fatal(err)
			}
			if want := "/sql/1.0/warehouses/abc" + tc.wantPath; cfg.HTTPPath != want {
				t.Errorf("HTTPPath = %q, want %q", cfg.HTTPPath, want)
			}
			if cfg.Catalog != "main" || !reflect.DeepEqual(cfg.SessionParams, map[string]string{"ansi_mode": "true"}) {
				t.Errorf("catalog = %q, session params = %v", cfg.Catalog, cfg.SessionParams)
			}
		})
	}
}
