package dbsql

import (
	"database/sql"
	"net/http"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// Closing a connection closes the body of its last response, the CloseSession response. Left open, it keeps the HTTP
// connection or stream busy and, with the client timeout, a goroutine of net/http waiting for it until the timeout.
func TestCloseSessionClosesTheLastResponseBody(t *testing.T) {
	state := &callState{}
	loadTestData(t, "GetResultSetMetadataNotStaging.json", &state.getResultSetMetadataResp)
	loadTestData(t, "OpenSessionSuccess.json", &state.openSessionResp)
	loadTestData(t, "CloseSessionSuccess.json", &state.closeSessionResp)
	loadTestData(t, "CloseOperationSuccess.json", &state.closeOperationResp)
	loadTestData(t, "ExecuteStatement1.json", &state.executeStatementResp)

	ts := getServer(state)
	defer ts.Close()
	u, err := url.Parse(ts.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)

	counter := &unclosedBodyCounter{base: http.DefaultTransport}
	connector, err := NewConnector(WithServerHostname("localhost"), WithPort(port), WithHTTPPath(""), WithTransport(counter))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	db.SetMaxIdleConns(0) // each connection is closed once its statement ends

	const sessions = 3
	for i := 0; i < sessions; i++ {
		require.NoError(t, db.Ping())
	}
	require.NoError(t, db.Close())
	require.Equal(t, sessions, state.closeSessionCalls)
	require.Zero(t, counter.open.Load(), "a response body left open after its session was closed")
}
