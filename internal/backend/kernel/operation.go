//go:build cgo && databricks_kernel

package kernel

/*
#include <stdlib.h>
#include "databricks_kernel.h"
*/
import "C"

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/databricks/databricks-sql-go/v2/driverctx"
	dbsqlerr "github.com/databricks/databricks-sql-go/v2/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/backend"
	dbsqlerrint "github.com/databricks/databricks-sql-go/v2/internal/errors"
	"github.com/databricks/databricks-sql-go/v2/internal/querytags"
	dbsqlrows "github.com/databricks/databricks-sql-go/v2/internal/rows"
)

// execute runs one statement to a terminal state on the blocking-execute path,
// with out-of-band cancellation from a watcher goroutine:
//  1. new_statement + set_sql
//  2. canceller_new BEFORE execute, so it can observe the server statement id
//  3. a watcher goroutine that fires the canceller on ctx.Done()
//  4. the selected synchronous execute entry point (inline/CloudFetch and
//     long-query polling all happen inside the kernel)
//  5. on the legacy path, drain the watcher before returning; on the explicit
//     client-timeout path, let an in-flight cancel finish in the background so
//     it cannot extend the client deadline
//
// Binds any query parameters (bindParams) before executing. With staging paths on
// ctx it also sets them as the statement's Volume directories, so the kernel runs
// the file transfer of a Volume PUT, GET or REMOVE inside execute.
func (k *KernelBackend) execute(ctx context.Context, req backend.ExecRequest) (backend.Operation, error) {
	// Log the SQL length, not the text: query bodies can carry PII/secrets in
	// WHERE/INSERT/SET, and this goes to stderr. Matches the driver's own
	// debuglog convention (conn.ExecContext logs sql.len=%d).
	klogCtx(ctx, "Execute sql.len=%d", len(req.Query))

	// Snapshot the immutable connector option once for this execution. Presence
	// selects the C entry point, so an explicit zero must remain distinguishable
	// from an omitted option.
	clientQueryTimeoutMs, err := configuredClientQueryTimeoutMilliseconds(k.cfg.ClientQueryTimeout)
	if err != nil {
		return &kernelOp{}, fmt.Errorf("kernel: invalid client query timeout: %w", err)
	}

	// Reject statement text with an interior NUL before touching the kernel: set_sql
	// takes a NUL-terminated C string with no length, so a NUL would silently
	// truncate the query (the same reason bound params are guarded by
	// checkParamValue). Fail loudly rather than run a shorter statement than Thrift.
	if err := checkQueryText(req.Query); err != nil {
		return &kernelOp{}, fmt.Errorf("kernel: %w", err)
	}

	var stmt *C.kernel_statement_t
	if err := call(func() C.KernelStatusCode {
		return C.kernel_session_new_statement(k.session, &stmt)
	}); err != nil {
		k.evictIfSessionFatal(err)
		return &kernelOp{}, fmt.Errorf("kernel: new_statement: %w", toStatementError(err))
	}

	sql := newCStr(req.Query)
	if err := call(func() C.KernelStatusCode {
		return C.kernel_statement_set_sql(stmt, sql.c)
	}); err != nil {
		sql.free()
		C.kernel_statement_close(stmt)
		k.evictIfSessionFatal(err)
		return &kernelOp{}, fmt.Errorf("kernel: set_sql: %w", toStatementError(err))
	}
	sql.free()

	// Bind parameters. The driver hands us backend.Param{Name, Type, Value}: the
	// value is already stringified, Type is the Databricks SQL type name, and a nil
	// Value is SQL NULL (Type "VOID"). Each maps 1:1 onto
	// kernel_statement_bind_parameter, which builds the SEA wire parameter directly
	// (name/ordinal + type + string), matching the Thrift path's toSparkParameters.
	if err := bindParams(stmt, req.Params); err != nil {
		C.kernel_statement_close(stmt)
		k.evictIfSessionFatal(err)
		return &kernelOp{}, fmt.Errorf("kernel: bind params: %w", toStatementError(err))
	}

	// Per-statement query tags from context — the same source and serializer the
	// Thrift backend uses; here the serialized wire string goes to the kernel's
	// per-statement setter instead of Thrift confOverlay. Empty/absent → skip.
	if queryTags := driverctx.QueryTagsFromContext(ctx); len(queryTags) > 0 {
		if serialized := querytags.Serialize(queryTags); serialized != "" {
			// Guard against an interior NUL before the length-less C setter
			// silently truncates it — same parity guard as set_sql/bind_parameter.
			if err := checkQueryTags(serialized); err != nil {
				C.kernel_statement_close(stmt)
				return &kernelOp{}, fmt.Errorf("kernel: %w", err)
			}
			tags := newCStr(serialized)
			err := call(func() C.KernelStatusCode {
				return C.kernel_statement_set_query_tags(stmt, tags.c)
			})
			tags.free()
			if err != nil {
				C.kernel_statement_close(stmt)
				k.evictIfSessionFatal(err)
				return &kernelOp{}, fmt.Errorf("kernel: set_query_tags: %w", toStatementError(err))
			}
		}
	}

	stagingPaths := driverctx.StagingPathsFromContext(ctx)
	if len(stagingPaths) != 0 {
		encoded, _ := json.Marshal(stagingPaths)
		paths := newCStr(string(encoded))
		err := call(func() C.KernelStatusCode {
			return C.kernel_statement_set_volume_allowed_paths(stmt, paths.c)
		})
		paths.free()
		if err != nil {
			C.kernel_statement_close(stmt)
			k.evictIfSessionFatal(err)
			return &kernelOp{}, fmt.Errorf("kernel: set_volume_allowed_paths: %w", toStatementError(err))
		}
	}

	// Detached canceller, obtained before execute so it observes the server
	// statement id the moment execute publishes it. Non-fatal on failure: proceed
	// without cancellation rather than failing the query.
	var canceller *C.kernel_statement_canceller_t
	if err := call(func() C.KernelStatusCode {
		return C.kernel_statement_canceller_new(stmt, &canceller)
	}); err != nil {
		klogCtx(ctx, "canceller_new failed (proceeding without cancel): %v", err)
		canceller = nil
	}

	// Watcher goroutine (only when there is both a cancellable ctx and a
	// canceller). The server publishes the statement id to the canceller's
	// inflight slot only when the initial POST returns — held up to the server's
	// inline wait even for a long query — so a cancel fired before that is
	// a no-op. Re-fire every 250ms after ctx.Done until the kernel reports the
	// cancel RPC was actually dispatched (dispatched=true, i.e. the id appeared
	// and the RPC went out), then stop: one real cancel is enough, and further
	// fires would only hammer the server. Falls back to firing until execute
	// returns (done) if the RPC never dispatches.
	done := make(chan struct{})
	var watcherWg sync.WaitGroup
	watcherOwnsCanceller := clientQueryTimeoutMs != nil && canceller != nil && ctx.Done() != nil
	if canceller != nil && ctx.Done() != nil {
		watcherWg.Add(1)
		go func() {
			defer watcherWg.Done()
			if watcherOwnsCanceller {
				// A cancel RPC can retry for minutes. The timeout-aware execute path
				// must be free to return while it finishes, so transfer ownership to
				// this goroutine and free only after the RPC is quiescent.
				defer C.kernel_statement_canceller_free(canceller)
			}
			select {
			case <-ctx.Done():
			case <-done:
				return
			}
			// Both ctx.Done() and done can be ready at once — execute just returned
			// and the ctx was cancelled in the same window — and select picks
			// randomly. If done is (also) closed, execute already completed, so skip
			// firing: a cancel here would be a spurious RPC against a terminal
			// statement (server no-op, but a wasted call + a misleading "cancelled"
			// entry in query history for a query that actually returned).
			select {
			case <-done:
				return
			default:
			}
			klogCtx(ctx, "ctx.Done (%v) → firing canceller (with retry until dispatched)", ctx.Err())
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			if fireCancel(ctx, canceller) {
				klogCtx(ctx, "cancel dispatched on first fire")
				return
			}
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					if fireCancel(ctx, canceller) {
						klogCtx(ctx, "cancel dispatched, watcher stopping")
						return
					}
				}
			}
		}()
	}

	// The one blocking call. inline vs CloudFetch and long-query polling are all
	// resolved inside the kernel; Go just waits here.
	var exec *C.kernel_executed_statement_t
	callContextID := registerCallContext(ctx)
	var resultsCtx context.Context
	var resultsCancel context.CancelFunc
	defer func() {
		if callContextID != 0 {
			if resultsCancel != nil {
				resultsCancel()
			}
			removeCallContext(callContextID)
		}
	}()
	execErr := callStatementExecuteID(callContextID, stmt, clientQueryTimeoutMs, &exec)
	if execErr == nil {
		resultsCtx, resultsCancel = detachedResultsContext(ctx)
		// Reader tasks capture this ID during execute. Rebind it before returning so
		// later result fetches keep values but not caller cancellation. A provider
		// already running at this boundary still holds the execute request context.
		// If it fails, inline prefetch surfaces a sticky error without auth retry.
		callContexts.Store(callContextID, resultsCtx)
	}

	// Preserve the legacy join contract when no client timeout was configured.
	// On the timeout-aware path the watcher owns the canceller and may outlive
	// this call, ensuring a blocked cancel RPC cannot delay the deadline result.
	finishCancelWatcher(done, &watcherWg, watcherOwnsCanceller, func() {
		if canceller != nil {
			C.kernel_statement_canceller_free(canceller)
		}
	})

	op := &kernelOp{backend: k, stmt: stmt, location: k.cfg.Location, decimalAsFloat: k.cfg.DecimalAsFloat,
		volumeTransfer: len(stagingPaths) != 0}
	if execErr != nil {
		// A session-fatal status (expired token, dropped/unavailable session) means
		// this conn is unusable: evict it so the pool doesn't hand it out again. This
		// runs BEFORE the ctx-cancelled branch below because a session-fatal failure
		// racing a ctx cancel is still session-fatal — skipping eviction there would
		// leave a dead conn marked valid in the pool. Eviction only flips the conn's
		// validity flag; it never turns the error into driver.ErrBadConn (the returned
		// error stays a plain toStatementError / ctx error), so database/sql discards
		// the conn without re-running the statement (no duplicate write).
		k.evictIfSessionFatal(execErr)
		// Surface the server query id from the error so failure telemetry fires:
		// there is no exec handle here, but a post-submit failure (e.g. a SQL
		// error) still carries a query id on the KernelError. conn gates
		// EXECUTE_STATEMENT on StatementID() != "", so without this a failed
		// kernel query records no metric while the same Thrift failure does.
		op.statementID = statementIDFromError(execErr)
		// Prefer the caller's ctx error when the ctx was cancelled (database/sql
		// convention). Wrap BOTH the ctx error and the kernel error so
		// errors.Is(err, context.Canceled/DeadlineExceeded) still matches (the
		// cancellation contract) AND the *KernelError stays reachable via errors.As —
		// otherwise a session-fatal failure racing a cancel would lose its
		// sqlstate/queryId, the one handle to what actually went wrong server-side.
		if ctx.Err() != nil {
			klogCtx(ctx, "Execute failed under cancelled ctx: kernelErr=%v ctxErr=%v", execErr, ctx.Err())
			op.close(false)
			return op, fmt.Errorf("kernel: execute cancelled: %w (kernel error: %w)", ctx.Err(), k.external.wrapProviderFailure(toStatementError(execErr)))
		}
		klogCtx(ctx, "Execute failed: %v", execErr)
		// We still return the PLAIN error (toStatementError, never ErrBadConn), so the
		// conn is discarded without database/sql re-running the statement.
		op.close(false)
		return op, fmt.Errorf("kernel: execute: %w", k.external.wrapProviderFailure(toStatementError(execErr)))
	}
	op.exec = exec
	op.callContextID, op.resultsCtx, op.resultsCancel = callContextID, resultsCtx, resultsCancel
	callContextID = 0 // The operation now owns the registered context.
	// Capture the modified-row count and server query id now, while exec is live —
	// the operation is closed (nulling exec) before these are read on the
	// ExecContext path, and the query-id pointer is only valid while exec lives.
	op.affectedRows = int64(C.kernel_executed_statement_num_modified_rows(exec))
	// A nil execErr means the statement reached a terminal state server-side (it
	// committed). We deliberately do NOT re-check ctx.Err() here to convert a
	// completed statement into a cancellation: for a non-idempotent DML that would
	// report a committed write as cancelled, and a caller treating cancellation as
	// retryable would double-write. This matches the Thrift path, which returns
	// success on completion with no post-completion ctx re-check. A cancel that
	// arrives before completion is still honored via the watcher → execErr branch
	// above; one that loses the race to a committed statement yields that statement's
	// result, same as Thrift.
	if qid := C.kernel_executed_statement_query_id(exec); qid != nil {
		op.statementID = C.GoString(qid) // deep-copies out of the borrowed C string
	}
	klogCtx(ctx, "Execute OK stmt=%p exec=%p affectedRows=%d statementID=%q", stmt, exec, op.affectedRows, op.statementID)
	return op, nil
}

func finishCancelWatcher(done chan struct{}, wg *sync.WaitGroup, detached bool, free func()) {
	close(done)
	if detached {
		return
	}
	wg.Wait()
	free()
}

// detachedResultsContext returns a cancelable context that keeps ctx's values but
// not its cancellation. Returning the cancel func from a helper keeps vet's
// lostcancel check from flagging the execute error paths, which never use it.
func detachedResultsContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(context.WithoutCancel(ctx))
}

// callStatementExecuteID keeps the compatibility split explicit: nil invokes the
// legacy API (and its existing 600s polling ceiling), while every configured
// value invokes the timeout-aware API. In particular, timeoutMs==0 means
// unlimited execution; it must not fall back to the legacy function.
func callStatementExecuteID(
	callContextID uint64,
	stmt *C.kernel_statement_t,
	timeoutMs *uint64,
	out **C.kernel_executed_statement_t,
) error {
	if timeoutMs == nil {
		return callWithContextID(callContextID, func() C.KernelStatusCode {
			return C.kernel_statement_execute(stmt, out)
		})
	}
	return callWithContextID(callContextID, func() C.KernelStatusCode {
		return C.kernel_statement_execute_with_timeout_ms(stmt, C.uint64_t(*timeoutMs), out)
	})
}

// tryStatementExecuteRoute lets tagged tests exercise the real C symbol routing
// with a null statement, avoiding a live session. The selected entry point is
// observable in the kernel's InvalidArgument message.
func tryStatementExecuteRoute(timeoutMs *uint64) error {
	var out *C.kernel_executed_statement_t
	return callStatementExecuteID(0, nil, timeoutMs, &out)
}

// bindParams binds the driver's backend.Param list onto the statement via the
// kernel's raw-param bind. Each Param is already stringified with its Databricks
// SQL type name; an empty Name is a positional param (ordinal assigned kernel-side
// in push order) and a nil Value is SQL NULL (Type "VOID"). Runs before execute,
// so the params are set on the fresh statement (set_sql clears any prior binds).
func bindParams(stmt *C.kernel_statement_t, params []backend.Param) error {
	for i, p := range params {
		// The positional/named + NULL/empty-string decision is the pure paramBindArg
		// (unit-tested under CGO_ENABLED=0 in bindparams_test.go); this loop only does
		// the C-string marshaling of that decision.
		a := paramBindArg(p)
		if err := checkParamValue(a); err != nil {
			return fmt.Errorf("param %d (name=%q type=%q): %w", i, p.Name, p.Type, err)
		}
		name := newCStrOrNull(a.name) // empty name → NULL → positional
		typ := newCStr(a.typ)
		val := newCStrOrNull("") // NULL pointer: the SQL-NULL wire form
		if !a.isNull {
			val = newCStr(a.value) // a real value (empty string included), never NULL
		}
		err := call(func() C.KernelStatusCode {
			return C.kernel_statement_bind_parameter(stmt, name.c, typ.c, val.c)
		})
		name.free()
		typ.free()
		val.free()
		if err != nil {
			return fmt.Errorf("param %d (name=%q type=%q): %w", i, p.Name, p.Type, err)
		}
		klog("bound param %d name=%q type=%q null=%v", i, p.Name, p.Type, a.isNull)
	}
	return nil
}

// kernelOp implements backend.Operation over a sync executed statement.
type kernelOp struct {
	// backend is the owning connection's backend, held so a session-fatal error on
	// the result-read path can evict the conn (markSessionDead), mirroring how the
	// Thrift thriftOperation holds its *Backend.
	backend       *KernelBackend
	stmt          *C.kernel_statement_t
	exec          *C.kernel_executed_statement_t
	closed        bool
	callContextID uint64
	resultsCtx    context.Context
	resultsCancel context.CancelFunc
	// affectedRows caches the raw C ABI count (-1 when unknown) before close nulls exec.
	affectedRows int64
	// statementID is the server query id, captured at execute time. Cached (not
	// read live) because kernel_executed_statement_query_id returns a pointer
	// borrowed from the exec handle, valid only while exec is alive — the same
	// lifetime discipline as affectedRows.
	statementID string
	// location renders DATE / TIMESTAMP values in the session time zone, matching
	// the Thrift path; nil means UTC. Carried onto the rows built by Results.
	location *time.Location
	// decimalAsFloat scans top-level DECIMAL to lossy float64 instead of exact
	// string (from Config.DecimalAsFloat). Carried onto the rows.
	decimalAsFloat bool
	// volumeTransfer is set when the statement carried Volume directories, so the
	// kernel already ran the transfer of a Volume statement.
	volumeTransfer bool
}

var _ backend.Operation = (*kernelOp)(nil)
var _ backend.AffectedRowsReporter = (*kernelOp)(nil)

// StatementID returns the server query id — captured at execute time on success,
// or from the KernelError on an execute failure (empty only when the server
// returned none). A non-empty id ungates EXECUTE_STATEMENT telemetry and drives
// QueryIdCallback, matching the Thrift path.
func (o *kernelOp) StatementID() string { return o.statementID }

// AffectedRows is the modified-row count for ExecContext. It returns the value
// cached at execute time, so it is correct even after the operation is closed
// (the ExecContext path closes the op before reading this).
func (o *kernelOp) AffectedRows() int64 {
	return normalizeAffectedRows(o.affectedRows)
}

func (o *kernelOp) AffectedRowsKnown() bool {
	return o.affectedRows >= 0
}

// Results builds the driver.Rows over the executed statement's result stream.
// On the query path the returned Rows owns closing the server-side operation.
func (o *kernelOp) Results(ctx context.Context, callbacks *dbsqlrows.TelemetryCallbacks) (driver.Rows, error) {
	if o.exec == nil {
		return nil, fmt.Errorf("kernel: no executed statement")
	}
	var stream *C.kernel_result_stream_t
	if err := callWithContextID(o.callContextID, func() C.KernelStatusCode {
		return C.kernel_executed_statement_get_result_stream(o.exec, &stream)
	}); err != nil {
		// No Rows is returned to own teardown, and the query path does not call
		// Operation.Close on a Results error — so close the handles here to avoid
		// leaking the statement / executed handle (and its server operation).
		o.backend.evictIfSessionFatal(err)
		o.close(true)
		return nil, fmt.Errorf("kernel: get_result_stream: %w", o.backend.external.wrapProviderFailure(toStatementError(err)))
	}
	return newKernelRows(ctx, o, stream, callbacks)
}

// IsStaging reports a Volume PUT, GET or REMOVE that ran without staging paths on
// ctx, so no file moved; conn.execStagingOperation then reports the missing
// staging context, as on Thrift.
func (o *kernelOp) IsStaging(ctx context.Context) (bool, error) {
	if o.exec == nil || o.volumeTransfer {
		return false, nil
	}
	var marked C.bool
	err := call(func() C.KernelStatusCode {
		return C.kernel_executed_statement_is_volume_operation(o.exec, &marked)
	})
	return bool(marked), err
}

// Close best-effort closes the executed statement and its statement handle. It is
// idempotent (a second call, or a call after Rows.Close already tore the
// operation down, is a no-op) per the backend.Operation contract. closed reports
// whether a close was actually issued.
func (o *kernelOp) Close(ctx context.Context) (bool, error) {
	return o.close(false)
}

// close is the shared idempotent teardown used by both Operation.Close and
// Rows.Close. Closing the executed handle first, then the statement, matches the
// C ABI teardown order (result stream is closed by Rows before this runs). Waiting
// reports the server close error after releasing the query context and handles.
func (o *kernelOp) close(wait bool) (bool, error) {
	if o.closed {
		return false, nil
	}
	o.closed = true
	// Report closed=true only when there was actually a handle to tear down. A
	// handle-less op (e.g. the &kernelOp{} returned on the bound-params error
	// path) reaches here via conn.ExecContext's unconditional Close; returning
	// true would record a phantom CLOSE_STATEMENT for a statement that never hit
	// the server. Matches the backend.Operation contract (closed=false when the
	// operation had no handle) and the Thrift backend's !hasHandle() behavior.
	didClose := o.exec != nil || o.stmt != nil
	var closeErr error
	if o.exec != nil {
		if wait {
			// Await the server close while the query context is still registered.
			closeErr = callWithContextID(o.callContextID, func() C.KernelStatusCode {
				return C.kernel_executed_statement_close_wait(o.exec)
			})
		} else {
			C.kernel_executed_statement_close(o.exec)
		}
		o.exec = nil
	}
	if o.resultsCancel != nil {
		o.resultsCancel()
	}
	if o.callContextID != 0 {
		removeCallContext(o.callContextID)
		o.callContextID = 0
	}
	if o.stmt != nil {
		C.kernel_statement_close(o.stmt)
		o.stmt = nil
	}
	klog("kernelOp closed (didClose=%v)", didClose)
	if closeErr != nil {
		o.backend.evictIfSessionFatal(closeErr)
		return didClose, fmt.Errorf("kernel: close: %w", o.backend.external.wrapProviderFailure(toStatementError(closeErr)))
	}
	return didClose, nil
}

// ExecutionError wraps cause as the driver's execution error so it satisfies the
// same public contract as the Thrift path: errors.Is(err, dbsqlerr.ExecutionError)
// matches, and errors.As(err, &dbExecErr) exposes SqlState()/QueryId() — the recipe
// documented in doc.go. The kernel carries both sqlState and the server query id in
// its own *KernelError (not a Thrift TGetOperationStatusResp), so pull both out and
// hand them to NewExecutionErrorWithState, keeping the *KernelError as the cause so
// its detail stays reachable via Unwrap.
//
// This is exclusively the post-submission (execute / result-read) error path, so it
// deliberately does NOT surface the kernel's Retryable flag: like the Thrift path
// (which always builds a non-retryable execution error here), a failure seen after
// the statement was sent may have already committed a non-idempotent
// INSERT/UPDATE/MERGE server-side, and an app keying retry on IsRetryable() would
// re-run it → silent double write. This mirrors toStatementError, which refuses
// driver.ErrBadConn for the same reason. Connect-phase failures — where the kernel's
// retryable signal IS safe — go through toConnError, not here.
func (o *kernelOp) ExecutionError(ctx context.Context, cause error) error {
	if cause == nil {
		return nil
	}
	sqlState, queryID := "", ""
	var ke *KernelError
	if errors.As(cause, &ke) {
		sqlState, queryID = ke.SQLState, ke.QueryID
	}
	return dbsqlerrint.NewExecutionErrorWithState(ctx, dbsqlerr.ErrQueryExecution, cause, queryID, sqlState)
}
