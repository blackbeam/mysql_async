// Copyright (c) 2016 Anatoly Ikorsky
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use futures_core::{future::BoxFuture, Stream as FuturesStream};
use futures_util::FutureExt;

use mysql_common::{
    auth,
    constants::{
        CursorType, MariadbCapabilities, StmtBulkExecuteFlags, DEFAULT_MAX_ALLOWED_PACKET,
    },
    crypto::MariaDbZeroConfigCheck,
    packets::{
        AuthPlugin, BulkExecuteError, BulkExecuteRequest, BulkExecuteRequestBuilder, BulkParam,
        ComStmtReset, ComStmtSendLongData, ErrPacket, LongDataMode, LongDataParam, OkPacket,
        StmtExecuteError, StmtExecuteRequest, StmtExecuteRequestBuilder, StmtParam,
    },
    param::{Param, ParamData, ParamType, ServerFlavor},
    params::Params,
    row::Row,
    value::Value,
};

use std::{
    borrow::Cow,
    collections::HashMap,
    fmt,
    future::Future,
    mem::{self, replace},
    pin::Pin,
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{
    buffer_pool::PooledBuf,
    conn::{pool::Pool, stmt_cache::StmtCache},
    consts::{CapabilityFlags, Command, StatusFlags},
    error::*,
    io::Stream,
    opts::Opts,
    queryable::{
        query_result::{QueryResult, ResultSetMeta},
        stmt::{
            BulkResultStream, BulkStreamOptions, ExecStreamOptions, Statement, StmtParamEntry,
            StmtParams, StmtResultStream,
        },
        transaction::TxStatus,
        BinaryProtocol, Queryable, TextProtocol,
    },
    ChangeUserOpts, InfileData, OptsBuilder,
};

#[cfg(feature = "binlog")]
pub mod binlog_stream;
mod exchange;

#[cfg(test)]
mod exchange_tests;

#[cfg(test)]
mod metadata_bounds_tests;

pub mod pool;

pub(crate) use self::exchange::Exchange;
pub mod stmt_cache;

const DEFAULT_WAIT_TIMEOUT: usize = 28800;

/// `ER_UNKNOWN_STMT_HANDLER`; `COM_STMT_RESET` reports it for a closed statement.
const ER_UNKNOWN_STMT_HANDLER: u16 = 1243;

type AuthState = (
    AuthContext,
    auth::plugins::AuthProc,
    auth::plugins::Response,
);

struct AuthContext {
    pass: Vec<u8>,
    is_ipc_transport: bool,
    is_tls_transport: bool,
    scramble: Vec<u8>,
    server_key_pem: Option<Vec<u8>>,
}

impl auth::plugins::Context for &'_ AuthContext {
    fn pass(&self) -> &[u8] {
        &self.pass
    }

    fn is_ipc_transport(&self) -> bool {
        self.is_ipc_transport
    }

    fn is_tls_transport(&self) -> bool {
        self.is_tls_transport
    }

    fn scramble(&self) -> &[u8] {
        &self.scramble
    }

    fn server_key_pem(&self) -> Option<&[u8]> {
        self.server_key_pem.as_deref()
    }
}

/// Owns a connection during cleanup or disconnect and discards its transport if the operation is
/// cancelled or unwinds. It never spawns cleanup from a destructor.
struct ConnFinalizer(Option<Conn>);

impl ConnFinalizer {
    fn recover(mut self) -> Conn {
        self.0.take().unwrap()
    }
}

impl Drop for ConnFinalizer {
    fn drop(&mut self) {
        if let Some(mut conn) = self.0.take() {
            conn.inner.stream = None;
        }
    }
}

/// Helper that asynchronously disconnects the given connection on the default tokio executor.
fn disconnect(conn: Conn) {
    // Keep the finalizer alongside the future from the start: if the task is dropped before its
    // first poll, dropping the captured `Conn` must not try to spawn cleanup again.
    let guard = ConnFinalizer(Some(conn));
    if std::thread::panicking() {
        drop(guard);
        return;
    }

    // Server will report broken connection if spawn fails.
    // this might fail if, say, the runtime is shutting down, but we've done what we could
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(async move {
                let mut guard = guard;
                if let Some(conn) = guard.0.as_mut() {
                    if conn.cleanup_in_place().await.is_ok() {
                        let _ = conn.disconnect_in_place().await;
                    } else {
                        conn.inner.stream = None;
                    }
                }
            });
        }
        Err(_) => {
            drop(guard);
        }
    }
}

/// Pending result set.
#[derive(Debug, Clone)]
pub(crate) enum PendingResult {
    /// There is a pending result set.
    Pending(ResultSetMeta),
    /// Result set metadata was taken but not yet consumed.
    Taken(Arc<ResultSetMeta>),
}

/// Long data that was sent but is not consumed by `COM_STMT_EXECUTE` yet.
#[derive(Debug, Clone)]
struct PendingLongData {
    stmt_id: u32,
    /// Parameter indices with long data sent, sorted and deduplicated.
    params: Vec<u16>,
}

/// Mysql connection
struct ConnInner {
    stream: Option<Stream>,
    id: u32,
    is_mariadb: bool,
    version: (u16, u16, u16),
    socket: Option<String>,
    capabilities: CapabilityFlags,
    mariadb_capabilities: MariadbCapabilities,
    status: StatusFlags,
    last_ok_packet: Option<OkPacket<'static>>,
    last_err_packet: Option<mysql_common::packets::ServerError<'static>>,
    handshake_complete: bool,
    pool: Option<Pool>,
    pending_result: std::result::Result<Option<PendingResult>, ServerError>,
    /// Long data that was sent but is not consumed by `COM_STMT_EXECUTE` yet.
    pending_long_data: Option<PendingLongData>,
    tx_status: TxStatus,
    reset_upon_returning_to_a_pool: bool,
    opts: Opts,
    ttl_deadline: Option<Instant>,
    last_io: Instant,
    wait_timeout: Duration,
    stmt_cache: StmtCache,
    nonce: Vec<u8>,
    zero_config_check: Option<Arc<Mutex<Option<MariaDbZeroConfigCheck>>>>,
    auth_plugin: AuthPlugin<'static>,

    // Cached public server key used for RSA-based key exchange by the caching_sha2_password plugin.
    server_key_pem: Option<Option<Vec<u8>>>,

    active_since: Instant,
    /// One-time connection-level infile handler.
    infile_handler:
        Option<Pin<Box<dyn Future<Output = crate::Result<InfileData>> + Send + Sync + 'static>>>,
}

impl fmt::Debug for ConnInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conn")
            .field("connection id", &self.id)
            .field("server version", &self.version)
            .field("pool", &self.pool)
            .field("pending_result", &self.pending_result)
            .field("tx_status", &self.tx_status)
            .field("stream", &self.stream)
            .field("options", &self.opts)
            .field("server_key_pem", &self.server_key_pem)
            .field("auth_plugin", &self.auth_plugin)
            .field("capabilities", &self.capabilities)
            .field("mariadb_capabilities", &self.mariadb_capabilities)
            .finish()
    }
}

impl ConnInner {
    /// Constructs an empty connection.
    fn empty(opts: Opts) -> ConnInner {
        let ttl_deadline = opts.pool_opts().new_connection_ttl_deadline();
        ConnInner {
            capabilities: CapabilityFlags::empty(),
            mariadb_capabilities: MariadbCapabilities::empty(),
            status: StatusFlags::empty(),
            last_ok_packet: None,
            last_err_packet: None,
            handshake_complete: false,
            stream: None,
            is_mariadb: false,
            version: (0, 0, 0),
            id: 0,
            pending_result: Ok(None),
            pending_long_data: None,
            pool: None,
            tx_status: TxStatus::None,
            last_io: Instant::now(),
            wait_timeout: Duration::from_secs(0),
            stmt_cache: StmtCache::new(opts.stmt_cache_size()),
            socket: opts.socket().map(Into::into),
            opts,
            ttl_deadline,
            nonce: Vec::default(),
            zero_config_check: None,
            auth_plugin: AuthPlugin::MysqlNativePassword,
            server_key_pem: None,
            infile_handler: None,
            reset_upon_returning_to_a_pool: false,
            active_since: Instant::now(),
        }
    }

    /// Returns mutable reference to a connection stream.
    ///
    /// Returns `DriverError::ConnectionClosed` if there is no stream.
    fn stream_mut(&mut self) -> Result<&mut Stream> {
        self.stream
            .as_mut()
            .ok_or_else(|| DriverError::ConnectionClosed.into())
    }

    #[cfg(test)]
    fn stream_ref(&self) -> Result<&Stream> {
        self.stream
            .as_ref()
            .ok_or_else(|| DriverError::ConnectionClosed.into())
    }
}

/// MySql server connection.
#[derive(Debug)]
pub struct Conn {
    inner: Box<ConnInner>,
    #[cfg(test)]
    zero_config_tls: bool,
}

/// Executor for a prepared statement with long data support.
///
/// Holds `&mut Conn`, so other commands cannot interleave with long data streaming.
/// Created by [`Conn::exec_prepared_with`]. Dropping it without executing leaves pending long
/// data; the next command resets it.
pub struct PreparedExecutor<'a> {
    conn: &'a mut Conn,
    stmt: &'a Statement,
    builder: StmtExecuteRequestBuilder,
    /// Parameter indices sent via `COM_STMT_SEND_LONG_DATA`.
    long_data: Vec<u16>,
}

impl<'a> PreparedExecutor<'a> {
    /// Sends a chunk for `param`.
    ///
    /// Empty chunks are sent as-is. Chunks for different parameters may be interleaved.
    pub async fn send(&mut self, param: u16, chunk: &[u8]) -> Result<()> {
        if param >= self.stmt.num_params() {
            return Err(DriverError::Stmt(StmtError::InvalidParamIndex {
                index: param,
                count: self.stmt.num_params(),
            })
            .into());
        }

        self.conn.send_long_data(self.stmt, param, chunk).await?;

        if !self.long_data.contains(&param) {
            self.long_data.push(param);
        }

        Ok(())
    }

    /// Builds and executes the request.
    ///
    /// Parameters sent via [`PreparedExecutor::send`] are replaced with
    /// `StmtParam::external_long_data`, preserving their logical types; their inline values are
    /// discarded. Passing a `NULL` or a raw parameter for such an index is an error.
    ///
    /// Pass [`StmtParams`] to attach named query attributes; they require a negotiated
    /// `CLIENT_QUERY_ATTRIBUTES` capability and cannot use long data.
    pub async fn execute<'p, P>(self, params: P) -> Result<QueryResult<'a, 'static, BinaryProtocol>>
    where
        P: Into<StmtParams<'p>>,
    {
        self.execute_impl(params.into()).await
    }

    async fn execute_impl<'p>(
        self,
        params: StmtParams<'p>,
    ) -> Result<QueryResult<'a, 'static, BinaryProtocol>> {
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = self.conn.id(),
            mysql_async.statement.id = self.stmt.id(),
            mysql_async.query.params = tracing::field::Empty,
        );
        #[cfg(feature = "tracing")]
        if tracing::span_enabled!(tracing::Level::DEBUG) {
            // The params may contain sensitive data. Restrict to DEBUG.
            span.record(
                "mysql_async.query.params",
                params.params_sql(usize::from(self.stmt.num_params())),
            );
        }

        let fut = async {
            let PreparedExecutor {
                conn,
                stmt,
                builder,
                long_data,
            } = self;

            let request = match conn
                .prepare_execute(stmt, builder, &long_data, params)
                .await
            {
                Ok(request) => request,
                Err(err) => {
                    // The request was refused or its long-data send failed. Always clear pending
                    // data; if the transport is already lost, cleanup cannot replace the primary
                    // error with a ConnectionClosed from the secondary attempt.
                    let _ = conn.reset_pending_long_data().await;
                    return Err(err);
                }
            };

            let long_data = request.long_data_params().to_vec();
            let body = request.into_body();
            conn.exec_prepared_body(stmt, body, long_data, false).await
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await
    }
}

/// A validated prepared-statement execute request with its pending long-data chunks.
pub(crate) struct PreparedExecute<'p> {
    request: StmtExecuteRequest,
    chunk_size: usize,
    long_chunks: Vec<LongDataParam<'p>>,
}

impl<'p> PreparedExecute<'p> {
    /// Builds a validated execute request without doing any I/O.
    ///
    /// Auto/Always long-data parameters are collected so the caller can send their chunks only
    /// after all parameters are validated and the request is built and validated.
    pub(crate) fn new(
        conn: &Conn,
        stmt: &Statement,
        mut builder: StmtExecuteRequestBuilder,
        long_data: &[u16],
        params: StmtParams<'p>,
    ) -> Result<Self> {
        let num_params = usize::from(stmt.num_params());
        let mut entries = params.into_entries();

        if entries.len() < num_params {
            return Err(StmtExecuteError::ParamCountMismatch {
                expected: num_params,
                actual: entries.len(),
            }
            .into());
        }

        mark_long_data_entries(&mut entries[..num_params], long_data)?;

        let chunk_size = builder.chunk_size();
        let mut long_chunks = Vec::new();

        for (index, entry) in entries.into_iter().enumerate() {
            let (name, param) = entry.into_parts();
            let long = match name {
                Some(name) => builder.add_named_param(name, param)?,
                None => builder.add_param(param)?,
            };

            if let Some(long) = long {
                if long.param().long_data_policy() == LongDataMode::External {
                    continue;
                }
                if index >= num_params {
                    return Err(StmtExecuteError::AttributeWithLongData {
                        index: long.index() as usize,
                    }
                    .into());
                }
                long_chunks.push(long);
            }
        }

        let request = builder.build(stmt.id())?;
        conn.validate_prepared(stmt, &request)?;
        Ok(Self {
            request,
            chunk_size,
            long_chunks,
        })
    }

    pub(crate) async fn send_long_data(&self, conn: &mut Conn, stmt: &Statement) -> Result<()> {
        for long in &self.long_chunks {
            let index = long.index();
            for chunk in long.chunks(self.chunk_size) {
                conn.send_long_data(stmt, index, chunk).await?;
            }
        }
        Ok(())
    }

    pub(crate) fn into_request(self) -> StmtExecuteRequest {
        self.request
    }
}

fn mark_long_data_entries(entries: &mut [StmtParamEntry<'_>], long_data: &[u16]) -> Result<()> {
    for &index in long_data {
        let Some(entry) = entries.get_mut(index as usize) else {
            return Err(DriverError::Stmt(StmtError::InvalidParamIndex {
                index,
                count: entries.len() as u16,
            })
            .into());
        };
        let param = entry.param_mut();

        if matches!(param.as_ref().data(), ParamData::Null) {
            return Err(StmtExecuteError::NullWithLongData {
                index: index as usize,
            }
            .into());
        }

        let Some(ty) = param.as_ref().param_type() else {
            return Err(StmtExecuteError::RawWithLongData {
                index: index as usize,
            }
            .into());
        };

        *param = StmtParam::external_long_data(ty);
    }

    Ok(())
}
impl Conn {
    /// Runs one protocol exchange owned by this connection.
    ///
    /// The transport is taken before `f` starts and is restored only when the returned
    /// `Result` is resolved and allowed to complete (see [`finish_exchange`]).
    ///
    /// This does not clean dirty state. Call [`Conn::exchange_clean`] at the boundary of a
    /// user-visible command, or [`Conn::clean_dirty_except`] first when pending long data must
    /// be kept.
    pub(crate) async fn exchange_unchecked<T, F>(&mut self, f: F) -> Result<T>
    where
        F: for<'a, 'b> AsyncFnOnce(&'a mut Exchange<'b>) -> Result<T>,
    {
        let mut exchange = self.begin_exchange()?;
        let result = f(&mut exchange).await;
        exchange.finish(result)
    }

    /// Cleans dirty state and then runs one protocol exchange.
    ///
    /// Use this at the start of a user-visible command. Use
    /// [`Conn::exchange_unchecked`] only as a continuation of an operation that already
    /// cleaned up.
    pub(crate) async fn exchange_clean<T, F>(&mut self, f: F) -> Result<T>
    where
        F: for<'a, 'b> AsyncFnOnce(&'a mut Exchange<'b>) -> Result<T>,
    {
        self.clean_dirty().await?;
        self.exchange_unchecked(f).await
    }

    /// Builds the execute request and sends its long-data chunks.
    async fn prepare_execute<'p>(
        &mut self,
        stmt: &Statement,
        builder: StmtExecuteRequestBuilder,
        long_data: &[u16],
        params: StmtParams<'p>,
    ) -> Result<StmtExecuteRequest> {
        let prepared = PreparedExecute::new(&*self, stmt, builder, long_data, params)?;
        prepared.send_long_data(self, stmt).await?;
        Ok(prepared.into_request())
    }

    /// Executes `COM_PING`.
    pub(crate) async fn run_ping(&mut self) -> Result<()> {
        #[cfg(feature = "tracing")]
        let span = tracing::debug_span!("mysql_async::ping", mysql_async.connection.id = self.id());

        let fut = async {
            self.exchange_clean(async |exchange| {
                exchange
                    .write_command_data_and_read_ok(Command::COM_PING, &[])
                    .await
            })
            .await
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await
    }

    /// Executes a text query and leaves its result set pending.
    pub(crate) async fn run_query<L: crate::tracing_utils::TracingLevel>(
        &mut self,
        query: &[u8],
    ) -> Result<()> {
        #[cfg(feature = "tracing")]
        let span = {
            let span = create_span!(
                L::LEVEL,
                "mysql_async::query",
                mysql_async.connection.id = self.id(),
                mysql_async.query.sql = tracing::field::Empty,
            );
            if tracing::span_enabled!(tracing::Level::DEBUG) {
                span.record(
                    "mysql_async.query.sql",
                    String::from_utf8_lossy(query).as_ref(),
                );
            }
            span
        };
        #[cfg(feature = "tracing")]
        let fut = async move {
            let result = self.run_query_inner(query).await;
            result
        };
        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);
        #[cfg(not(feature = "tracing"))]
        let fut = self.run_query_inner(query);
        fut.await
    }

    async fn run_query_inner(&mut self, query: &[u8]) -> Result<()> {
        self.exchange_clean(async |exchange| exchange.query_unchecked(query).await)
            .await
    }

    /// Executes a text query without cleaning dirty state first and drops its result.
    ///
    /// Used by connection maintenance commands (for example implicit ROLLBACK) after the caller
    /// already performed the required cleanup.
    async fn run_query_unchecked(&mut self, query: &[u8]) -> Result<()> {
        #[cfg(feature = "tracing")]
        let span = {
            let span = tracing::info_span!(
                "mysql_async::query",
                mysql_async.connection.id = self.id(),
                mysql_async.query.sql = tracing::field::Empty,
            );
            if tracing::span_enabled!(tracing::Level::DEBUG) {
                // The query may contain sensitive data. Restrict to DEBUG.
                span.record(
                    "mysql_async.query.sql",
                    String::from_utf8_lossy(query).as_ref(),
                );
            }
            span
        };

        let fut = self.exchange_unchecked(async |exchange| exchange.query_unchecked(query).await);

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await?;
        self.drop_result().await
    }

    /// Executes `COM_STMT_RESET` and consumes its OK response.
    pub(crate) async fn reset_statement(&mut self, stmt_id: u32) -> Result<()> {
        self.exchange_unchecked(async |exchange| {
            exchange
                .write_command_and_read_ok(&ComStmtReset::new(stmt_id))
                .await
        })
        .await
    }
}

impl Conn {
    /// Returns connection identifier.
    pub fn id(&self) -> u32 {
        self.inner.id
    }

    /// Returns the client-side `max_allowed_packet` limit.
    ///
    /// This is the limit used for whole command packets, including the command byte.
    pub fn max_allowed_packet(&self) -> usize {
        self.inner
            .stream
            .as_ref()
            .map(|stream| stream.get_max_allowed_packet())
            .unwrap_or(DEFAULT_MAX_ALLOWED_PACKET)
    }

    /// Returns the server flavor used for parameter type mapping.
    pub fn server_flavor(&self) -> ServerFlavor {
        if self.inner.is_mariadb {
            ServerFlavor::MariaDb
        } else {
            ServerFlavor::MySql
        }
    }

    /// Returns a builder/executor for a prepared statement.
    ///
    /// Unlike [`Queryable::exec`], this gives you control on how statement parameters typed
    /// and transferred to the server.
    ///
    /// This call will reset the statement in case of a stale _long data_.
    pub async fn exec_prepared_with<'a>(
        &'a mut self,
        stmt: &'a Statement,
    ) -> Result<PreparedExecutor<'a>> {
        self.validate_statement(stmt)?;
        // Keep this statement's pending long data for the reset below, but clean result sets,
        // transactions and long data of other statements.
        self.clean_dirty_except(Some(stmt.id())).await?;

        if self
            .inner
            .pending_long_data
            .as_ref()
            .is_some_and(|pending| pending.stmt_id == stmt.id())
        {
            self.reset_statement(stmt.id()).await?;
            self.inner.pending_long_data = None;
        }

        let flavor = self.server_flavor();
        let builder = self.stmt_execute_builder(stmt)?.server_flavor(flavor);
        Ok(PreparedExecutor {
            conn: self,
            stmt,
            builder,
            long_data: Vec::new(),
        })
    }

    /// Executes one pre-built `COM_STMT_BULK_EXECUTE` batch.
    ///
    /// This is a low-level primitive; prefer [`crate::Queryable::exec_bulk_stream`] for
    /// automatic batching and unit results.
    pub async fn exec_bulk<'a>(
        &'a mut self,
        stmt: &'a Statement,
        request: BulkExecuteRequest,
    ) -> Result<QueryResult<'a, 'static, BinaryProtocol>> {
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = self.id(),
            mysql_async.statement.id = stmt.id(),
            mysql_async.query.params = tracing::field::Empty,
        );

        let fut = async {
            self.validate_statement(stmt)?;
            self.ensure_bulk_supported()?;

            if stmt.num_params() == 0 {
                return Err(DriverError::Stmt(StmtError::BulkNoParams).into());
            }
            if request.row_count() == 0 {
                return Err(StmtError::Bulk(BulkExecuteError::NoRows).into());
            }
            if request.arity() != usize::from(stmt.num_params()) {
                return Err(StmtExecuteError::ParamCountMismatch {
                    expected: usize::from(stmt.num_params()),
                    actual: request.arity(),
                }
                .into());
            }
            if request
                .flags()
                .contains(StmtBulkExecuteFlags::SEND_UNIT_RESULTS)
            {
                self.ensure_bulk_unit_results_supported()?;
            }

            let body = request.into_body(stmt.id());
            let needed = body.len();
            let limit = self.max_allowed_packet();
            if needed > limit {
                return Err(StmtError::Bulk(BulkExecuteError::PacketSizeTooSmall {
                    needed,
                    limit,
                })
                .into());
            }

            self.exchange_clean(async |exchange| {
                exchange
                    .execute_binary_unchecked(stmt, crate::buffer_pool::PooledBuf::from_vec(body))
                    .await
            })
            .await?;
            Ok(QueryResult::new(self))
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await
    }

    pub(crate) fn exec_bulk_stream_impl<'a, S>(
        &'a mut self,
        stmt: &'a Statement,
        stream: S,
        options: BulkStreamOptions,
    ) -> BoxFuture<'a, Result<BulkResultStream<'a>>>
    where
        S: FuturesStream<Item = Result<Vec<BulkParam<'a>>>> + Send + 'a,
    {
        async move {
            self.validate_statement(stmt)?;
            self.ensure_bulk_supported()?;
            if stmt.num_params() == 0 {
                return Err(DriverError::Stmt(StmtError::BulkNoParams).into());
            }
            if options.unit_results {
                self.ensure_bulk_unit_results_supported()?;
            }

            self.clean_dirty().await?;
            Ok(BulkResultStream::new(self, stmt, stream, options))
        }
        .boxed()
    }

    fn ensure_bulk_supported(&self) -> Result<()> {
        if self.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS) {
            Ok(())
        } else {
            Err(DriverError::Stmt(StmtError::BulkNotSupported).into())
        }
    }

    fn ensure_bulk_unit_results_supported(&self) -> Result<()> {
        if self.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_BULK_UNIT_RESULTS) {
            Ok(())
        } else {
            Err(DriverError::Stmt(StmtError::BulkUnitResultsNotSupported).into())
        }
    }

    /// Sends a chunk of long data for the given parameter.
    /// Chunks for different parameters may be interleaved.
    ///
    /// Used in conjunction with [`Conn::exec_prepared`].
    ///
    /// **This is a low-level primitive**: it leaves pending long data for the next execute or command
    /// and does not track parameters for automatic `External` marking. Prefer
    /// [`Conn::exec_prepared_with`] and [`PreparedExecutor::send`].
    ///
    /// `COM_STMT_SEND_LONG_DATA` has no response; errors are reported by the following execute.
    /// Empty `data` is sent as one empty chunk so that the server enters the long-data state.
    pub(crate) async fn send_long_data(
        &mut self,
        stmt: &Statement,
        param: u16,
        data: &[u8],
    ) -> Result<()> {
        self.validate_statement(stmt)?;

        if param >= stmt.num_params() {
            return Err(DriverError::Stmt(StmtError::InvalidParamIndex {
                index: param,
                count: stmt.num_params(),
            })
            .into());
        }

        self.clean_dirty_except(Some(stmt.id())).await?;

        let max_allowed_packet = self.max_allowed_packet();
        let chunk_size = max_allowed_packet.saturating_sub(7);
        if chunk_size == 0 {
            return Err(StmtExecuteError::PacketSizeTooSmall {
                value: max_allowed_packet,
            }
            .into());
        }

        {
            let pending = self
                .inner
                .pending_long_data
                .get_or_insert_with(|| PendingLongData {
                    stmt_id: stmt.id(),
                    params: Vec::new(),
                });
            if !pending.params.contains(&param) {
                pending.params.push(param);
                pending.params.sort_unstable();
            }
        }

        self.exchange_unchecked(async |exchange| {
            if data.is_empty() {
                exchange
                    .write_command_unchecked(&ComStmtSendLongData::new(stmt.id(), param, &[]))
                    .await?;
            } else {
                for chunk in data.chunks(chunk_size) {
                    exchange
                        .write_command_unchecked(&ComStmtSendLongData::new(stmt.id(), param, chunk))
                        .await?;
                }
            }
            Ok(())
        })
        .await
    }

    /// Executes the prepared request.
    ///
    /// This is a low-level primitive for requests built outside the driver. Prefer
    /// [`Conn::exec_prepared_with`] for typed parameters and automatic long-data bookkeeping.
    ///
    /// The request body is sent as is. Every parameter listed in
    /// [`StmtExecuteRequest::long_data_params`] must have its data sent beforehand via
    /// [`Conn::send_long_data`]; this method does not send long-data chunks.
    #[cfg(test)]
    pub(crate) async fn exec_prepared<'a>(
        &'a mut self,
        stmt: &'a Statement,
        request: StmtExecuteRequest,
    ) -> Result<QueryResult<'a, 'static, BinaryProtocol>> {
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = self.id(),
            mysql_async.statement.id = stmt.id(),
            mysql_async.query.params = tracing::field::Empty,
        );

        let fut = async {
            self.validate_prepared(stmt, &request)?;
            let long_data = request.long_data_params().to_vec();
            let body = request.into_body();
            self.exec_prepared_body(stmt, body, long_data, false).await
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await
    }
    pub(crate) fn exec_prepared_stream_impl<'a, S>(
        &'a mut self,
        stmt: &'a Statement,
        stream: S,
        options: ExecStreamOptions,
    ) -> BoxFuture<'a, Result<StmtResultStream<'a>>>
    where
        S: FuturesStream<Item = Result<crate::queryable::stmt::StmtParams<'a>>> + Send + 'a,
    {
        async move {
            self.validate_statement(stmt)?;
            self.clean_dirty().await?;

            StmtResultStream::new(self, stmt, stream, options)
        }
        .boxed()
    }

    pub(crate) fn validate_statement(&self, stmt: &Statement) -> Result<()> {
        if stmt.connection_id() != self.id() {
            return Err(DriverError::Stmt(StmtError::FromDifferentConnection {
                statement_connection: stmt.connection_id(),
                connection: self.id(),
            })
            .into());
        }
        Ok(())
    }

    pub(crate) fn validate_prepared(
        &self,
        stmt: &Statement,
        request: &StmtExecuteRequest,
    ) -> Result<()> {
        self.validate_statement(stmt)?;

        let actual_stmt_id = request
            .body()
            .get(1..5)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0);
        if actual_stmt_id != stmt.id() {
            return Err(StmtExecuteError::StatementMismatch {
                expected: stmt.id(),
                actual: actual_stmt_id,
            }
            .into());
        }

        let expected_params = usize::from(stmt.num_params());
        let actual_params = request.metadata().len();
        if actual_params < expected_params {
            return Err(StmtExecuteError::ParamCountMismatch {
                expected: expected_params,
                actual: actual_params,
            }
            .into());
        }
        if actual_params > expected_params && !self.query_attributes_enabled() {
            return Err(StmtExecuteError::QueryAttributesNotEnabled.into());
        }

        let flags = CursorType::from_bits_retain(request.body().get(5).copied().unwrap_or(0));
        let has_parameter_count = flags.contains(CursorType::PARAMETER_COUNT_AVAILABLE);
        if has_parameter_count && !self.query_attributes_enabled() {
            return Err(StmtExecuteError::QueryAttributesNotEnabled.into());
        }
        if self.query_attributes_enabled() && !has_parameter_count && stmt.num_params() != 0 {
            return Err(StmtError::InvalidQueryAttributesLayout.into());
        }
        let cursor_flags = CursorType::from_bits_retain(
            flags.bits() & !CursorType::PARAMETER_COUNT_AVAILABLE.bits(),
        );
        if cursor_flags != CursorType::CURSOR_TYPE_NO_CURSOR {
            return Err(DriverError::Stmt(StmtError::CursorNotSupported).into());
        }

        if let Some(&index) = request
            .long_data_params()
            .iter()
            .find(|&&index| index >= stmt.num_params())
        {
            return Err(DriverError::Stmt(StmtError::InvalidParamIndex {
                index,
                count: stmt.num_params(),
            })
            .into());
        }

        Ok(())
    }

    pub(crate) async fn exec_prepared_body<'a>(
        &'a mut self,
        stmt: &'a Statement,
        body: Vec<u8>,
        long_data: Vec<u16>,
        reset_stale_long_data: bool,
    ) -> Result<QueryResult<'a, 'static, BinaryProtocol>> {
        self.execute_prepared(stmt, body, long_data, reset_stale_long_data)
            .await?;
        Ok(QueryResult::new(self))
    }

    async fn execute_prepared(
        &mut self,
        stmt: &Statement,
        body: Vec<u8>,
        mut long_data: Vec<u16>,
        reset_stale_long_data: bool,
    ) -> Result<()> {
        self.clean_dirty_except(Some(stmt.id())).await?;

        long_data.sort_unstable();
        long_data.dedup();

        match self.inner.pending_long_data.as_ref() {
            Some(pending) if pending.stmt_id == stmt.id() => {
                if pending.params != long_data {
                    self.clean_pending_long_data_except(None).await?;

                    if !reset_stale_long_data {
                        return Err(DriverError::Stmt(StmtError::LongDataStateMismatch).into());
                    }

                    if !long_data.is_empty() {
                        return Err(DriverError::Stmt(StmtError::ExternalLongDataNotSent).into());
                    }
                }
            }
            Some(_) => {
                self.clean_pending_long_data_except(None).await?;
                if !long_data.is_empty() {
                    return Err(DriverError::Stmt(StmtError::ExternalLongDataNotSent).into());
                }
            }
            None if !long_data.is_empty() => {
                return Err(DriverError::Stmt(StmtError::ExternalLongDataNotSent).into());
            }
            None => {}
        }

        let result = self
            .exchange_unchecked(async |exchange| {
                exchange
                    .execute_binary_unchecked(stmt, PooledBuf::from_vec(body))
                    .await?;
                exchange.conn.inner.pending_long_data = None;
                Ok(())
            })
            .await;

        match result {
            Err(err @ Error::Server(_)) => match self.reset_pending_long_data().await {
                Ok(()) => Err(err),
                Err(reset_err) if reset_err.is_fatal() => Err(reset_err),
                Err(_) => Err(err),
            },
            result => result,
        }
    }

    pub(crate) async fn run_exec_bulk<P, I>(&mut self, stmt: &Statement, params: I) -> Result<()>
    where
        P: Into<Params> + Send,
        I: IntoIterator<Item = P> + Send,
        <I as IntoIterator>::IntoIter: Send,
    {
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = self.id(),
            mysql_async.statement.id = stmt.id(),
            mysql_async.query.params = tracing::field::Empty,
        );

        let fut = async {
            let max_allowed_packet = self.max_allowed_packet();
            let named = if stmt.named_params.is_empty() {
                None
            } else {
                Some(stmt.named_params.as_slice())
            };
            let mut builder = BulkExecuteRequestBuilder::new(max_allowed_packet, stmt.num_params());

            // Last non-NULL type seen for each column. A NULL with no known type is sent as
            // VARCHAR, like MariaDB Connector/J's NULL parameter. If a later row introduces a
            // different type, the builder returns that row, add_bulk_row flushes the current batch
            // and starts a new binding for the next one. No pending type-resolution queue is needed.
            let mut column_types: Vec<Option<ParamType>> = Vec::new();

            for params in params {
                let values = params.into().into_values(named)?;
                let mut row = Vec::with_capacity(values.len());

                for (index, value) in values.into_iter().enumerate() {
                    if index >= column_types.len() {
                        column_types.resize(index + 1, None);
                    }

                    match value {
                        Value::NULL => {
                            let ty = column_types[index].unwrap_or(ParamType::VarString);
                            row.push(Param::null_as(ty).into());
                        }
                        value => {
                            let param = Param::from(value);
                            if let Some(ty) = param.param_type() {
                                column_types[index] = Some(ty);
                            }
                            row.push(param.into());
                        }
                    }
                }

                self.add_bulk_row(stmt, &mut builder, row).await?;
            }

            if builder.has_rows() {
                self.send_bulk_batch(stmt, &mut builder).await?;
            }

            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.await
    }

    async fn add_bulk_row(
        &mut self,
        stmt: &Statement,
        builder: &mut BulkExecuteRequestBuilder,
        mut row: Vec<BulkParam<'static>>,
    ) -> Result<()> {
        loop {
            match builder.add_row(row)? {
                None => return Ok(()),
                Some(row_back) => {
                    self.send_bulk_batch(stmt, builder).await?;
                    row = row_back;
                }
            }
        }
    }

    async fn send_bulk_batch(
        &mut self,
        stmt: &Statement,
        builder: &mut BulkExecuteRequestBuilder,
    ) -> Result<()> {
        let body = builder.build()?.into_body(stmt.id());
        self.exchange_clean(async |exchange| {
            exchange
                .execute_binary_unchecked(stmt, crate::buffer_pool::PooledBuf::from_vec(body))
                .await
        })
        .await?;
        QueryResult::<'_, '_, BinaryProtocol>::new(self)
            .drop_result()
            .await
    }

    pub(crate) async fn clean_pending_long_data_except(&mut self, keep: Option<u32>) -> Result<()> {
        let Some(pending) = self.inner.pending_long_data.take() else {
            return Ok(());
        };

        if Some(pending.stmt_id) == keep {
            self.inner.pending_long_data = Some(pending);
            return Ok(());
        }

        let result = self.reset_statement(pending.stmt_id).await;

        match result {
            Ok(()) => Ok(()),
            Err(Error::Server(err)) if err.code == ER_UNKNOWN_STMT_HANDLER => Ok(()),
            Err(err) => {
                self.inner.pending_long_data = Some(pending);
                Err(err)
            }
        }
    }

    /// Resets pending long data after a failed execute so chunks from the failed attempt cannot
    /// leak into the next execute of the same statement.
    ///
    /// If the reset itself fails, the connection is closed: the server-side statement state is
    /// unknown, so reusing it could silently append stale chunks to the next value.
    async fn reset_pending_long_data(&mut self) -> Result<()> {
        match self.clean_pending_long_data_except(None).await {
            Ok(()) => Ok(()),
            Err(err) => {
                // The pending state is uncertain; never reuse this transport.
                self.inner.stream = None;
                Err(err)
            }
        }
    }

    /// Returns whether the connection currently has no usable protocol transport.
    ///
    /// A connection whose exchange was cancelled or dropped is disconnected: it will not
    /// send a protocol cleanup command and every subsequent command fails with
    /// [`DriverError::ConnectionClosed`]. Pooled connections are discarded in that case.
    pub fn is_disconnected(&self) -> bool {
        self.inner.stream.is_none()
    }

    /// Returns the ID generated by a query (usually `INSERT`) on a table with a column having the
    /// `AUTO_INCREMENT` attribute. Returns `None` if there was no previous query on the connection
    /// or if the query did not update an AUTO_INCREMENT value.
    pub fn last_insert_id(&self) -> Option<u64> {
        self.inner
            .last_ok_packet
            .as_ref()
            .and_then(|ok| ok.last_insert_id())
    }

    /// Returns the number of rows affected by the last `INSERT`, `UPDATE`, `REPLACE` or `DELETE`
    /// query.
    pub fn affected_rows(&self) -> u64 {
        self.inner
            .last_ok_packet
            .as_ref()
            .map(|ok| ok.affected_rows())
            .unwrap_or_default()
    }

    /// Text information, as reported by the server in the last OK packet, or an empty string.
    pub fn info(&self) -> Cow<'_, str> {
        self.inner
            .last_ok_packet
            .as_ref()
            .and_then(|ok| ok.info_str())
            .unwrap_or_else(|| "".into())
    }

    /// Number of warnings, as reported by the server in the last OK packet, or `0`.
    pub fn get_warnings(&self) -> u16 {
        self.inner
            .last_ok_packet
            .as_ref()
            .map(|ok| ok.warnings())
            .unwrap_or_default()
    }

    /// Returns a reference to the last OK packet.
    pub fn last_ok_packet(&self) -> Option<&OkPacket<'static>> {
        self.inner.last_ok_packet.as_ref()
    }

    /// Turns on/off automatic connection reset (see [`crate::PoolOpts::with_reset_connection`]).
    ///
    /// Only makes sense for pooled connections.
    pub fn reset_connection(&mut self, reset_connection: bool) {
        self.inner.reset_upon_returning_to_a_pool = reset_connection;
    }

    #[cfg(feature = "rustls")]
    fn zero_config_fallback_pending(&self) -> bool {
        self.inner
            .zero_config_check
            .as_ref()
            .and_then(|x| x.lock().ok())
            .and_then(|guard| {
                guard
                    .as_ref()
                    .map(|check| check.requires_zeroconfig_fallback())
            })
            .unwrap_or(false)
    }

    fn zero_config_leaf_cert_fingerprint(&self) -> Option<Vec<u8>> {
        self.inner
            .zero_config_check
            .as_ref()
            .and_then(|x| x.lock().ok())
            .and_then(|guard| {
                guard.as_ref().and_then(|check| {
                    if check.requires_zeroconfig_fallback() {
                        Some(check.leaf_cert_fingerprint().to_vec())
                    } else {
                        None
                    }
                })
            })
    }

    fn mariadb_fallback_possible(&self) -> bool {
        self.inner.is_mariadb
            && self.inner.version > (11, 4, 0)
            && self.inner.opts.pass().is_some_and(|x| !x.is_empty())
            && self.inner.auth_plugin.supports_password_hash()
            && self
                .inner
                .opts
                .ssl_opts()
                // MariaDb "Zero-config TLS" requires no root certs explicitly specified
                .map(|ssl_opts| ssl_opts.root_certs().is_empty())
                .unwrap_or_default()
    }
    pub(crate) fn stream_mut(&mut self) -> Result<&mut Stream> {
        self.inner.stream_mut()
    }

    pub(crate) fn capabilities(&self) -> CapabilityFlags {
        self.inner.capabilities
    }

    pub(crate) fn has_capabilities(&self, c: CapabilityFlags) -> bool {
        self.inner.capabilities.contains(c)
    }

    pub(crate) fn has_mariadb_capabilities(&self, c: MariadbCapabilities) -> bool {
        self.inner.mariadb_capabilities.contains(c)
    }

    /// Whether `CLIENT_QUERY_ATTRIBUTES` was negotiated with the server.
    pub fn query_attributes_enabled(&self) -> bool {
        self.has_capabilities(CapabilityFlags::CLIENT_QUERY_ATTRIBUTES)
    }

    /// Creates a statement execute builder matching the negotiated protocol layout.
    pub(crate) fn stmt_execute_builder(
        &self,
        stmt: &Statement,
    ) -> Result<StmtExecuteRequestBuilder> {
        StmtExecuteRequestBuilder::new(
            self.max_allowed_packet(),
            stmt.num_params(),
            self.query_attributes_enabled(),
        )
        .map_err(Into::into)
    }

    /// Connection attributes to send, if the server advertises the capability.
    fn connect_attributes_to_send(&self) -> Option<&HashMap<String, String>> {
        self.inner
            .opts
            .connect_attributes()
            .filter(|_| self.has_capabilities(CapabilityFlags::CLIENT_CONNECT_ATTRS))
    }
    /// Handles OK packet.
    pub(crate) fn handle_ok(&mut self, ok_packet: OkPacket<'static>) {
        self.inner.status = ok_packet.status_flags();
        self.inner.last_err_packet = None;
        self.inner.last_ok_packet = Some(ok_packet);
    }

    /// Handles ERR packet.
    pub(crate) fn handle_err(&mut self, err_packet: ErrPacket<'_>) -> Result<()> {
        match err_packet {
            ErrPacket::Error(err) => {
                self.inner.status = StatusFlags::empty();
                self.inner.last_ok_packet = None;
                self.inner.last_err_packet = Some(err.clone().into_owned());
                Err(Error::from(err))
            }
            ErrPacket::Progress(_) => Ok(()),
        }
    }

    /// Returns the current transaction status.
    pub(crate) fn get_tx_status(&self) -> TxStatus {
        self.inner.tx_status
    }

    /// Sets the given transaction status for this connection.
    pub(crate) fn set_tx_status(&mut self, tx_status: TxStatus) {
        self.inner.tx_status = tx_status;
    }

    /// Returns pending result metadata, if any.
    ///
    /// If `Some(_)`, then result is not yet consumed.
    pub(crate) fn use_pending_result(
        &mut self,
    ) -> std::result::Result<Option<&PendingResult>, ServerError> {
        if let Err(ref e) = self.inner.pending_result {
            let e = e.clone();
            self.inner.pending_result = Ok(None);
            Err(e)
        } else {
            Ok(self.inner.pending_result.as_ref().unwrap().as_ref())
        }
    }

    pub(crate) fn get_pending_result(
        &self,
    ) -> std::result::Result<Option<&PendingResult>, &ServerError> {
        self.inner.pending_result.as_ref().map(|x| x.as_ref())
    }

    pub(crate) fn has_pending_result(&self) -> bool {
        self.inner.pending_result.is_err() || matches!(self.inner.pending_result, Ok(Some(_)))
    }

    pub(crate) fn has_pending_long_data(&self) -> bool {
        self.inner.pending_long_data.is_some()
    }

    /// Sets the given pending result metadata for this connection. Returns the previous value.
    pub(crate) fn set_pending_result(
        &mut self,
        meta: Option<ResultSetMeta>,
    ) -> std::result::Result<Option<PendingResult>, ServerError> {
        replace(
            &mut self.inner.pending_result,
            Ok(meta.map(PendingResult::Pending)),
        )
    }

    pub(crate) fn set_pending_result_error(
        &mut self,
        error: ServerError,
    ) -> std::result::Result<Option<PendingResult>, ServerError> {
        replace(&mut self.inner.pending_result, Err(error))
    }

    /// Gives the currently pending result to a caller for consumption.
    pub(crate) fn take_pending_result(
        &mut self,
    ) -> std::result::Result<Option<Arc<ResultSetMeta>>, ServerError> {
        let mut output = None;

        self.inner.pending_result = match replace(&mut self.inner.pending_result, Ok(None))? {
            Some(PendingResult::Pending(x)) => {
                let meta = Arc::new(x);
                output = Some(meta.clone());
                Ok(Some(PendingResult::Taken(meta)))
            }
            x => Ok(x),
        };

        Ok(output)
    }

    /// Returns current status flags.
    pub(crate) fn status(&self) -> StatusFlags {
        self.inner.status
    }

    /// Returns server version.
    pub fn server_version(&self) -> (u16, u16, u16) {
        self.inner.version
    }

    /// Returns connection options.
    pub fn opts(&self) -> &Opts {
        &self.inner.opts
    }

    /// Setup _local_ `LOCAL INFILE` handler (see ["LOCAL INFILE Handlers"][2] section
    /// of the crate-level docs).
    ///
    /// It'll overwrite existing _local_ handler, if any.
    ///
    /// [2]: ../mysql_async/#local-infile-handlers
    pub fn set_infile_handler<T>(&mut self, handler: T)
    where
        T: Future<Output = crate::Result<InfileData>>,
        T: Send + Sync + 'static,
    {
        self.inner.infile_handler = Some(Box::pin(handler));
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn is_secure(&self) -> bool {
        #[cfg(any(feature = "native-tls-tls", feature = "rustls-tls"))]
        {
            self.inner
                .stream
                .as_ref()
                .map(|stream| stream.is_secure())
                .unwrap_or_default()
        }
        #[cfg(not(any(feature = "native-tls-tls", feature = "rustls-tls")))]
        {
            false
        }
    }

    #[cfg(test)]
    #[allow(dead_code)]
    fn is_socket(&self) -> bool {
        #[cfg(unix)]
        {
            self.inner
                .stream
                .as_ref()
                .map(|stream| stream.is_socket())
                .unwrap_or_default()
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn stream_ref(&self) -> Result<&Stream> {
        self.inner.stream_ref()
    }

    #[cfg(test)]
    pub(crate) fn disarm(&mut self) {
        self.inner.stream = None;
    }

    /// Takes the transport for one uninterrupted protocol exchange.
    fn begin_exchange(&mut self) -> Result<Exchange<'_>> {
        let stream = self
            .inner
            .stream
            .take()
            .ok_or(DriverError::ConnectionClosed)?;
        Ok(Exchange {
            conn: self,
            stream,
            terminal_server_error: false,
        })
    }
    /// Disconnects this connection from server.
    /// Gracefully disconnects the connection by sending `COM_QUIT` when a transport is present.
    ///
    /// Dropping or cancelling this future discards the transport without any asynchronous
    /// cleanup; a lost transport is never returned to the pool as usable.
    pub async fn disconnect(self) -> Result<()> {
        let mut guard = ConnFinalizer(Some(self));
        guard.0.as_mut().unwrap().disconnect_in_place().await
    }

    async fn disconnect_in_place(&mut self) -> Result<()> {
        if let Some(stream) = self.inner.stream.take() {
            self.inner.stream = Some(stream);
            let mut exchange = self.begin_exchange()?;
            exchange.write_command_data(Command::COM_QUIT, &[]).await?;
            exchange.into_stream().close().await?;
        }
        Ok(())
    }

    /// Closes the connection.
    async fn close_conn(mut self) -> Result<()> {
        self = self.cleanup_for_pool().await?;
        self.disconnect().await
    }
    /// Hacky way to move connection through &mut. `self` becomes unusable.
    fn take(&mut self) -> Conn {
        mem::replace(self, Conn::empty(Default::default()))
    }

    fn empty(opts: Opts) -> Self {
        Self {
            inner: Box::new(ConnInner::empty(opts)),
            #[cfg(test)]
            zero_config_tls: false,
        }
    }

    /// Set `io::Stream` options as defined in the `Opts` of the connection.
    ///
    /// Requires that self.inner.stream is Some
    fn setup_stream(&mut self) -> Result<()> {
        debug_assert!(self.inner.stream.is_some());
        if let Some(stream) = self.inner.stream.as_mut() {
            if let Some(limit) = self.inner.opts.max_allowed_packet() {
                stream.set_max_allowed_packet(limit);
            }
            stream.set_tcp_nodelay(self.inner.opts.tcp_nodelay())?;
        }
        Ok(())
    }

    async fn run_init_commands(&mut self) -> Result<()> {
        if let Some(callback) = self.inner.opts.after_connect() {
            callback(self).await?;
        }

        let mut init = self.inner.opts.init().to_vec();

        while let Some(query) = init.pop() {
            self.query_drop(query).await?;
        }

        Ok(())
    }

    async fn run_setup_commands(&mut self) -> Result<()> {
        let mut setup = self.inner.opts.setup().to_vec();

        while let Some(query) = setup.pop() {
            self.query_drop(query).await?;
        }

        Ok(())
    }

    /// Returns a future that resolves to [`Conn`].
    pub fn new<T: Into<Opts>>(opts: T) -> crate::BoxFuture<'static, Conn> {
        let opts = opts.into();
        async move {
            let mut conn = Conn::empty(opts.clone());

            let stream = if let Some(_path) = opts.socket() {
                #[cfg(unix)]
                {
                    Stream::connect_socket(_path.to_owned()).await?
                }
                #[cfg(not(unix))]
                return Err(crate::DriverError::NamedPipesDisabled.into());
            } else {
                let keepalive = opts.tcp_keepalive();
                Stream::connect_tcp(opts.hostport_or_url(), keepalive).await?
            };

            conn.inner.stream = Some(stream);
            conn.setup_stream()?;
            conn.exchange_unchecked(async |exchange| {
                exchange.handle_handshake().await?;
                exchange.switch_to_ssl_if_needed().await?;
                let (context, procedure, response) = exchange.do_handshake_response().await?;
                let auth_proc = exchange
                    .continue_auth(false, context, procedure, response)
                    .await?;

                // If authentication was successful, we have everything to validate the certificate.
                exchange
                    .validate_mariadb_certificate_if_needed(auth_proc)
                    .await?;
                exchange.switch_to_compression()?;
                Ok(())
            })
            .await?;

            conn.read_settings().await?;
            conn.reconnect_via_socket_if_needed().await?;
            conn.run_init_commands().await?;
            conn.run_setup_commands().await?;

            Ok(conn)
        }
        .boxed()
    }

    /// Returns a future that resolves to [`Conn`].
    pub async fn from_url<T: AsRef<str>>(url: T) -> Result<Conn> {
        Conn::new(Opts::from_str(url.as_ref())?).await
    }

    /// Will try to reconnect via socket using socket address in `self.inner.socket`.
    ///
    /// Won't try to reconnect if socket connection is already enforced in [`Opts`].
    async fn reconnect_via_socket_if_needed(&mut self) -> Result<()> {
        if let Some(socket) = self.inner.socket.as_ref() {
            let opts = self.inner.opts.clone();
            if opts.socket().is_none() {
                let opts = OptsBuilder::from_opts(opts).socket(Some(&**socket));
                if let Ok(conn) = Conn::new(opts).await {
                    let old_conn = std::mem::replace(self, conn);
                    // tidy up the old connection
                    old_conn.close_conn().await?;
                }
            }
        }
        Ok(())
    }

    /// Configures the connection based on server settings. In particular:
    ///
    /// * It reads and stores socket address inside the connection unless if socket address is
    ///   already in [`Opts`] or if `prefer_socket` is `false`.
    ///
    /// * It reads and stores `max_allowed_packet` in the connection unless it's already in [`Opts`]
    ///
    /// * It reads and stores `wait_timeout` in the connection unless it's already in [`Opts`]
    ///
    async fn read_settings(&mut self) -> Result<()> {
        enum Action {
            Load(Cfg),
            Apply(CfgData),
        }

        enum CfgData {
            MaxAllowedPacket(usize),
            WaitTimeout(usize),
        }

        impl CfgData {
            fn apply(&self, conn: &mut Conn) {
                match self {
                    Self::MaxAllowedPacket(value) => {
                        if let Some(stream) = conn.inner.stream.as_mut() {
                            stream.set_max_allowed_packet(*value);
                        }
                    }
                    Self::WaitTimeout(value) => {
                        conn.inner.wait_timeout = Duration::from_secs(*value as u64);
                    }
                }
            }
        }

        enum Cfg {
            Socket,
            MaxAllowedPacket,
            WaitTimeout,
        }

        impl Cfg {
            const fn name(&self) -> &'static str {
                match self {
                    Self::Socket => "@@socket",
                    Self::MaxAllowedPacket => "@@max_allowed_packet",
                    Self::WaitTimeout => "@@wait_timeout",
                }
            }

            fn apply(&self, conn: &mut Conn, value: Option<crate::Value>) {
                match self {
                    Cfg::Socket => {
                        conn.inner.socket = value.and_then(crate::from_value);
                    }
                    Cfg::MaxAllowedPacket => {
                        if let Some(stream) = conn.inner.stream.as_mut() {
                            stream.set_max_allowed_packet(
                                value
                                    .and_then(crate::from_value)
                                    .unwrap_or(DEFAULT_MAX_ALLOWED_PACKET),
                            );
                        }
                    }
                    Cfg::WaitTimeout => {
                        conn.inner.wait_timeout = Duration::from_secs(
                            value
                                .and_then(crate::from_value)
                                .unwrap_or(DEFAULT_WAIT_TIMEOUT) as u64,
                        );
                    }
                }
            }
        }

        let mut actions = vec![
            if let Some(x) = self.opts().max_allowed_packet() {
                Action::Apply(CfgData::MaxAllowedPacket(x))
            } else {
                Action::Load(Cfg::MaxAllowedPacket)
            },
            if let Some(x) = self.opts().wait_timeout() {
                Action::Apply(CfgData::WaitTimeout(x))
            } else {
                Action::Load(Cfg::WaitTimeout)
            },
        ];

        if self.inner.opts.prefer_socket() && self.inner.socket.is_none() {
            actions.push(Action::Load(Cfg::Socket))
        }

        let loads = actions
            .iter()
            .filter_map(|x| match x {
                Action::Load(x) => Some(x),
                Action::Apply(_) => None,
            })
            .collect::<Vec<_>>();

        let loaded = if !loads.is_empty() {
            let query = loads
                .iter()
                .zip(std::iter::once(' ').chain(std::iter::repeat(',')))
                .fold("SELECT".to_owned(), |mut acc, (cfg, prefix)| {
                    acc.push(prefix);
                    acc.push_str(cfg.name());
                    acc
                });

            self.query_internal::<Row, String>(query)
                .await?
                .map(|row| row.unwrap())
                .unwrap_or_else(|| vec![crate::Value::NULL; loads.len()])
        } else {
            vec![]
        };
        let mut loaded = loaded.into_iter();

        for action in actions {
            match action {
                Action::Load(cfg) => cfg.apply(self, loaded.next()),
                Action::Apply(cfg) => cfg.apply(self),
            }
        }

        Ok(())
    }

    /// Returns true if time since last IO exceeds `wait_timeout`
    /// (or `conn_ttl` if specified in opts).
    fn expired(&self) -> bool {
        if let Some(deadline) = self.inner.ttl_deadline {
            if Instant::now() > deadline {
                return true;
            }
        }
        let ttl = self
            .inner
            .opts
            .conn_ttl()
            .unwrap_or(self.inner.wait_timeout);
        !ttl.is_zero() && self.idling() > ttl
    }

    /// Returns duration since last IO.
    fn idling(&self) -> Duration {
        self.inner.last_io.elapsed()
    }

    /// Executes [`COM_RESET_CONNECTION`][1].
    ///
    /// Returns `false` if command is not supported (requires MySql >5.7.2, MariaDb >10.2.3).
    /// For older versions consider using [`Conn::change_user`].
    ///
    /// [1]: https://dev.mysql.com/doc/c-api/5.7/en/mysql-reset-connection.html
    pub async fn reset(&mut self) -> Result<bool> {
        let supports_com_reset_connection = if self.inner.is_mariadb {
            self.inner.version >= (10, 2, 4)
        } else {
            // assuming mysql
            self.inner.version > (5, 7, 2)
        };

        if supports_com_reset_connection {
            #[cfg(feature = "tracing")]
            let span =
                tracing::debug_span!("mysql_async::reset", mysql_async.connection.id = self.id());

            self.exchange_clean(async |exchange| {
                let reset = async {
                    exchange
                        .write_command_data_and_read_ok(Command::COM_RESET_CONNECTION, &[])
                        .await
                };
                #[cfg(feature = "tracing")]
                let reset = instrument_result!(reset, span.clone());
                reset.await?;

                exchange.reset_session_state().await
            })
            .await?;
        }

        Ok(supports_com_reset_connection)
    }

    /// Executes [`COM_CHANGE_USER`][1].
    ///
    /// This might be used as an older and slower alternative to `COM_RESET_CONNECTION` that
    /// works on MySql prior to 5.7.3 (MariaDb prior ot 10.2.4).
    ///
    /// ## Note
    ///
    /// * Using non-default `opts` for a pooled connection is discouraging.
    /// * Connection options will be permanently updated.
    ///
    /// [1]: https://dev.mysql.com/doc/c-api/5.7/en/mysql-change-user.html
    pub async fn change_user(&mut self, opts: ChangeUserOpts) -> Result<()> {
        // We'll kick this connection from a pool if opts are changed.
        if opts != ChangeUserOpts::default() {
            let mut opts_changed = false;
            if let Some(user) = opts.user() {
                opts_changed |= user != self.opts().user()
            };
            if let Some(pass) = opts.pass() {
                opts_changed |= pass != self.opts().pass()
            };
            if let Some(db_name) = opts.db_name() {
                opts_changed |= db_name != self.opts().db_name()
            };
            if opts_changed {
                if let Some(pool) = self.inner.pool.take() {
                    pool.cancel_connection();
                }
            }
        }

        let conn_opts = &mut self.inner.opts;
        opts.update_opts(conn_opts);

        #[cfg(feature = "tracing")]
        let span = tracing::debug_span!(
            "mysql_async::change_user",
            mysql_async.connection.id = self.id()
        );

        self.exchange_clean(async |exchange| {
            let change = async { exchange.change_user().await };
            #[cfg(feature = "tracing")]
            let change = instrument_result!(change, span.clone());
            change.await?;

            exchange.reset_session_state().await
        })
        .await
    }

    /// Resets the connection upon returning it to a pool.
    ///
    /// Will invoke `COM_CHANGE_USER` if `COM_RESET_CONNECTION` is not supported.
    async fn reset_for_pool(mut self) -> Result<Self> {
        if !self.reset().await? {
            self.change_user(Default::default()).await?;
        }
        Ok(self)
    }

    /// Requires that `self.inner.tx_status != TxStatus::None`
    pub(crate) async fn rollback_transaction(&mut self) -> Result<()> {
        debug_assert_ne!(self.inner.tx_status, TxStatus::None);
        let tx_status = mem::replace(&mut self.inner.tx_status, TxStatus::None);
        let result = async {
            self.drop_result().await?;
            self.run_query_unchecked(b"ROLLBACK").await
        }
        .await;
        if let Err(e) = result {
            // Reset tx_status if ROLLBACK fails so that the connection is considered dirty
            self.inner.tx_status = tx_status;
            return Err(e);
        }
        Ok(())
    }

    /// Returns `true` if `SERVER_MORE_RESULTS_EXISTS` flag is contained
    /// in status flags of the connection.
    pub(crate) fn more_results_exists(&self) -> bool {
        self.status()
            .contains(StatusFlags::SERVER_MORE_RESULTS_EXISTS)
    }

    /// The purpose of this function is to cleanup a pending result set
    /// for prematurely dropped connection or query result.
    ///
    /// Requires that there are no other references to the pending result.
    pub(crate) async fn drop_result(&mut self) -> Result<()> {
        // Map everything into `PendingResult::Pending`
        let meta = match self.set_pending_result(None)? {
            Some(PendingResult::Pending(meta)) => Some(meta),
            Some(PendingResult::Taken(meta)) => {
                // This also asserts that there is only one reference left to the taken ResultSetMeta,
                // therefore this result set must be dropped here since it won't be dropped anywhere else.
                Some(Arc::try_unwrap(meta).expect("Conn::drop_result call on a pending result that may still be dropped by someone else"))
            }
            None => None,
        };

        let _ = self.set_pending_result(meta);

        match self.use_pending_result() {
            Ok(Some(PendingResult::Pending(ResultSetMeta::Text(_)))) => {
                QueryResult::<'_, '_, TextProtocol>::new(self)
                    .drop_result()
                    .await
            }
            Ok(Some(PendingResult::Pending(ResultSetMeta::Binary(_)))) => {
                QueryResult::<'_, '_, BinaryProtocol>::new(self)
                    .drop_result()
                    .await
            }
            Ok(None) => Ok((/* this case does not require an action */)),
            Ok(Some(PendingResult::Taken(_))) | Err(_) => {
                unreachable!("this case must be handled earlier in this function")
            }
        }
    }

    /// Drops pending results, rolls back a transaction and clears pending long data.
    async fn cleanup_in_place(&mut self) -> Result<()> {
        loop {
            if self.has_pending_result() {
                if let Err(err) = self.drop_result().await {
                    if err.is_fatal() {
                        return Err(err);
                    }
                }
            } else if self.inner.tx_status != TxStatus::None {
                self.rollback_transaction().await?;
            } else {
                break;
            }
        }
        self.clean_pending_long_data_except(None).await?;
        Ok(())
    }

    /// This function will drop pending result and rollback a transaction, if needed.
    ///
    /// The purpose of this function, is to cleanup the connection while returning it to a [`Pool`].
    async fn cleanup_for_pool(self) -> Result<Self> {
        let mut guard = ConnFinalizer(Some(self));
        let result = {
            let conn = guard.0.as_mut().unwrap();
            conn.cleanup_in_place().await
        };
        match result {
            Ok(()) => Ok(guard.recover()),
            Err(err) => Err(err),
        }
    }
}

#[cfg(test)]
mod test {
    use bytes::Bytes;
    use futures_util::{
        stream::{self, StreamExt},
        FutureExt,
    };
    use mysql_common::{
        constants::{CapabilityFlags, MariadbCapabilities, StatusFlags, MAX_PAYLOAD_LEN},
        packets::{
            BulkExecuteRequestBuilder, BulkParam, StmtExecuteError, StmtExecuteRequest,
            StmtExecuteRequestBuilder, StmtParam,
        },
        param::{Param, ParamType, ServerFlavor},
    };
    use rand::RngExt as _;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use crate::{
        from_row, params, prelude::*, test_misc::get_opts, BulkStreamItem, BulkStreamOptions,
        ChangeUserOpts, Conn, DriverError, Error, ExecStreamOptions, LongDataMode, OptsBuilder,
        Pool, PoolConstraints, PoolOpts, ServerError, StmtError, StmtParams, StmtResultStream,
        TypeReuse, Value, WhiteListFsHandler,
    };

    async fn stmt_reset_count(conn: &mut Conn) -> super::Result<u64> {
        let row: Option<(String, u64)> = conn
            .query_first("SHOW SESSION STATUS LIKE 'Com_stmt_reset'")
            .await?;
        Ok(row.map(|(_, count)| count).unwrap_or(0))
    }

    async fn drain_stmt_stream(mut stream: StmtResultStream<'_>) -> super::Result<u64> {
        let mut count = 0;
        while let Some(item) = stream.next().await {
            item?;
            count += 1;
        }
        Ok(count)
    }

    fn stmt_request<'a>(
        stmt_id: u32,
        budget: usize,
        flavor: ServerFlavor,
        query_attributes: bool,
        params: impl IntoIterator<Item = StmtParam<'a>>,
    ) -> super::Result<StmtExecuteRequest> {
        let params = params.into_iter().collect::<Vec<_>>();
        let mut builder =
            StmtExecuteRequestBuilder::new(budget, params.len() as u16, query_attributes)?
                .server_flavor(flavor);
        for param in params {
            builder.add_param(param)?;
        }
        Ok(builder.build(stmt_id)?)
    }

    fn random_pass() -> String {
        let mut rng = rand::rng();
        let pass: [u8; 10] = rng.random();

        IntoIterator::into_iter(pass)
            .map(|x| ((x % (123 - 97)) + 97) as char)
            .collect()
    }

    async fn auth_with_server_packet(server_packet: &[u8]) -> super::Result<()> {
        let (result, _) = auth_with_server(
            CapabilityFlags::CLIENT_PROTOCOL_41
                | CapabilityFlags::CLIENT_SECURE_CONNECTION
                | CapabilityFlags::CLIENT_PLUGIN_AUTH,
            OptsBuilder::default(),
            server_packet,
        )
        .await;
        result
    }

    /// Authenticates against a mock server that advertises `server_capabilities` and
    /// returns the result along with the handshake response sent by the client.
    async fn auth_with_server(
        server_capabilities: CapabilityFlags,
        opts: OptsBuilder,
        server_packet: &[u8],
    ) -> (super::Result<()>, Vec<u8>) {
        use mysql_common::{packets::HandshakePacket, proto::MySerialize};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let packet = server_packet.to_vec();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let handshake = HandshakePacket::new(
                10,
                b"8.0.46\0".as_slice(),
                1,
                *b"12345678",
                Some(b"abcdefghijkl\0".as_slice()),
                server_capabilities,
                45,
                StatusFlags::SERVER_STATUS_AUTOCOMMIT,
                Some(b"caching_sha2_password\0".as_slice()),
            );
            let mut greeting = Vec::new();
            handshake.serialize(&mut greeting);
            stream
                .write_all(&[greeting.len() as u8, 0, 0, 0])
                .await
                .unwrap();
            stream.write_all(&greeting).await.unwrap();

            let mut header = [0; 4];
            stream.read_exact(&mut header).await.unwrap();
            assert_eq!(header[3], 1);
            let len = usize::from(header[0])
                | (usize::from(header[1]) << 8)
                | (usize::from(header[2]) << 16);
            let mut response = vec![0; len];
            stream.read_exact(&mut response).await.unwrap();

            stream
                .write_all(&[packet.len() as u8, 0, 0, 2])
                .await
                .unwrap();
            stream.write_all(&packet).await.unwrap();
            response
        });

        let opts = opts
            .ip_or_hostname(addr.ip().to_string())
            .tcp_port(addr.port())
            .user(Some("test"))
            .pass(Some("test-password"));
        let mut conn = Conn::empty(opts.into());
        conn.inner.stream = Some(
            super::Stream::connect_tcp(conn.inner.opts.hostport_or_url(), None)
                .await
                .unwrap(),
        );
        let result = conn
            .exchange_unchecked(async |exchange| {
                exchange.handle_handshake().await?;
                let (context, procedure, response) = exchange.do_handshake_response().await?;
                assert!(matches!(
                    response,
                    mysql_common::auth::plugins::Response::Next { .. }
                ));
                exchange
                    .continue_auth(false, context, procedure, response)
                    .await
                    .map(drop)
            })
            .await;
        (result, server.await.unwrap())
    }

    #[tokio::test]
    async fn accepts_immediate_ok_after_caching_sha2_handshake_response() {
        auth_with_server_packet(&[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejects_truncated_immediate_ok_and_invalid_auth_more_data() {
        assert!(auth_with_server_packet(&[0x00, 0x00]).await.is_err());
        assert!(
            auth_with_server_packet(&[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0xff])
                .await
                .is_err()
        );
        assert!(auth_with_server_packet(&[0x01, 0x05]).await.is_err());
    }

    #[tokio::test]
    async fn preserves_server_error_during_authentication() {
        let packet = b"\xff\x15\x04#28000Access denied";
        assert!(matches!(
            auth_with_server_packet(packet).await,
            Err(Error::Server(ServerError { code: 1045, .. }))
        ));
    }

    #[tokio::test]
    async fn should_not_run_commands_after_a_dropped_query() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;

        // Still waiting for the result when the timeout drops it.
        let dropped = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            "SELECT 1 + SLEEP(0.5)".first::<i64, _>(&mut conn),
        )
        .await;
        assert!(dropped.is_err());
        assert!(conn.is_disconnected());

        // The dropped query's result is still on its way; the next command must
        // not read it as its own.
        let next = "SELECT 2".first::<i64, _>(&mut conn).await;
        assert!(
            matches!(next, Err(Error::Driver(DriverError::ConnectionClosed))),
            "{next:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn should_return_found_rows_if_flag_is_set() -> super::Result<()> {
        let opts = get_opts().client_found_rows(true);
        let mut conn = Conn::new(opts).await.unwrap();

        "CREATE TEMPORARY TABLE mysql.found_rows (id INT PRIMARY KEY AUTO_INCREMENT, val INT)"
            .ignore(&mut conn)
            .await?;

        "INSERT INTO mysql.found_rows (val) VALUES (1)"
            .ignore(&mut conn)
            .await?;

        // Inserted one row, affected should be one.
        assert_eq!(conn.affected_rows(), 1);

        "UPDATE mysql.found_rows SET val = 1 WHERE val = 1"
            .ignore(&mut conn)
            .await?;

        // The query doesn't affect any rows, but due to us wanting FOUND rows,
        // this has to return one.
        assert_eq!(conn.affected_rows(), 1);

        Ok(())
    }

    #[tokio::test]
    async fn should_not_return_found_rows_if_flag_is_not_set() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await.unwrap();

        "CREATE TEMPORARY TABLE mysql.found_rows (id INT PRIMARY KEY AUTO_INCREMENT, val INT)"
            .ignore(&mut conn)
            .await?;

        "INSERT INTO mysql.found_rows (val) VALUES (1)"
            .ignore(&mut conn)
            .await?;

        // Inserted one row, affected should be one.
        assert_eq!(conn.affected_rows(), 1);

        "UPDATE mysql.found_rows SET val = 1 WHERE val = 1"
            .ignore(&mut conn)
            .await?;

        // The query doesn't affect any rows.
        assert_eq!(conn.affected_rows(), 0);

        Ok(())
    }

    #[tokio::test]
    async fn should_return_session_state_if_flag_is_set() -> super::Result<()> {
        let opts = get_opts().client_session_track(true);
        let mut conn = Conn::new(opts).await.unwrap();

        // CLIENT_SESSION_TRACK only supported since 5.7.4
        if (5, 7, 4) <= conn.server_version() {
            "USE mysql".ignore(&mut conn).await?;

            // `session_track_schema` is ON by default, so the schema change must be reported.
            let ok_packet = conn.last_ok_packet().unwrap();
            let schema = ok_packet.session_state_info()?.iter().find_map(|info| {
                match info.decode().unwrap() {
                    crate::SessionStateChange::Schema(schema) => Some(schema.as_str().into_owned()),
                    _ => None,
                }
            });
            assert_eq!(schema.as_deref(), Some("mysql"));
        }

        Ok(())
    }

    #[tokio::test]
    async fn should_not_return_session_state_if_flag_is_not_set() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await.unwrap();

        "USE mysql".ignore(&mut conn).await?;

        let ok_packet = conn.last_ok_packet().unwrap();
        assert!(ok_packet.session_state_info()?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn should_propagate_connect_attributes() -> super::Result<()> {
        let opts = get_opts().connect_attribute("probe_attr", "it-arrived");
        let mut conn = Conn::new(opts).await.unwrap();

        let attrs: Vec<(String, String)> = conn
            .query(
                "SELECT ATTR_NAME, ATTR_VALUE \
                 FROM performance_schema.session_account_connect_attrs \
                 WHERE PROCESSLIST_ID = CONNECTION_ID()",
            )
            .await?;

        let attr = attrs.iter().find(|(name, _)| name == "probe_attr");
        assert_eq!(attr.map(|(_, value)| value.as_str()), Some("it-arrived"));

        Ok(())
    }

    #[tokio::test]
    async fn should_not_send_connect_attributes_if_server_does_not_support_them() {
        let (result, response) = auth_with_server(
            // `CLIENT_CONNECT_ATTRS` is intentionally missing here.
            crate::consts::CapabilityFlags::CLIENT_PROTOCOL_41
                | crate::consts::CapabilityFlags::CLIENT_SECURE_CONNECTION
                | crate::consts::CapabilityFlags::CLIENT_PLUGIN_AUTH,
            OptsBuilder::default().connect_attribute("probe_attr", "it-arrived"),
            &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00],
        )
        .await;
        result.unwrap();

        let flags = u32::from_le_bytes(response[..4].try_into().unwrap());
        let attr_flag = crate::consts::CapabilityFlags::CLIENT_CONNECT_ATTRS;
        assert_eq!(flags & attr_flag.bits(), 0, "{flags:#x}");
        assert!(!response
            .windows(b"probe_attr".len())
            .any(|x| x == b"probe_attr"));
    }

    #[test]
    fn opts_should_satisfy_send_and_sync() {
        struct A<T: Sync + Send>(T);
        #[allow(clippy::unnecessary_operation)]
        A(get_opts());
    }

    #[tokio::test]
    async fn should_connect_without_database() -> super::Result<()> {
        // no database name
        let mut conn: Conn = Conn::new(get_opts().db_name(None::<String>)).await?;
        conn.ping().await?;
        conn.disconnect().await?;

        // empty database name
        let mut conn: Conn = Conn::new(get_opts().db_name(Some(""))).await?;
        conn.ping().await?;
        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_clean_state_if_wrapper_is_dropped() -> super::Result<()> {
        let mut conn: Conn = Conn::new(get_opts()).await?;

        conn.query_drop("CREATE TEMPORARY TABLE mysql.foo (id SERIAL)")
            .await?;

        // dropped query:
        conn.query_iter("SELECT 1").await?;
        conn.ping().await?;

        // dropped query in dropped transaction:
        let mut tx = conn.start_transaction(Default::default()).await?;
        tx.query_drop("INSERT INTO mysql.foo (id) VALUES (42)")
            .await?;
        tx.exec_iter("SELECT COUNT(*) FROM mysql.foo", ()).await?;
        drop(tx);
        conn.ping().await?;

        let count: u8 = conn
            .query_first("SELECT COUNT(*) FROM mysql.foo")
            .await?
            .unwrap_or_default();

        assert_eq!(count, 0);

        Ok(())
    }

    #[tokio::test]
    async fn should_connect() -> super::Result<()> {
        let mut conn: Conn = Conn::new(get_opts()).await?;
        conn.ping().await?;
        let plugins: Vec<String> = conn
            .query_map("SHOW PLUGINS", |mut row: crate::Row| {
                row.take("Name").unwrap()
            })
            .await?;

        // Should connect with any combination of supported plugin and empty-nonempty password.
        let variants = vec![
            ("caching_sha2_password", 2_u8, "non-empty"),
            ("caching_sha2_password", 2_u8, ""),
            ("mysql_native_password", 0_u8, "non-empty"),
            ("mysql_native_password", 0_u8, ""),
        ]
        .into_iter()
        .filter(|variant| plugins.iter().any(|p| p == variant.0));

        for (plug, val, pass) in variants {
            dbg!((plug, val, pass, conn.inner.version));

            if plug == "mysql_native_password" && conn.inner.version >= (8, 4, 0) {
                continue;
            }

            let _ = conn.query_drop("DROP USER 'test_user'@'%'").await;

            let query = format!("CREATE USER 'test_user'@'%' IDENTIFIED WITH {}", plug);
            conn.query_drop(query).await.unwrap();

            if conn.inner.version < (8, 0, 11) {
                conn.query_drop(format!("SET old_passwords = {}", val))
                    .await
                    .unwrap();
                conn.query_drop(format!(
                    "SET PASSWORD FOR 'test_user'@'%' = PASSWORD('{}')",
                    pass
                ))
                .await
                .unwrap();
            } else {
                conn.query_drop(format!("SET PASSWORD FOR 'test_user'@'%' = '{}'", pass))
                    .await
                    .unwrap();
            };

            let opts = get_opts()
                .user(Some("test_user"))
                .pass(Some(pass))
                .db_name(None::<String>);
            let result = Conn::new(opts).await;

            conn.query_drop("DROP USER 'test_user'@'%'").await.unwrap();

            result?.disconnect().await?;
        }

        if crate::test_misc::test_compression() {
            assert!(format!("{:?}", conn).contains("Compression"));
        }

        if crate::test_misc::test_ssl() {
            assert!(format!("{:?}", conn).contains("Tls"));
        }

        conn.disconnect().await?;
        Ok(())
    }

    #[test]
    fn should_not_panic_if_dropped_without_tokio_runtime() {
        let fut = Conn::new(get_opts());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            fut.await.unwrap();
        });
        // connection will drop here
    }

    #[tokio::test]
    async fn should_execute_init_queries_on_new_connection() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).init(vec!["SET @a = 42", "SET @b = 'foo'"]);
        let mut conn = Conn::new(opts).await?;
        let result: Vec<(u8, String)> = conn.query("SELECT @a, @b").await?;
        conn.disconnect().await?;
        assert_eq!(result, vec![(42, "foo".into())]);
        Ok(())
    }

    #[tokio::test]
    async fn should_execute_after_connect_callback_on_new_connection() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).after_connect(|conn| {
            async move {
                conn.query_drop("SET @a = 42").await?;
                conn.query_drop("SET @b = 'foo'").await?;
                Ok(())
            }
            .boxed()
        });
        let mut conn = Conn::new(opts).await?;
        let result: Vec<(u8, String)> = conn.query("SELECT @a, @b").await?;
        conn.disconnect().await?;
        assert_eq!(result, vec![(42, "foo".into())]);
        Ok(())
    }

    #[tokio::test]
    async fn should_propagate_after_connect_callback_error() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts())
            .after_connect(|_conn| async move { Err(Error::Other("rejected".into())) }.boxed());
        let e = Conn::new(opts).await.unwrap_err();
        match e {
            Error::Other(e) => assert_eq!(e.to_string(), "rejected"),
            e => panic!("expected error from after_connect(), got {e:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn should_execute_setup_queries_on_reset() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).setup(vec!["SET @a = 42", "SET @b = 'foo'"]);
        let mut conn = Conn::new(opts).await?;

        // initial run
        let mut result: Vec<(u8, String)> = conn.query("SELECT @a, @b").await?;
        assert_eq!(result, vec![(42, "foo".into())]);

        // after reset
        if conn.reset().await? {
            result = conn.query("SELECT @a, @b").await?;
            assert_eq!(result, vec![(42, "foo".into())]);
        }

        // after change user
        conn.change_user(Default::default()).await?;
        result = conn.query("SELECT @a, @b").await?;
        assert_eq!(result, vec![(42, "foo".into())]);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reset_the_connection() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;

        assert_eq!(
            conn.query_first::<Value, _>("SELECT @foo").await?.unwrap(),
            Value::NULL
        );

        conn.query_drop("SET @foo = 'foo'").await?;

        assert_eq!(
            conn.query_first::<String, _>("SELECT @foo").await?.unwrap(),
            "foo",
        );

        if conn.reset().await? {
            assert_eq!(
                conn.query_first::<Value, _>("SELECT @foo").await?.unwrap(),
                Value::NULL
            );
        } else {
            assert_eq!(
                conn.query_first::<String, _>("SELECT @foo").await?.unwrap(),
                "foo",
            );
        }

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_change_user() -> super::Result<()> {
        /// Whether particular authentication plugin should be tested on the current database.
        type ShouldRunFn = fn(bool, (u16, u16, u16)) -> bool;
        /// Generates `CREATE USER` and `SET PASSWORD` statements
        type CreateUserFn = fn(bool, (u16, u16, u16), &str) -> Vec<String>;

        #[allow(clippy::type_complexity)]
        const TEST_MATRIX: [(&str, ShouldRunFn, CreateUserFn); 6] = [
            (
                "mysql_old_password",
                |is_mariadb, version| is_mariadb || version < (5, 7, 0),
                |is_mariadb, version, pass| {
                    if is_mariadb {
                        vec![
                            "CREATE USER '__mats'@'%' IDENTIFIED WITH mysql_old_password".into(),
                            "SET old_passwords=1".into(),
                            format!("ALTER USER '__mats'@'%' IDENTIFIED BY '{pass}'"),
                            "SET old_passwords=0".into(),
                        ]
                    } else if matches!(version, (5, 6, _)) {
                        vec![
                            "CREATE USER '__mats'@'%' IDENTIFIED WITH mysql_old_password".into(),
                            format!("SET PASSWORD FOR '__mats'@'%' = OLD_PASSWORD('{pass}')"),
                        ]
                    } else {
                        vec![
                            "CREATE USER '__mats'@'%'".into(),
                            format!("SET PASSWORD FOR '__mats'@'%' = PASSWORD('{pass}')"),
                        ]
                    }
                },
            ),
            (
                "mysql_native_password",
                |is_mariadb, version| is_mariadb || version < (8, 4, 0),
                |is_mariadb, version, pass| {
                    if is_mariadb {
                        vec![
                            format!("CREATE USER '__mats'@'%' IDENTIFIED WITH mysql_native_password AS PASSWORD('{pass}')")
                        ]
                    } else if version < (8, 0, 0) {
                        vec![
                            format!(
                                "CREATE USER '__mats'@'%' IDENTIFIED WITH mysql_native_password"
                            ),
                            format!("SET old_passwords = 0"),
                            format!("SET PASSWORD FOR '__mats'@'%' = PASSWORD('{pass}')"),
                        ]
                    } else {
                        vec![
                            format!("CREATE USER '__mats'@'%' IDENTIFIED WITH mysql_native_password BY '{pass}'")
                        ]
                    }
                },
            ),
            (
                "caching_sha2_password",
                |is_mariadb, version| !is_mariadb && version >= (5, 8, 0),
                |_is_mariadb, _version, pass| {
                    vec![
                        format!("CREATE USER '__mats'@'%' IDENTIFIED WITH caching_sha2_password BY '{pass}'")
                    ]
                },
            ),
            (
                "sha256_password",
                |is_mariadb, version| !is_mariadb && version >= (5, 7, 0) && version < (8, 4, 0),
                |_is_mariadb, _version, pass| {
                    vec![format!(
                        "CREATE USER '__mats'@'%' IDENTIFIED WITH sha256_password BY '{pass}'"
                    )]
                },
            ),
            (
                "client_ed25519",
                |is_mariadb, version| is_mariadb && version >= (11, 6, 2),
                |_is_mariadb, _version, pass| {
                    vec![format!(
                        "CREATE USER '__mats'@'%' IDENTIFIED WITH ed25519 AS PASSWORD('{pass}')"
                    )]
                },
            ),
            (
                "parsec",
                |is_mariadb, version| is_mariadb && version >= (11, 4, 1),
                |_is_mariadb, _version, pass| {
                    vec![format!(
                        "CREATE USER '__mats'@'%' IDENTIFIED WITH parsec AS PASSWORD('{pass}')"
                    )]
                },
            ),
        ];

        let mut conn = Conn::new(get_opts()).await?;

        assert_eq!(
            conn.query_first::<Value, _>("SELECT @foo").await?.unwrap(),
            Value::NULL
        );

        conn.query_drop("SET @foo = 'foo'").await?;

        assert_eq!(
            conn.query_first::<String, _>("SELECT @foo").await?.unwrap(),
            "foo",
        );

        conn.change_user(Default::default()).await?;
        assert_eq!(
            conn.query_first::<Value, _>("SELECT @foo").await?.unwrap(),
            Value::NULL
        );

        for (i, (plugin, should_run, create_statements)) in TEST_MATRIX.iter().enumerate() {
            dbg!(plugin);
            let is_mariadb = conn.inner.is_mariadb;
            let version = conn.server_version();

            if should_run(is_mariadb, version) {
                for pass in [String::new(), random_pass()] {
                    let result = conn
                        .query_drop(
                            "DROP USER /*!50700 IF EXISTS */ /*M!100103 IF EXISTS */ __mats",
                        )
                        .await;

                    if matches!(version, (5, 6, _)) && i == 0 {
                        // IF EXISTS is not supported on 5.6 so the query will fail on the first iteration
                        drop(result);
                    } else {
                        result.unwrap();
                    }

                    for statement in create_statements(is_mariadb, version, &pass) {
                        conn.query_drop(dbg!(statement)).await.unwrap();
                    }

                    let mut conn3 = Conn::new(
                        get_opts()
                            .secure_auth(false)
                            .user(Some("__mats"))
                            .pass(if pass.is_empty() {
                                None
                            } else {
                                Some(pass.clone())
                            })
                            .db_name(None::<String>)
                            .max_allowed_packet(Some(1024 * 1024 * 4))
                            .prefer_socket(false)
                            .init(Vec::<String>::new()),
                    )
                    .await
                    .unwrap();

                    let (db, user) = conn3
                        .query_first::<(Option<String>, String), _>("SELECT DATABASE(), USER();")
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(db, None);
                    assert!(user.starts_with("__mats"));

                    conn3.disconnect().await.unwrap();

                    let mut conn2 = Conn::new(get_opts().secure_auth(false)).await.unwrap();
                    conn2
                        .change_user(
                            ChangeUserOpts::default()
                                .with_db_name(None)
                                .with_user(Some("__mats".into()))
                                .with_pass(if pass.is_empty() {
                                    None
                                } else {
                                    Some(pass.clone())
                                }),
                        )
                        .await
                        .unwrap();

                    let (db, user) = conn2
                        .query_first::<(Option<String>, String), _>("SELECT DATABASE(), USER();")
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(db, None);
                    assert!(user.starts_with("__mats"));

                    conn2.disconnect().await.unwrap();
                }
            }
        }

        Ok(())
    }

    #[cfg_attr(docsrs, doc(cfg(any(feature = "rustls", feature = "rustls-tls"))))]
    #[tokio::test]
    #[cfg(any(feature = "rustls", feature = "rustls-tls"))]
    // Test of MariaDB "Zero config SSL" with native authentication - one of three supported by the feature.
    // First making connection to verify that this is MariaDB server and that it supports "Zero config SSL"
    // (MariaDB >= 11.4.0) then trying to establish TLS connection making sure that certificate is validated.
    async fn mariadb_auto_tls() -> crate::Result<()> {
        let aux = Conn::new(get_opts().ssl_opts(None)).await?;
        let is_mariadb = aux.inner.is_mariadb;
        let version = aux.server_version();
        if is_mariadb && version > (11, 4, 0) {
            let mut conn = Conn::new(
                get_opts()
                    .ssl_opts(crate::SslOpts::default().with_danger_skip_domain_validation(false)),
            )
            .await?;

            assert!(conn.is_secure());
            assert!(conn.ping().await.is_ok());
            assert!(conn.zero_config_tls);
        }
        Ok(())
    }

    #[cfg_attr(
        docsrs,
        doc(cfg(all(
            any(feature = "rustls", feature = "rustls-tls"),
            feature = "client_ed25519"
        )))
    )]
    #[tokio::test]
    #[cfg(all(
        any(feature = "rustls", feature = "rustls-tls"),
        feature = "client_ed25519"
    ))]
    // Test of MariaDB "Zero config SSL" with ed25519 authentication
    async fn mariadb_auto_tls_ed25519() -> crate::Result<()> {
        let mut aux = Conn::new(get_opts().ssl_opts(None)).await?;
        let is_mariadb = aux.inner.is_mariadb;
        let version = aux.server_version();
        if is_mariadb && version > (11, 4, 0) {
            let pass = random_pass();

            aux.query_drop("DROP USER IF EXISTS 'ed25519_tls_test_user'@'%'")
                .await?;
            let create_user_query = format!(
                    "CREATE USER 'ed25519_tls_test_user'@'%' IDENTIFIED WITH ed25519 USING PASSWORD('{pass}')"
                );
            aux.query_drop(create_user_query).await?;

            let mut conn = Conn::new(
                get_opts()
                    .user(Some("ed25519_tls_test_user"))
                    .pass(Some(pass))
                    .db_name(None::<String>)
                    .init(vec![] as Vec<String>)
                    .ssl_opts(crate::SslOpts::default().with_danger_skip_domain_validation(false)),
            )
            .await?;
            assert!(conn.is_secure());
            assert!(conn.ping().await.is_ok());
            assert!(conn.zero_config_tls);

            // Testing that we can't make secure connection with empty password.
            // "Zero config SSL" does not work with empty password.
            // This can fail if server has real certificate.
            conn.query_drop("SET PASSWORD = PASSWORD('')").await?;
            drop(conn);

            let conn = Conn::new(
                get_opts()
                    .user(Some("ed25519_tls_test_user"))
                    .pass(Some(""))
                    .db_name(None::<String>)
                    .init(vec![] as Vec<String>)
                    .ssl_opts(crate::SslOpts::default().with_danger_skip_domain_validation(false)),
            )
            .await;
            // We shouldn't have got secure connection with insecure plugins -
            // connection should have failed.
            assert!(conn.is_err());
            aux.query_drop("DROP USER 'ed25519_tls_test_user'@'%'")
                .await?;
        }
        Ok(())
    }

    #[cfg_attr(
        docsrs,
        doc(cfg(all(
            any(feature = "rustls", feature = "rustls-tls"),
            feature = "client_parsec"
        )))
    )]
    #[tokio::test]
    #[cfg(all(
        any(feature = "rustls", feature = "rustls-tls"),
        feature = "client_parsec"
    ))]
    // Test of MariaDB "Zero config SSL" with parsec authentication
    async fn mariadb_auto_tls_parsec() -> crate::Result<()> {
        let mut aux = Conn::new(get_opts().ssl_opts(None)).await?;
        let is_mariadb = aux.inner.is_mariadb;
        let version = aux.server_version();
        if is_mariadb && version >= (11, 6, 0) {
            let pass = random_pass();
            aux.query_drop("DROP USER IF EXISTS 'parsec_tls_test_user'@'%'")
                .await?;
            let create_user_query = format!(
                    "CREATE USER 'parsec_tls_test_user'@'%' IDENTIFIED VIA 'parsec' USING PASSWORD('{pass}')"
                );
            aux.query_drop(create_user_query).await?;

            let mut conn = Conn::new(
                get_opts()
                    .user(Some("parsec_tls_test_user"))
                    .pass(Some(pass.clone()))
                    .db_name(None::<String>)
                    .init(vec![] as Vec<String>)
                    .ssl_opts(crate::SslOpts::default().with_danger_skip_domain_validation(false)),
            )
            .await?;
            assert!(conn.is_secure());
            assert!(conn.ping().await.is_ok());
            assert!(conn.zero_config_tls);
            drop(conn);
            aux.query_drop("DROP USER 'parsec_tls_test_user'@'%'")
                .await?;

            // caching_sha2_password is not MitM-proof. "Zero config SSL" does not work with such authentication methods.
            // This can fail if server has real certificate. Combining 2 tests to be sure for the 2nd test that "zero config SSL"
            // works in general.
            aux.query_drop("DROP USER IF EXISTS 'caching_sha2_tls_test_user'@'%'")
                .await?;
            if aux
                .query_drop(
                    "CREATE USER 'caching_sha2_tls_test_user'@'%'
                IDENTIFIED WITH caching_sha2_password USING PASSWORD('{pass}')",
                )
                .await
                .is_ok()
            {
                // Test makes sense only if the plugin is present and active. If we can't create user with such plugin, we can skip the test.
                let conn = Conn::new(
                    get_opts()
                        .user(Some("ed25519_tls_test_user"))
                        .pass(Some(pass))
                        .db_name(None::<String>)
                        .init(vec![] as Vec<String>)
                        .ssl_opts(
                            crate::SslOpts::default().with_danger_skip_domain_validation(false),
                        ),
                )
                .await;
                // We shouldn't have had secure connection with insecure plugins -
                // connection should have failed.
                assert!(conn.is_err());
                aux.query_drop("DROP USER 'caching_sha2_tls_test_user'@'%'")
                    .await?;
            }
        }
        Ok(())
    }

    // Test for exec_batch method.
    #[tokio::test]
    async fn test_exec_batch() {
        let mut conn = Conn::new(get_opts()).await.unwrap();

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_exec_batch (\
                    id INT NOT NULL PRIMARY KEY,\
                    val VARCHAR(32),\
                    num BIGINT UNSIGNED)",
        )
        .await
        .unwrap();

        // Populating table with some data to verify that data still fetched correctly with cached metadata use
        let insert_stmt = "INSERT INTO t_exec_batch (id,val,num) VALUES (?,?,?)";

        let params = [
            (1, Some("First"), None),
            (3, None, Some(1)),
            (4, Some("Third"), Some(u64::MAX)),
        ];

        conn.exec_batch(insert_stmt, params.iter().copied())
            .await
            .unwrap();

        conn.exec_batch(insert_stmt, [(8, None::<String>, None::<u64>)])
            .await
            .unwrap();

        let fetched_rows: Vec<(i32, Option<String>, Option<u64>)> = conn
            .query_iter("SELECT id, val, num FROM t_exec_batch")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let expected_rows: Vec<(i32, Option<String>, Option<u64>)> = vec![
            (1, Some("First".to_string()), None),
            (3, None, Some(1)),
            (4, Some("Third".to_string()), Some(u64::MAX)),
            (8, None, None),
        ];
        assert_eq!(fetched_rows, expected_rows);

        if conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS) {
            let select_stmt = "SELECT ?";
            let err = conn
                .exec_batch(select_stmt, [(1_u64,), (2_u64,), (3_u64,)])
                .await
                .unwrap_err();
            assert!(matches!(err, crate::Error::Server(e) if e.code == 1295));
        }
    }

    #[tokio::test]
    async fn test_exec_batch_large() {
        const CLIENT_MAX_PACKET_SIZE: usize = 1024; // 1K
        let opts = get_opts().max_allowed_packet(Some(CLIENT_MAX_PACKET_SIZE));
        let mut conn = Conn::new(opts).await.unwrap();
        conn.query_drop(
            "CREATE TEMPORARY TABLE t_large_batch (id BIGINT NOT NULL PRIMARY KEY,
                val VARCHAR(1024) NOT NULL)",
        )
        .await
        .unwrap();

        // Calculate a row size that will make the total packet size > max_allowed_packet
        // Packet will have 4 byte header and 7 bytes COM_STMT_BULK_EXECUTE fields + 4 bytes for parameter types
        // 8 bytes per row for id + 2 bytes for indicators + 3 bytes for length encoding of val.
        let num_rows = 3;
        let row_chunk_size = CLIENT_MAX_PACKET_SIZE / num_rows;
        let mut row_data_1 = "a".repeat(row_chunk_size);
        let row_data_2 = "b".repeat(row_chunk_size);
        let row_data_3 = "c".repeat(row_chunk_size);

        let evaluated_packet_len = 4 + 7 + 4 + (1 + 8 + 1 + 3 + row_chunk_size * num_rows);

        assert!(
            evaluated_packet_len > CLIENT_MAX_PACKET_SIZE,
            "Data size must be greater than max packet size"
        );

        let params: Vec<(u64, &str)> = vec![
            (1, &row_data_1[..]),
            (7, &row_data_2[..]),
            (22, &row_data_3[..]),
        ];

        let query = "INSERT INTO t_large_batch (id, val) VALUES (?,?)";
        conn.exec_batch(query, params)
            .await
            .expect("Batch execution should succeed");

        // MySql compression does not respect max_allowed_packet, so we're going to query
        // one by one
        let mut inserted_rows: Vec<(u64, String)> = vec![];
        inserted_rows.extend(
            conn.query("SELECT id, val FROM t_large_batch ORDER BY id LIMIT 1 OFFSET 0")
                .await
                .unwrap(),
        );
        inserted_rows.extend(
            conn.query("SELECT id, val FROM t_large_batch ORDER BY id LIMIT 1 OFFSET 1")
                .await
                .unwrap(),
        );
        inserted_rows.extend(
            conn.query("SELECT id, val FROM t_large_batch ORDER BY id LIMIT 65536 OFFSET 2")
                .await
                .unwrap(),
        );

        assert_eq!(
            inserted_rows.len(),
            num_rows,
            "The number of inserted rows ({}) does not match the expected number ({})",
            inserted_rows.len(),
            num_rows
        );

        assert_eq!(inserted_rows[0], (1, row_data_1));
        assert_eq!(inserted_rows[1], (7, row_data_2));
        assert_eq!(inserted_rows[2], (22, row_data_3));

        // Some corner cases: a single row exceeding max_allowed_packet.
        // On MySQL, a non-bulk batch sends oversized values via long data, so this now
        // succeeds. MariaDB bulk execute has no long data path and still has to fail.
        row_data_1 = "x".repeat(CLIENT_MAX_PACKET_SIZE);
        let params: Vec<(u64, &str)> = vec![(33, &row_data_1[..])];
        let result = conn.exec_batch(query, params).await;

        if conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS) {
            assert!(
                result.is_err(),
                "Bulk execution should fail due to packet size exceeding max_allowed_packet"
            );
        } else {
            result.expect("A large single row should be sent via long data");
            // Select only the length: the value itself is larger than max_allowed_packet.
            let inserted: Option<u64> = conn
                .query_first("SELECT LENGTH(val) FROM t_large_batch WHERE id = 33")
                .await
                .unwrap();
            assert_eq!(inserted, Some(row_data_1.len() as u64));
        }
    }

    #[tokio::test]
    async fn test_exec_batch_no_params() -> crate::Result<()> {
        let mut conn = Conn::new(get_opts()).await.unwrap();
        conn.query_drop("CREATE TEMPORARY TABLE t_counter (counter INTEGER NOT NULL)")
            .await
            .unwrap();
        conn.query_drop("INSERT INTO t_counter (counter) VALUES (0)")
            .await
            .unwrap();

        const COUNT: usize = 10;
        conn.exec_batch("UPDATE t_counter SET counter = counter+1", vec![(); COUNT])
            .await
            .expect("Batch execution should succeed");
        let rows: Vec<(usize,)> = conn.query("SELECT counter FROM t_counter").await.unwrap();
        assert_eq!(rows, vec![(COUNT,)]);
        Ok(())
    }

    #[tokio::test]
    async fn should_not_cache_statements_if_stmt_cache_size_is_zero() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).stmt_cache_size(0);

        let mut conn = Conn::new(opts).await?;
        conn.exec_drop("DO ?", (1_u8,)).await?;

        let stmt = conn.prep("DO 2").await?;
        conn.exec_drop(&stmt, ()).await?;
        conn.exec_drop(&stmt, ()).await?;
        conn.close(stmt).await?;

        conn.exec_drop("DO 3", ()).await?;
        conn.exec_batch("DO 4", vec![(), ()]).await?;
        conn.exec_first::<u8, _, _>("DO 5", ()).await?;
        let row: Option<(crate::Value, usize)> = conn
            .query_first("SHOW SESSION STATUS LIKE 'Com_stmt_close';")
            .await?;

        assert_eq!(row.unwrap().1, 1);
        assert_eq!(conn.inner.stmt_cache.len(), 0);

        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_hold_stmt_cache_size_bound() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).stmt_cache_size(3);
        let mut conn = Conn::new(opts).await?;
        conn.exec_drop("DO 1", ()).await?;
        conn.exec_drop("DO 2", ()).await?;
        conn.exec_drop("DO 3", ()).await?;
        conn.exec_drop("DO 1", ()).await?;
        conn.exec_drop("DO 4", ()).await?;
        conn.exec_drop("DO 3", ()).await?;
        conn.exec_drop("DO 5", ()).await?;
        conn.exec_drop("DO 6", ()).await?;
        let row_opt = conn
            .query_first("SHOW SESSION STATUS LIKE 'Com_stmt_close';")
            .await?;
        let (_, count): (String, usize) = row_opt.unwrap();
        assert_eq!(count, 3);
        let order = conn
            .stmt_cache_ref()
            .iter()
            .map(|item| item.1.query.0.as_ref())
            .collect::<Vec<&[u8]>>();
        assert_eq!(order, &[b"DO 6", b"DO 5", b"DO 3"]);
        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_perform_queries() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        for x in (MAX_PAYLOAD_LEN - 2)..=(MAX_PAYLOAD_LEN + 2) {
            let long_string = "A".repeat(x);
            let result: Vec<(String, u8)> = conn
                .query(format!(r"SELECT '{}', 231", long_string))
                .await?;
            assert_eq!((long_string, 231_u8), result[0]);
        }
        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_query_drop() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        conn.query_drop("CREATE TEMPORARY TABLE tmp (id int DEFAULT 10, name text)")
            .await?;
        conn.query_drop("INSERT INTO tmp VALUES (1, 'foo')").await?;
        let result: Option<u8> = conn.query_first("SELECT COUNT(*) FROM tmp").await?;
        conn.disconnect().await?;
        assert_eq!(result, Some(1_u8));
        Ok(())
    }

    #[tokio::test]
    async fn should_prepare_statement() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep(r"SELECT ?").await?;
        conn.close(stmt).await?;
        conn.disconnect().await?;

        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep(r"SELECT :foo").await?;

        {
            let query = String::from("SELECT ?, ?");
            let stmt = conn.prep(&*query).await?;
            conn.close(stmt).await?;
            {
                let mut conn = Conn::new(get_opts()).await?;
                let stmt = conn.prep(&*query).await?;
                conn.close(stmt).await?;
                conn.disconnect().await?;
            }
        }

        conn.close(stmt).await?;
        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_execute_statement() -> super::Result<()> {
        let long_string = "A".repeat(18 * 1024 * 1024);
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep(r"SELECT ?").await?;
        let result = conn.exec_iter(&stmt, (&long_string,)).await?;
        let mut mapped = result.map_and_drop(from_row::<(String,)>).await?;
        assert_eq!(mapped.len(), 1);
        assert_eq!(mapped.pop(), Some((long_string,)));
        let result = conn.exec_iter(&stmt, (42_u8,)).await?;
        let collected = result.collect_and_drop::<(u8,)>().await?;
        assert_eq!(collected, vec![(42u8,)]);
        let result = conn.exec_iter(&stmt, (8_u8,)).await?;
        let reduced = result
            .reduce_and_drop(2, |mut acc, row| {
                acc += from_row::<i32>(row);
                acc
            })
            .await?;
        conn.close(stmt).await?;
        conn.disconnect().await?;
        assert_eq!(reduced, 10);

        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep(r"SELECT :foo, :bar, :foo, 3").await?;
        let result = conn
            .exec_iter(&stmt, params! { "foo" => "quux", "bar" => "baz" })
            .await?;
        let mut mapped = result
            .map_and_drop(from_row::<(String, String, String, u8)>)
            .await?;
        assert_eq!(mapped.len(), 1);
        assert_eq!(
            mapped.pop(),
            Some(("quux".into(), "baz".into(), "quux".into(), 3))
        );
        let result = conn
            .exec_iter(&stmt, params! { "foo" => 2, "bar" => 3 })
            .await?;
        let collected = result.collect_and_drop::<(u8, u8, u8, u8)>().await?;
        assert_eq!(collected, vec![(2, 3, 2, 3)]);
        let result = conn
            .exec_iter(&stmt, params! { "foo" => 2, "bar" => 3 })
            .await?;
        let reduced = result
            .reduce_and_drop(0, |acc, row| {
                let (a, b, c, d): (u8, u8, u8, u8) = from_row(row);
                acc + a + b + c + d
            })
            .await?;
        conn.close(stmt).await?;
        conn.disconnect().await?;
        assert_eq!(reduced, 10);
        Ok(())
    }

    #[tokio::test]
    async fn should_not_take_transport_for_unpolled_command() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let fut = conn.ping();
        drop(fut);
        assert!(!conn.is_disconnected());
        conn.ping().await?;
        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_survive_server_error_and_keep_transport() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let err = conn
            .query_drop("SELECT * FROM __mysql_async_no_such_table__")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Server(_)));
        assert!(!conn.is_disconnected());
        conn.ping().await?;
        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_discard_connection_after_cancelled_execute() -> super::Result<()> {
        for reset_connection in [false, true] {
            let opts = OptsBuilder::from_opts(get_opts()).pool_opts(
                PoolOpts::default()
                    .with_constraints(PoolConstraints::new(1, 1).unwrap())
                    .with_reset_connection(reset_connection),
            );
            let pool = Pool::new(opts);
            let mut conn = pool.get_conn().await?;
            let id = conn.id();
            let stmt = conn.prep("SELECT ?, SLEEP(?)").await?;
            assert!(tokio::time::timeout(
                std::time::Duration::from_millis(50),
                conn.exec_iter(&stmt, (1, 2))
            )
            .await
            .is_err());
            drop(conn);

            let mut conn = pool.get_conn().await?;
            assert_ne!(conn.id(), id);
            conn.ping().await?;
            drop(conn);
            pool.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn should_prep_exec_statement() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let result = conn
            .exec_iter(r"SELECT :a, :b, :a", params! { "a" => 2, "b" => 3 })
            .await?;
        let output = result
            .map_and_drop(|row| {
                let (a, b, c): (u8, u8, u8) = from_row(row);
                a * b * c
            })
            .await?;
        conn.disconnect().await?;
        assert_eq!(output[0], 12u8);
        Ok(())
    }

    #[tokio::test]
    async fn should_first_exec_statement() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let output = conn
            .exec_first(
                r"SELECT :a UNION ALL SELECT :b",
                params! { "a" => 2, "b" => 3 },
            )
            .await?;
        conn.disconnect().await?;
        assert_eq!(output, Some(2u8));
        Ok(())
    }

    #[tokio::test]
    async fn issue_107() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        conn.query_drop(
            r"CREATE TEMPORARY TABLE mysql.issue (
                    a BIGINT(20) UNSIGNED,
                    b VARBINARY(16),
                    c BINARY(32),
                    d BIGINT(20) UNSIGNED,
                    e BINARY(32)
                )",
        )
        .await?;
        conn.query_drop(
            r"INSERT INTO mysql.issue VALUES (
                    0,
                    0xC066F966B0860000,
                    0x7939DA98E524C5F969FC2DE8D905FD9501EBC6F20001B0A9C941E0BE6D50CF44,
                    0,
                    ''
                ), (
                    1,
                    '',
                    0x076311DF4D407B0854371BA13A5F3FB1A4555AC22B361375FD47B263F31822F2,
                    0,
                    ''
                )",
        )
        .await?;

        let q = "SELECT b, c, d, e FROM mysql.issue";
        let result = conn.query_iter(q).await?;

        let loaded_structs = result
            .map_and_drop(crate::from_row::<(Vec<u8>, Vec<u8>, u64, Vec<u8>)>)
            .await?;

        conn.disconnect().await?;

        assert_eq!(loaded_structs.len(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn should_run_transactions() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        conn.query_drop("CREATE TEMPORARY TABLE tmp (id INT, name TEXT)")
            .await?;
        let mut transaction = conn.start_transaction(Default::default()).await?;
        transaction
            .query_drop("INSERT INTO tmp VALUES (1, 'foo'), (2, 'bar')")
            .await?;
        assert_eq!(transaction.last_insert_id(), None);
        assert_eq!(transaction.affected_rows(), 2);
        assert_eq!(transaction.get_warnings(), 0);
        assert_eq!(transaction.info(), "Records: 2  Duplicates: 0  Warnings: 0");
        transaction.commit().await?;
        let output_opt = conn.query_first("SELECT COUNT(*) FROM tmp").await?;
        assert_eq!(output_opt, Some((2u8,)));
        let mut transaction = conn.start_transaction(Default::default()).await?;
        transaction
            .query_drop("INSERT INTO tmp VALUES (3, 'baz'), (4, 'quux')")
            .await?;
        let output_opt = transaction
            .exec_first("SELECT COUNT(*) FROM tmp", ())
            .await?;
        assert_eq!(output_opt, Some((4u8,)));
        transaction.rollback().await?;
        let output_opt = conn.query_first("SELECT COUNT(*) FROM tmp").await?;
        assert_eq!(output_opt, Some((2u8,)));

        let mut transaction = conn.start_transaction(Default::default()).await?;
        transaction
            .query_drop("INSERT INTO tmp VALUES (3, 'baz')")
            .await?;
        drop(transaction); // implicit rollback
        let output_opt = conn.query_first("SELECT COUNT(*) FROM tmp").await?;
        assert_eq!(output_opt, Some((2u8,)));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_handle_multiresult_set_with_error() -> super::Result<()> {
        const QUERY_FIRST: &str = "SELECT * FROM tmp; SELECT 1; SELECT 2;";
        const QUERY_MIDDLE: &str = "SELECT 1; SELECT * FROM tmp; SELECT 2";
        let mut conn = Conn::new(get_opts()).await.unwrap();

        // if error is in the first result set, then query should return it immediately.
        let result = QUERY_FIRST.run(&mut conn).await;
        assert!(matches!(result, Err(Error::Server(_))));

        let mut result = QUERY_MIDDLE.run(&mut conn).await.unwrap();

        // first result set will contain one row
        let result_set: Vec<u8> = result.collect().await.unwrap();
        assert_eq!(result_set, vec![1]);

        // second result set will contain an error.
        let result_set: super::Result<Vec<u8>> = result.collect().await;
        assert!(matches!(result_set, Err(Error::Server(_))));

        // there will be no third result set
        assert!(result.is_empty());

        conn.ping().await?;
        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_handle_binary_multiresult_set_with_error() -> super::Result<()> {
        const PROC_DEF_FIRST: &str =
            r#"CREATE PROCEDURE err_first() BEGIN SELECT * FROM tmp; SELECT 1; END"#;
        const PROC_DEF_MIDDLE: &str =
            r#"CREATE PROCEDURE err_middle() BEGIN SELECT 1; SELECT * FROM tmp; SELECT 2; END"#;

        let mut conn = Conn::new(get_opts()).await.unwrap();

        conn.query_drop("DROP PROCEDURE IF EXISTS err_first")
            .await?;
        conn.query_iter(PROC_DEF_FIRST).await?;

        conn.query_drop("DROP PROCEDURE IF EXISTS err_middle")
            .await?;
        conn.query_iter(PROC_DEF_MIDDLE).await?;

        // if error is in the first result set, then query should return it immediately.
        let result = conn.query_iter("CALL err_first()").await;
        assert!(matches!(result, Err(Error::Server(_))));

        let mut result = conn.query_iter("CALL err_middle()").await?;

        // first result set will contain one row
        let result_set: Vec<u8> = result.collect().await.unwrap();
        assert_eq!(result_set, vec![1]);

        // second result set will contain an error.
        let result_set: super::Result<Vec<u8>> = result.collect().await;
        assert!(matches!(result_set, Err(Error::Server(_))));

        // there will be no third result set
        assert!(result.is_empty());

        conn.ping().await?;
        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_handle_multiresult_set_with_local_infile() -> super::Result<()> {
        use std::fs::write;

        let file_path = tempfile::Builder::new().tempfile_in("").unwrap();
        let file_path = file_path.path();
        let file_name = file_path.file_name().unwrap();

        write(file_name, b"AAAAAA\nBBBBBB\nCCCCCC\n")?;

        let opts = get_opts().local_infile_handler(Some(WhiteListFsHandler::new(&[file_name][..])));

        // LOCAL INFILE in the middle of a multi-result set should not break anything.
        let mut conn = Conn::new(opts).await.unwrap();
        "CREATE TEMPORARY TABLE tmp (a TEXT)".run(&mut conn).await?;

        let query = format!(
            r#"SELECT * FROM tmp;
            LOAD DATA LOCAL INFILE "{}" INTO TABLE tmp;
            LOAD DATA LOCAL INFILE "{}" INTO TABLE tmp;
            SELECT * FROM tmp"#,
            file_name.to_str().unwrap(),
            file_name.to_str().unwrap(),
        );

        let mut result = query.run(&mut conn).await?;

        let result_set = result.collect::<String>().await?;
        assert_eq!(result_set.len(), 0);

        let mut no_local_infile = false;

        for _ in 0..2 {
            match result.collect::<String>().await {
                Ok(result_set) => {
                    assert_eq!(result.affected_rows(), 3);
                    assert!(result_set.is_empty())
                }
                Err(Error::Server(ref err)) if err.code == 1148 => {
                    // The used command is not allowed with this MySQL version
                    no_local_infile = true;
                    break;
                }
                Err(Error::Server(ref err)) if err.code == 3948 => {
                    // Loading local data is disabled;
                    // this must be enabled on both the client and server sides
                    no_local_infile = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }

        if no_local_infile {
            assert!(result.is_empty());
            assert_eq!(result_set.len(), 0);
        } else {
            let result_set = result.collect::<String>().await?;
            assert_eq!(result_set.len(), 6);
            assert_eq!(result_set[0], "AAAAAA");
            assert_eq!(result_set[1], "BBBBBB");
            assert_eq!(result_set[2], "CCCCCC");
            assert_eq!(result_set[3], "AAAAAA");
            assert_eq!(result_set[4], "BBBBBB");
            assert_eq!(result_set[5], "CCCCCC");
        }

        conn.ping().await?;
        conn.disconnect().await?;

        Ok(())
    }

    #[tokio::test]
    async fn should_provide_multiresult_set_metadata() -> super::Result<()> {
        let mut c = Conn::new(get_opts()).await?;
        c.query_drop("CREATE TEMPORARY TABLE tmp (id INT, foo TEXT)")
            .await?;

        let mut result = c
            .query_iter("SELECT 1; SELECT id, foo FROM tmp WHERE 1 = 2; DO 42; SELECT 2;")
            .await?;
        assert_eq!(result.columns().map(|x| x.len()).unwrap_or_default(), 1);

        result.for_each(drop).await?;
        assert_eq!(result.columns().map(|x| x.len()).unwrap_or_default(), 2);

        result.for_each(drop).await?;
        assert_eq!(result.columns().map(|x| x.len()).unwrap_or_default(), 0);

        result.for_each(drop).await?;
        assert_eq!(result.columns().map(|x| x.len()).unwrap_or_default(), 1);

        c.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_expose_query_result_metadata() -> super::Result<()> {
        let pool = Pool::new(get_opts());
        let mut c = pool.get_conn().await?;

        c.query_drop(
            r"
            CREATE TEMPORARY TABLE `foo`
                ( `id` SERIAL
                , `bar_id` varchar(36) NOT NULL
                , `baz_id` varchar(36) NOT NULL
                , `ctime` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP()
                , PRIMARY KEY (`id`)
                , KEY `bar_idx` (`bar_id`)
                , KEY `baz_idx` (`baz_id`)
            );",
        )
        .await?;

        const QUERY: &str = "INSERT INTO foo (bar_id, baz_id) VALUES (?, ?)";
        let params = ("qwerty", "data.employee_id");

        let query_result = c.exec_iter(QUERY, params).await?;
        assert_eq!(query_result.last_insert_id(), Some(1));
        query_result.drop_result().await?;

        c.exec_drop(QUERY, params).await?;
        assert_eq!(c.last_insert_id(), Some(2));

        let mut tx = c.start_transaction(Default::default()).await?;

        tx.exec_drop(QUERY, params).await?;
        assert_eq!(tx.last_insert_id(), Some(3));

        Ok(())
    }

    #[tokio::test]
    async fn should_handle_local_infile_locally() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await.unwrap();
        conn.query_drop("CREATE TEMPORARY TABLE tmp (a TEXT);")
            .await
            .unwrap();

        conn.set_infile_handler(async move {
            Ok(
                stream::iter([Bytes::from("AAAAAA\n"), Bytes::from("BBBBBB\nCCCCCC\n")])
                    .map(Ok)
                    .boxed(),
            )
        });

        match conn
            .query_drop(r#"LOAD DATA LOCAL INFILE "dummy" INTO TABLE tmp;"#)
            .await
        {
            Ok(_) => (),
            Err(super::Error::Server(ref err)) if err.code == 1148 => {
                // The used command is not allowed with this MySQL version
                return Ok(());
            }
            Err(super::Error::Server(ref err)) if err.code == 3948 => {
                // Loading local data is disabled;
                // this must be enabled on both the client and server sides
                return Ok(());
            }
            e @ Err(_) => e.unwrap(),
        };

        let result: Vec<String> = conn.query("SELECT * FROM tmp").await?;
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], "AAAAAA");
        assert_eq!(result[1], "BBBBBB");
        assert_eq!(result[2], "CCCCCC");

        Ok(())
    }

    #[tokio::test]
    async fn should_handle_local_infile_globally() -> super::Result<()> {
        use std::fs::write;

        let file_path = tempfile::Builder::new().tempfile_in("").unwrap();
        let file_path = file_path.path();
        let file_name = file_path.file_name().unwrap();

        write(file_name, b"AAAAAA\nBBBBBB\nCCCCCC\n")?;

        let opts = get_opts().local_infile_handler(Some(WhiteListFsHandler::new(&[file_name][..])));

        let mut conn = Conn::new(opts).await.unwrap();
        conn.query_drop("CREATE TEMPORARY TABLE tmp (a TEXT);")
            .await
            .unwrap();

        match conn
            .query_drop(format!(
                r#"LOAD DATA LOCAL INFILE "{}" INTO TABLE tmp;"#,
                file_name.to_str().unwrap(),
            ))
            .await
        {
            Ok(_) => (),
            Err(super::Error::Server(ref err)) if err.code == 1148 => {
                // The used command is not allowed with this MySQL version
                return Ok(());
            }
            Err(super::Error::Server(ref err)) if err.code == 3948 => {
                // Loading local data is disabled;
                // this must be enabled on both the client and server sides
                return Ok(());
            }
            e @ Err(_) => e.unwrap(),
        };

        let result: Vec<String> = conn.query("SELECT * FROM tmp").await?;
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], "AAAAAA");
        assert_eq!(result[1], "BBBBBB");
        assert_eq!(result[2], "CCCCCC");

        Ok(())
    }

    #[tokio::test]
    async fn should_handle_initial_error_packet() {
        let header = [
            0x68, 0x00, 0x00, // packet_length
            0x00, // sequence
            0xff, // error_header
            0x69, 0x04, // error_code
        ];
        let error_message = "Host '172.17.0.1' is blocked because of many connection errors; unblock with 'mysqladmin flush-hosts'";

        // Create a fake MySQL server that immediately replies with an error packet.
        let listener = TcpListener::bind("127.0.0.1:0000").await.unwrap();

        let listen_addr = listener.local_addr().unwrap();

        tokio::task::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&header).await.unwrap();
            stream.write_all(error_message.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        });

        let opts = OptsBuilder::default()
            .ip_or_hostname(listen_addr.ip().to_string())
            .tcp_port(listen_addr.port());
        let server_err = match Conn::new(opts).await {
            Err(Error::Server(server_err)) => server_err,
            other => panic!("expected server error but got: {:?}", other),
        };
        assert_eq!(
            server_err,
            ServerError {
                code: 1129,
                state: "HY000".to_owned(),
                message: error_message.to_owned(),
            }
        );
    }

    #[cfg_attr(docsrs, doc(cfg(feature = "client_parsec")))]
    #[tokio::test]
    #[cfg(feature = "client_parsec")]
    async fn parsec_connect() {
        let mut conn = Conn::new(get_opts()).await.unwrap();
        let is_mariadb = conn.inner.is_mariadb;
        let version = conn.server_version();
        if is_mariadb && version >= (11, 4, 1) {
            // Creating random password so in case of test failure user won't have
            // known password left behind.
            let mut rng = rand::rng();
            let mut pass_bytes = [0u8; 16];
            rng.fill(&mut pass_bytes);
            pass_bytes.iter_mut().for_each(|b| {
                *b = match *b % 3 {
                    0 => b'A' + (*b % 26),
                    1 => b'a' + (*b % 26),
                    _ => b'0' + (*b % 10),
                }
            });
            let pass = String::from_utf8_lossy(&pass_bytes).to_string();

            conn.query_drop("DROP USER IF EXISTS 'parsec_test_user'@'%'")
                .await
                .unwrap();
            let create_user_query = format!(
                "CREATE USER 'parsec_test_user'@'%' IDENTIFIED VIA 'parsec' USING PASSWORD('{}')",
                pass
            );
            conn.query_drop(create_user_query).await.unwrap();
            let mut conn_parsec = Conn::new(
                get_opts()
                    .user(Some("parsec_test_user"))
                    .pass(Some(pass))
                    .db_name(None::<String>)
                    .init(vec![] as Vec<String>),
            )
            .await
            .unwrap();
            assert!(conn_parsec.ping().await.is_ok());
            conn.query_drop("DROP USER 'parsec_test_user'@'%'")
                .await
                .unwrap();
        }
    }

    // This test verifies that the metadata is correct with or without metadata caching, and that protocol
    // is not broken afterwards and data is read correctly. It doesn't test that the metadata is really cached
    // (if that is possible) and not received twice.
    #[tokio::test]
    async fn test_metadata_caching() {
        use crate::consts::ColumnType;
        let mut conn = Conn::new(get_opts()).await.unwrap();
        if !conn.inner.is_mariadb {
            return;
        }

        conn.query_drop(
            r"CREATE TEMPORARY TABLE t_metadata_caching (
                id INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
                val VARCHAR(32) NOT NULL)",
        )
        .await
        .unwrap();

        // Populating table with some data to verify that data still fetched correctly with cached metadata use
        let insert_stmt = conn
            .prep("INSERT INTO t_metadata_caching (val) VALUES (?)")
            .await
            .unwrap();
        let _ = conn.exec_drop(&insert_stmt, ("AAA",)).await;
        let _ = conn.exec_drop(&insert_stmt, ("BB",)).await;
        let mut ps = conn
            .prep("SELECT id, val FROM t_metadata_caching")
            .await
            .unwrap();

        let mut columns_from_prep = ps.columns();
        let mut metadata_from_prep: Vec<(String, ColumnType)> = columns_from_prep
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect();

        let mut query_result = conn.exec_iter(&ps, ()).await.unwrap();
        let mut columns_from_exec1 = query_result.columns().unwrap();
        let mut metadata_from_exec1: Vec<(String, ColumnType)> = columns_from_exec1
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect();

        // Comparing and verifying metadata.
        assert_eq!(metadata_from_prep, metadata_from_exec1);
        assert_eq!(metadata_from_prep.len(), 2);
        assert_eq!(metadata_from_prep[0].0, "id");
        assert_eq!(metadata_from_prep[0].1, ColumnType::MYSQL_TYPE_LONG);
        assert_eq!(metadata_from_prep[1].0, "val");
        assert_eq!(metadata_from_prep[1].1, ColumnType::MYSQL_TYPE_VAR_STRING);

        let fetched_rows: Vec<(i32, String)> = query_result.collect().await.unwrap();

        let expected_rows = [(1, "AAA".to_string()), (2, "BB".to_string())];
        assert_eq!(fetched_rows.len(), expected_rows.len());

        for (fetched, expected) in fetched_rows.iter().zip(expected_rows.iter()) {
            assert_eq!(fetched, expected);
        }

        // Doing the same for exec_first. Technically it's internally the same as exec_iter,
        // but the test isn't supposed to know that and to test it
        ps = conn
            .prep("SELECT val FROM t_metadata_caching WHERE id = ?")
            .await
            .unwrap();
        columns_from_prep = ps.columns();
        metadata_from_prep = columns_from_prep
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect();
        let single_row: Option<String> = conn.exec_first(&ps, (1,)).await.unwrap();
        if let Some(val) = single_row {
            assert_eq!(metadata_from_prep.len(), 1);
            assert_eq!(metadata_from_prep[0].0, "val");
            assert_eq!(metadata_from_prep[0].1, ColumnType::MYSQL_TYPE_VAR_STRING);

            assert_eq!(val, "AAA".to_string());
        }
        // Testing the case when metadata is changed after execution
        ps = conn.prep("SELECT ?").await.unwrap();

        columns_from_prep = ps.columns();
        metadata_from_prep = columns_from_prep
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect();

        // First query — server sends metadata because the type has changed
        query_result = conn.exec_iter(&ps, (12,)).await.unwrap();
        columns_from_exec1 = query_result.columns().unwrap();
        metadata_from_exec1 = columns_from_exec1
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect();
        let fetched_rows: Vec<i32> = query_result.collect().await.unwrap();

        // Second query — server skips metadata packets
        query_result = conn.exec_iter(&ps, (42,)).await.unwrap();
        let columns_from_exec2 = query_result.columns().unwrap();
        let metadata_from_exec2 = columns_from_exec2
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect::<Vec<_>>();
        let fetched_rows2: Vec<i32> = query_result.collect().await.unwrap();

        // Third query — server sends metadata because the type has changed
        query_result = conn.exec_iter(&ps, ("foo",)).await.unwrap();
        let columns_from_exec3 = query_result.columns().unwrap();
        let metadata_from_exec3 = columns_from_exec3
            .iter()
            .map(|column| (column.name_str().to_string(), column.column_type()))
            .collect::<Vec<_>>();
        let fetched_rows3: Vec<String> = query_result.collect().await.unwrap();

        // Comparing and verifying metadata.
        assert_eq!(metadata_from_exec1.len(), 1);
        assert_eq!(metadata_from_exec2.len(), 1);
        assert_eq!(metadata_from_exec3.len(), 1);
        assert_eq!(metadata_from_prep.len(), 1);
        assert_eq!(metadata_from_prep[0].0, "?");
        assert!(
            metadata_from_prep[0].1 == ColumnType::MYSQL_TYPE_NULL
                || metadata_from_prep[0].1 == ColumnType::MYSQL_TYPE_VAR_STRING,
            "Expected MYSQL_TYPE_NULL(MariaDB) or MYSQL_TYPE_VAR_STRING(MySQL), got {:?}",
            metadata_from_prep[0].1
        );
        assert_eq!(metadata_from_exec1[0].0, "?");
        assert_eq!(metadata_from_exec1[0].1, ColumnType::MYSQL_TYPE_LONGLONG);
        assert_eq!(metadata_from_exec2[0].0, "?");
        assert_eq!(metadata_from_exec2[0].1, ColumnType::MYSQL_TYPE_LONGLONG);
        assert_eq!(metadata_from_exec3[0].0, "?");
        assert_eq!(metadata_from_exec3[0].1, ColumnType::MYSQL_TYPE_VAR_STRING);

        assert_eq!(fetched_rows[0], 12);
        assert_eq!(fetched_rows2[0], 42);
        assert_eq!(fetched_rows3[0], "foo".to_owned());
    }

    #[tokio::test]
    async fn should_recover_after_oversized_long_data() -> super::Result<()> {
        let opts = get_opts().max_allowed_packet(Some(512 * 1024));
        let mut conn = Conn::new(opts).await?;
        conn.query_drop("CREATE TEMPORARY TABLE t_oversized_long_data (val LONGBLOB)")
            .await?;
        let stmt = conn
            .prep("INSERT INTO t_oversized_long_data (val) VALUES (?)")
            .await?;

        let server_max: u64 = conn
            .query_first("SELECT @@max_allowed_packet")
            .await?
            .unwrap();
        let data = vec![b'x'; server_max as usize + 1024 * 1024];
        conn.send_long_data(&stmt, 0, &data).await?;
        drop(data);

        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [StmtParam::external_long_data(ParamType::Blob)],
        )?;
        let err = conn.exec_prepared(&stmt, request).await.unwrap_err();
        assert!(
            matches!(err, Error::Server(_)),
            "expected a server error, got {err:?}"
        );

        // The server keeps the failed LONG_DATA_VALUE, so recovery requires COM_STMT_RESET.
        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::blob(b"ok".as_slice()).into()],
        )?;
        let result = conn.exec_prepared(&stmt, request).await?;
        drop(result);

        let value: Vec<u8> = conn
            .query_first("SELECT val FROM t_oversized_long_data")
            .await?
            .unwrap();
        assert_eq!(value, b"ok");

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reject_statement_id_mismatch_in_exec_prepared() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt_a = conn.prep("SELECT ?").await?;
        let stmt_b = conn.prep("SELECT ? AS b").await?;

        let request = stmt_request(
            stmt_a.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::int(1).into()],
        )?;
        let err = conn.exec_prepared(&stmt_b, request).await.unwrap_err();
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::Execute(
                StmtExecuteError::StatementMismatch { expected, actual }
            ))) if expected == stmt_b.id() && actual == stmt_a.id()
        ));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reject_foreign_statements_across_commands() -> super::Result<()> {
        let mut conn_a = Conn::new(get_opts()).await?;
        let mut conn_b = Conn::new(get_opts()).await?;

        let stream_stmt = conn_a.prep("SELECT ?").await?;
        let params = stream::iter([Ok(vec![StmtParam::from(Param::int(1))].into())]);
        let result = conn_b
            .exec_prepared_stream(&stream_stmt, params, ExecStreamOptions::default())
            .await;
        assert!(matches!(
            result,
            Err(Error::Driver(DriverError::Stmt(
                StmtError::FromDifferentConnection { .. }
            )))
        ));
        drop(result);

        let iter_stmt = conn_a.prep("SELECT 'a'").await?;
        let result = conn_b.exec_iter(&iter_stmt, ()).await;
        assert!(matches!(
            result,
            Err(Error::Driver(DriverError::Stmt(
                StmtError::FromDifferentConnection { .. }
            )))
        ));
        drop(result);

        conn_a
            .query_drop("CREATE TEMPORARY TABLE t_foreign_batch (id INT)")
            .await?;
        conn_b
            .query_drop("CREATE TEMPORARY TABLE t_foreign_batch (id INT)")
            .await?;
        let batch_stmt = conn_a
            .prep("INSERT INTO t_foreign_batch (id) VALUES (?)")
            .await?;
        let result = conn_b.exec_batch(&batch_stmt, [(1,)]).await;
        assert!(matches!(
            result,
            Err(Error::Driver(DriverError::Stmt(
                StmtError::FromDifferentConnection { .. }
            )))
        ));
        drop(result);
        let count: u64 = conn_b
            .query_first("SELECT COUNT(*) FROM t_foreign_batch")
            .await?
            .unwrap();
        assert_eq!(count, 0);

        conn_a.disconnect().await?;
        conn_b.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_clean_pending_long_data_when_returning_to_pool() -> super::Result<()> {
        let opts = OptsBuilder::from_opts(get_opts()).pool_opts(
            PoolOpts::default()
                .with_constraints(PoolConstraints::new(1, 1).unwrap())
                .with_reset_connection(false),
        );
        let pool = Pool::new(opts);
        let mut conn = pool.get_conn().await?;
        let stmt = conn.prep("SELECT ?").await?;
        conn.send_long_data(&stmt, 0, b"stale").await?;
        drop(conn);

        let mut conn = pool.get_conn().await?;
        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::int(42).into()],
        )?;
        let mut result = conn.exec_prepared(&stmt, request).await?;
        let value: i64 = from_row(result.next().await?.unwrap());
        assert_eq!(value, 42);
        drop(result);

        drop(conn);
        pool.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_with_leading_nulls_and_type_changes() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
        {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_nulls (id INT AUTO_INCREMENT PRIMARY KEY, val INT)",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_nulls (val) VALUES (?)")
            .await?;

        // A long unresolved NULL prefix must not be held in a side queue: NULLs are sent as
        // VARCHAR, and the first INT row starts a new bulk batch. Later NULLs reuse the INT
        // binding established by the preceding real value.
        let mut params: Vec<(Option<i32>,)> = Vec::with_capacity(5102);
        params.extend(std::iter::repeat_n((None::<i32>,), 5000));
        params.push((Some(7),));
        params.extend(std::iter::repeat_n((None::<i32>,), 100));
        params.push((Some(8),));
        conn.exec_batch(&stmt, params).await?;

        let rows: Vec<(u64, Option<i32>)> = conn
            .query("SELECT id, val FROM t_bulk_nulls ORDER BY id")
            .await?;
        assert_eq!(rows.len(), 5102);
        assert_eq!(rows[0].1, None);
        assert_eq!(rows[4999].1, None);
        assert_eq!(rows[5000].1, Some(7));
        assert_eq!(rows[5001].1, None);
        assert_eq!(rows[5101].1, Some(8));
        assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));

        // A long all-NULL input also has no unresolved-type residue.
        let all_nulls = std::iter::repeat_n((None::<i32>,), 2000);
        conn.exec_batch(&stmt, all_nulls).await?;
        let count: u64 = conn
            .query_first("SELECT COUNT(*) FROM t_bulk_nulls")
            .await?
            .unwrap();
        assert_eq!(count, 7102);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_stream_without_unit_results() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
        {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_stream_plain (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_stream_plain (val) VALUES (?)")
            .await?;

        let rows = stream::iter([
            Ok(vec![BulkParam::from(Param::bytes(b"a".as_slice()))]),
            Ok(vec![BulkParam::from(Param::bytes(b"b".as_slice()))]),
        ]);
        let results = conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new())
            .await?;
        let summary = results.finish().await?;
        assert_eq!(summary.rows, 2);
        assert_eq!(summary.affected_rows, 2);

        let count: u64 = conn
            .query_first("SELECT COUNT(*) FROM t_bulk_stream_plain")
            .await?
            .unwrap();
        assert_eq!(count, 2);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_stream_with_borrowed_rows() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
        {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_borrowed (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_borrowed (val) VALUES (?)")
            .await?;

        let values = [Value::from("a"), Value::from("b")];
        let rows = stream::iter(values.iter().map(|value| Ok(vec![BulkParam::from(value)])));
        let results = conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new())
            .await?;
        let summary = results.finish().await?;
        assert_eq!(summary.rows, 2);
        assert_eq!(summary.affected_rows, 2);
        drop(values);

        let count: u64 = conn
            .query_first("SELECT COUNT(*) FROM t_bulk_borrowed")
            .await?
            .unwrap();
        assert_eq!(count, 2);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_stream_with_returning() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
            || !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_BULK_UNIT_RESULTS)
        {
            return Ok(());
        }
        let (major, minor, _) = conn.server_version();
        if major < 10 || (major == 10 && minor < 5) {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_stream_returning (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_stream_returning (val) VALUES (?) RETURNING id, val")
            .await?;

        let rows = stream::iter([
            Ok(vec![BulkParam::from(Param::bytes(b"a".as_slice()))]),
            Ok(vec![BulkParam::from(Param::bytes(b"b".as_slice()))]),
        ]);
        let mut results = conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new().unit_results(true))
            .await?;

        let mut result_sets = 0;
        let mut units = 0;
        while let Some(item) = results.next().await {
            match item? {
                BulkStreamItem::ResultSet(set) => {
                    result_sets += 1;
                    assert_eq!(set.rows().len(), 2);
                }
                BulkStreamItem::Unit(unit) => {
                    units += 1;
                    assert!(unit.id() != 0);
                }
            }
        }
        assert_eq!(result_sets, 1);
        assert_eq!(units, 2);
        assert_eq!(results.summary().rows, 2);
        assert_eq!(results.summary().affected_rows, 2);
        drop(results);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_stream_with_unit_results() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
            || !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_BULK_UNIT_RESULTS)
        {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_stream (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_stream (val) VALUES (?)")
            .await?;

        let rows = stream::iter([
            Ok(vec![BulkParam::from(Param::bytes(b"a".as_slice()))]),
            Ok(vec![BulkParam::from(Param::bytes(b"b".as_slice()))]),
        ]);
        let mut results = conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new().unit_results(true))
            .await?;

        let mut units = Vec::new();
        while let Some(item) = results.next().await {
            if let BulkStreamItem::Unit(unit) = item? {
                units.push(unit);
            }
        }
        assert_eq!(units.len(), 2);
        assert_eq!(
            units.iter().map(|unit| unit.affected_rows()).sum::<u64>(),
            2
        );
        assert_eq!(results.summary().rows, 2);
        drop(results);

        let count: u64 = conn
            .query_first("SELECT COUNT(*) FROM t_bulk_stream")
            .await?
            .unwrap();
        assert_eq!(count, 2);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_stream_with_returning_without_unit_results() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
        {
            return Ok(());
        }
        let (major, minor, _) = conn.server_version();
        if major < 10 || (major == 10 && minor < 5) {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_stream_returning_plain (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_bulk_stream_returning_plain (val) VALUES (?) RETURNING id")
            .await?;

        let rows = stream::iter([
            Ok(vec![BulkParam::from(Param::bytes(b"a".as_slice()))]),
            Ok(vec![BulkParam::from(Param::bytes(b"b".as_slice()))]),
        ]);
        let mut results = conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new())
            .await?;

        let mut result_sets = 0;
        while let Some(item) = results.next().await {
            match item? {
                BulkStreamItem::ResultSet(set) => {
                    result_sets += 1;
                    assert_eq!(set.rows().len(), 2);
                }
                BulkStreamItem::Unit(_) => panic!("unexpected unit result"),
            }
        }
        assert_eq!(result_sets, 1);
        assert_eq!(results.summary().rows, 2);
        drop(results);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reject_bulk_on_mysql() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS) {
            return Ok(());
        }

        let stmt = conn.prep("SELECT ?").await?;
        let rows = stream::iter(Vec::<Result<Vec<BulkParam>, Error>>::new());
        let err = match conn
            .exec_bulk_stream(&stmt, rows, BulkStreamOptions::new())
            .await
        {
            Ok(_) => panic!("bulk must be rejected on MySQL"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::BulkNotSupported))
        ));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_bulk_raw() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        if !conn.has_mariadb_capabilities(MariadbCapabilities::MARIADB_CLIENT_STMT_BULK_OPERATIONS)
        {
            return Ok(());
        }

        conn.query_drop(
            "CREATE TEMPORARY TABLE t_bulk_raw (id INT AUTO_INCREMENT PRIMARY KEY, val VARCHAR(32))",
        )
        .await?;
        let stmt = conn.prep("INSERT INTO t_bulk_raw (val) VALUES (?)").await?;

        let mut builder =
            BulkExecuteRequestBuilder::new(conn.max_allowed_packet(), stmt.num_params());
        assert_eq!(
            builder.add_row([BulkParam::from(Param::bytes(b"a".as_slice()))])?,
            None
        );
        let request = builder.build()?;
        let result = conn.exec_bulk(&stmt, request).await?;
        result.drop_result().await?;

        let count: u64 = conn
            .query_first("SELECT COUNT(*) FROM t_bulk_raw")
            .await?
            .unwrap();
        assert_eq!(count, 1);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_explicit_types() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?, ?, ?").await?;

        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [
                Param::blob(&b"\x00\xff"[..]).into(),
                Param::date(2024, 1, 2).as_type(ParamType::Date)?.into(),
                Param::null().into(),
            ],
        )?;

        let mut result = conn.exec_prepared(&stmt, request).await?;
        let row = result.next().await?.unwrap();
        let (blob, date, null): (Vec<u8>, Value, Value) = from_row(row);
        assert_eq!(blob, b"\x00\xff");
        assert_eq!(date, Value::Date(2024, 1, 2, 0, 0, 0, 0));
        assert_eq!(null, Value::NULL);
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_query_attribute() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;

        if !conn.query_attributes_enabled() {
            conn.disconnect().await?;
            return Ok(());
        }

        let stmt = conn.prep("SELECT ?").await?;
        let params = StmtParams::default()
            .named("p", StmtParam::from(Param::int(1)))
            .named("a", StmtParam::from(Param::int(2)));
        let mut result = conn
            .exec_prepared_with(&stmt)
            .await?
            .execute(params)
            .await?;
        let row = result.next().await?.unwrap();
        let (value,): (i64,) = from_row(row);
        assert_eq!(value, 1);
        assert!(result.next().await?.is_none());
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_with_query_attribute() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;

        if !conn.query_attributes_enabled() {
            conn.disconnect().await?;
            return Ok(());
        }

        let stmt = conn.prep("SELECT ?").await?;
        let params = stream::iter([Ok(StmtParams::default()
            .named("p", StmtParam::from(Param::int(1)))
            .named("a", StmtParam::from(Param::int(2))))]);
        let results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 1);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_always_long_data() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        let mut builder = StmtExecuteRequestBuilder::new(
            conn.max_allowed_packet(),
            stmt.num_params(),
            conn.query_attributes_enabled(),
        )?
        .server_flavor(conn.server_flavor());
        let long = builder
            .add_param(
                StmtParam::from(Param::blob(b"hello".as_slice())).long_data(LongDataMode::Always),
            )?
            .expect("long data parameter");
        let chunk_size = builder.chunk_size();
        for chunk in long.chunks(chunk_size) {
            conn.send_long_data(&stmt, long.index(), chunk).await?;
        }
        let request = builder.build(stmt.id())?;

        let mut result = conn.exec_prepared(&stmt, request).await?;
        let value: Vec<u8> = from_row(result.next().await?.unwrap());
        assert_eq!(value, b"hello");
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_external_long_data() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        conn.send_long_data(&stmt, 0, b"hello").await?;
        conn.send_long_data(&stmt, 0, b" world").await?;

        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [StmtParam::external_long_data(ParamType::Blob)],
        )?;

        let mut result = conn.exec_prepared(&stmt, request).await?;
        let value: Vec<u8> = from_row(result.next().await?.unwrap());
        assert_eq!(value, b"hello world");
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_multiple_long_data_params() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?, ?").await?;

        let mut exec = conn.exec_prepared_with(&stmt).await?;
        exec.send(0, b"hello").await?;
        exec.send(0, b" ").await?;
        exec.send(1, b"world").await?;

        // Values are ignored for parameters sent via `send`; the executor marks them as External.
        let mut result = exec
            .execute([
                Param::blob(b"ignored").into(),
                Param::blob(b"ignored").into(),
            ])
            .await?;
        let (first, second): (Vec<u8>, Vec<u8>) = from_row(result.next().await?.unwrap());
        assert_eq!(first, b"hello ");
        assert_eq!(second, b"world");
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_not_reset_clean_statement_in_exec_prepared_with() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;
        let before = stmt_reset_count(&mut conn).await?;

        let exec = conn.exec_prepared_with(&stmt).await?;
        let mut result = exec.execute([Param::int(42).into()]).await?;
        let value: i64 = from_row(result.next().await?.unwrap());
        assert_eq!(value, 42);
        drop(result);

        assert_eq!(stmt_reset_count(&mut conn).await?, before);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reset_stale_long_data_in_exec_prepared_with() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;
        let before = stmt_reset_count(&mut conn).await?;

        conn.send_long_data(&stmt, 0, b"stale").await?;

        // `exec_prepared_with` resets statement long data only when it is present.
        let mut exec = conn.exec_prepared_with(&stmt).await?;
        exec.send(0, b"fresh").await?;

        let mut result = exec.execute([Param::blob(b"ignored").into()]).await?;
        let value: Vec<u8> = from_row(result.next().await?.unwrap());
        assert_eq!(value, b"fresh");
        drop(result);
        assert_eq!(stmt_reset_count(&mut conn).await?, before + 1);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reset_stale_long_data_before_next_command() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        conn.send_long_data(&stmt, 0, b"stale").await?;
        conn.query_drop("SELECT 1").await?;

        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::int(42).into()],
        )?;

        let mut result = conn.exec_prepared(&stmt, request).await?;
        let value: i64 = from_row(result.next().await?.unwrap());
        assert_eq!(value, 42);
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reject_mismatched_external_long_data() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        conn.send_long_data(&stmt, 0, b"stale").await?;

        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::int(42).into()],
        )?;

        let result = conn.exec_prepared(&stmt, request).await;
        assert!(matches!(
            result,
            Err(Error::Driver(DriverError::Stmt(
                StmtError::LongDataStateMismatch
            )))
        ));

        // The failed execute must have reset the stale long data.
        conn.query_drop("SELECT 1").await?;
        let request = stmt_request(
            stmt.id(),
            conn.max_allowed_packet(),
            conn.server_flavor(),
            conn.query_attributes_enabled(),
            [Param::int(42).into()],
        )?;
        let mut result = conn.exec_prepared(&stmt, request).await?;
        let value: i64 = from_row(result.next().await?.unwrap());
        assert_eq!(value, 42);
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_not_append_long_data_after_failed_prepared_executor() -> super::Result<()> {
        let opts = get_opts().max_allowed_packet(Some(256 * 1024));
        let mut conn = Conn::new(opts).await?;
        conn.query_drop(
            "CREATE TEMPORARY TABLE t_failed_prepared_long_data (val LONGBLOB, d DATE)",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_failed_prepared_long_data (val, d) VALUES (?, ?)")
            .await?;
        let first = vec![b'A'; 1024 * 1024];
        let err = conn
            .exec_prepared_with(&stmt)
            .await?
            .execute(vec![
                StmtParam::from(Param::blob(first.as_slice())),
                StmtParam::from(Value::Date(2024, 13, 1, 0, 0, 0, 0)),
            ])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::Execute(
                StmtExecuteError::InvalidParam {
                    index: 1,
                    field: "month"
                }
            )))
        ));

        let second = vec![b'B'; 1024 * 1024];
        conn.exec_drop(
            &stmt,
            (Value::Bytes(second), Value::Date(2024, 1, 1, 0, 0, 0, 0)),
        )
        .await?;
        let stored: Option<(u64, u64)> = conn
            .query_first(
                "SELECT LENGTH(val), val = REPEAT('B', 1048576) FROM t_failed_prepared_long_data",
            )
            .await?;
        assert_eq!(stored, Some((1024 * 1024, 1)));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reset_manual_long_data_after_failed_prepared_executor() -> super::Result<()> {
        let opts = get_opts().max_allowed_packet(Some(256 * 1024));
        let mut conn = Conn::new(opts).await?;
        conn.query_drop("CREATE TEMPORARY TABLE t_failed_manual_long_data (val LONGBLOB, d DATE)")
            .await?;
        let stmt = conn
            .prep("INSERT INTO t_failed_manual_long_data (val, d) VALUES (?, ?)")
            .await?;

        let mut exec = conn.exec_prepared_with(&stmt).await?;
        exec.send(0, b"manual").await?;
        let err = exec
            .execute(vec![
                StmtParam::from(Param::blob(b"ignored".as_slice())),
                StmtParam::from(Value::Date(2024, 13, 1, 0, 0, 0, 0)),
            ])
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::Execute(
                StmtExecuteError::InvalidParam {
                    index: 1,
                    field: "month"
                }
            )))
        ));

        let second = vec![b'B'; 1024 * 1024];
        conn.exec_drop(
            &stmt,
            (Value::Bytes(second), Value::Date(2024, 1, 1, 0, 0, 0, 0)),
        )
        .await?;
        let stored: Option<(u64, u64)> = conn
            .query_first(
                "SELECT LENGTH(val), val = REPEAT('B', 1048576) FROM t_failed_manual_long_data",
            )
            .await?;
        assert_eq!(stored, Some((1024 * 1024, 1)));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_not_append_long_data_after_failed_prepared_stream() -> super::Result<()> {
        let opts = get_opts().max_allowed_packet(Some(256 * 1024));
        let mut conn = Conn::new(opts).await?;
        conn.query_drop(
            "CREATE TEMPORARY TABLE t_failed_prepared_stream_long_data (val LONGBLOB, d DATE)",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_failed_prepared_stream_long_data (val, d) VALUES (?, ?)")
            .await?;
        let first = vec![b'A'; 1024 * 1024];
        let params = stream::iter([Ok(vec![
            StmtParam::from(Param::blob(first.as_slice())),
            StmtParam::from(Value::Date(2024, 13, 1, 0, 0, 0, 0)),
        ]
        .into())]);
        let mut results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        let err = results.next().await.unwrap().unwrap_err();
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::Execute(
                StmtExecuteError::InvalidParam {
                    index: 1,
                    field: "month"
                }
            )))
        ));
        drop(results);

        let second = vec![b'B'; 1024 * 1024];
        conn.exec_drop(
            &stmt,
            (Value::Bytes(second), Value::Date(2024, 1, 1, 0, 0, 0, 0)),
        )
        .await?;
        let stored: Option<(u64, u64)> = conn
            .query_first(
                "SELECT LENGTH(val), val = REPEAT('B', 1048576) FROM t_failed_prepared_stream_long_data",
            )
            .await?;
        assert_eq!(stored, Some((1024 * 1024, 1)));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_drop_with_auto_long_data() -> super::Result<()> {
        let opts = get_opts().max_allowed_packet(Some(256 * 1024));
        let mut conn = Conn::new(opts).await?;
        conn.query_drop("CREATE TEMPORARY TABLE t_exec_drop_long_data (val LONGBLOB)")
            .await?;
        let stmt = conn
            .prep("INSERT INTO t_exec_drop_long_data (val) VALUES (?)")
            .await?;
        let value = vec![b'C'; 1024 * 1024];
        conn.exec_drop(&stmt, (Value::Bytes(value),)).await?;
        let stored: Option<(u64, u64)> = conn
            .query_first(
                "SELECT LENGTH(val), val = REPEAT('C', 1048576) FROM t_exec_drop_long_data",
            )
            .await?;
        assert_eq!(stored, Some((1024 * 1024, 1)));

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_requests_with_type_reuse() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;
        let params =
            stream::iter(1..=4).map(|value| Ok(vec![StmtParam::from(Param::int(value))].into()));

        let results = conn
            .exec_prepared_stream(
                &stmt,
                params,
                ExecStreamOptions::new().type_reuse(TypeReuse::IfSame),
            )
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 4);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_requests_with_different_types() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;
        let params = stream::iter([
            Ok(vec![StmtParam::from(Param::int(1))].into()),
            Ok(vec![StmtParam::from(Param::blob(b"blob".as_slice()))].into()),
            Ok(vec![StmtParam::from(Param::int(3))].into()),
        ]);

        let results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 3);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_reject_external_long_data_in_prepared_stream() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        let params = stream::iter([Ok(
            vec![StmtParam::external_long_data(ParamType::Blob)].into()
        )]);
        let mut results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        let err = results.next().await.unwrap().unwrap_err();
        assert!(matches!(
            err,
            Error::Driver(DriverError::Stmt(StmtError::ExternalLongDataInStream))
        ));
        drop(results);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_rows_with_long_data() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        conn.query_drop("CREATE TEMPORARY TABLE t_stream_long (val LONGBLOB)")
            .await?;
        let stmt = conn
            .prep("INSERT INTO t_stream_long (val) VALUES (?)")
            .await?;

        let params = stream::iter([
            Ok(
                vec![StmtParam::from(Param::blob(b"a".as_slice())).long_data(LongDataMode::Always)]
                    .into(),
            ),
            Ok(
                vec![StmtParam::from(Param::blob(b"b".as_slice())).long_data(LongDataMode::Always)]
                    .into(),
            ),
        ]);
        let results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 2);

        let rows: Vec<(Vec<u8>,)> = conn.query("SELECT val FROM t_stream_long").await?;
        assert_eq!(rows, vec![(b"a".to_vec(),), (b"b".to_vec(),)]);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_rows_with_unit_results() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        conn.query_drop(
            "CREATE TEMPORARY TABLE t_stream_units (id INT AUTO_INCREMENT PRIMARY KEY, v INT)",
        )
        .await?;
        let stmt = conn
            .prep("INSERT INTO t_stream_units (v) VALUES (?)")
            .await?;

        let params = stream::iter([
            Ok(vec![StmtParam::from(Param::int(1))].into()),
            Ok(vec![StmtParam::from(Param::int(2))].into()),
        ]);
        let mut results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;

        let mut units = Vec::new();
        while let Some(unit) = results.next().await {
            units.push(unit?);
        }
        assert_eq!(units.len(), 2);
        assert!(units.iter().all(|unit| unit.id() != 0));
        assert_eq!(
            units.iter().map(|unit| unit.affected_rows()).sum::<u64>(),
            2
        );
        drop(results);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_rows_without_params() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT 1").await?;

        let params = stream::iter([Ok(vec![].into()), Ok(vec![].into())]);
        let results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 2);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_stream_prepared_rows_with_borrowed_params() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;

        let values = [Value::from("a"), Value::from("b")];
        let params = stream::iter(
            values
                .iter()
                .map(|value| Ok(vec![StmtParam::from(value)].into())),
        );
        let results = conn
            .exec_prepared_stream(&stmt, params, ExecStreamOptions::default())
            .await?;
        assert_eq!(drain_stmt_stream(results).await?, 2);

        conn.disconnect().await?;
        Ok(())
    }

    #[tokio::test]
    async fn should_exec_prepared_with_reused_types() -> super::Result<()> {
        let mut conn = Conn::new(get_opts()).await?;
        let stmt = conn.prep("SELECT ?").await?;
        let budget = conn.max_allowed_packet();
        let flavor = conn.server_flavor();

        let mut builder = StmtExecuteRequestBuilder::new(
            budget,
            stmt.num_params(),
            conn.query_attributes_enabled(),
        )?
        .server_flavor(flavor);
        builder.add_param(Param::int(1).into())?;
        let first = builder.build(stmt.id())?;
        let metadata = first.metadata().clone();
        let result = conn.exec_prepared(&stmt, first).await?;
        drop(result);

        let mut builder = StmtExecuteRequestBuilder::new(
            budget,
            stmt.num_params(),
            conn.query_attributes_enabled(),
        )?
        .server_flavor(flavor);
        builder.assume_types(&metadata)?;
        builder.add_param(Param::int(2).into())?;
        let second = builder.build(stmt.id())?;
        assert_eq!(second.body()[11], 0);

        let mut result = conn.exec_prepared(&stmt, second).await?;
        let value: i64 = from_row(result.next().await?.unwrap());
        assert_eq!(value, 2);
        drop(result);

        conn.disconnect().await?;
        Ok(())
    }

    #[cfg(feature = "nightly")]
    mod bench {
        use crate::{conn::Conn, queryable::Queryable, test_misc::get_opts};

        #[bench]
        fn simple_exec(bencher: &mut test::Bencher) {
            let mut runtime = tokio::runtime::Runtime::new().unwrap();
            let mut conn = runtime.block_on(Conn::new(get_opts())).unwrap();

            bencher.iter(|| {
                runtime.block_on(conn.query_drop("DO 1")).unwrap();
            });

            runtime.block_on(conn.disconnect()).unwrap();
        }

        #[bench]
        fn select_large_string(bencher: &mut test::Bencher) {
            let mut runtime = tokio::runtime::Runtime::new().unwrap();
            let mut conn = runtime.block_on(Conn::new(get_opts())).unwrap();

            bencher.iter(|| {
                runtime
                    .block_on(conn.query_drop("SELECT REPEAT('A', 10000)"))
                    .unwrap();
            });

            runtime.block_on(conn.disconnect()).unwrap();
        }

        #[bench]
        fn prepared_exec(bencher: &mut test::Bencher) {
            let mut runtime = tokio::runtime::Runtime::new().unwrap();
            let mut conn = runtime.block_on(Conn::new(get_opts())).unwrap();
            let stmt = runtime.block_on(conn.prep("DO 1")).unwrap();

            bencher.iter(|| {
                runtime.block_on(conn.exec_drop(&stmt, ())).unwrap();
            });

            runtime.block_on(conn.close(stmt)).unwrap();
            runtime.block_on(conn.disconnect()).unwrap();
        }

        #[bench]
        fn prepare_and_exec(bencher: &mut test::Bencher) {
            let mut runtime = tokio::runtime::Runtime::new().unwrap();
            let mut conn = runtime.block_on(Conn::new(get_opts())).unwrap();

            bencher.iter(|| {
                runtime.block_on(conn.exec_drop("SELECT ?", (0,))).unwrap();
            });

            runtime.block_on(conn.disconnect()).unwrap();
        }
    }
}
