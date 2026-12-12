// Copyright (c) 2017 Anatoly Ikorsky
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use arc_swap::ArcSwapOption;
use futures_core::Stream;
use futures_util::{stream, FutureExt, StreamExt};
use mysql_common::{
    constants::StmtBulkExecuteFlags,
    io::ParseBuf,
    named_params::ParsedNamedParams,
    packets::{
        BulkExecuteRequestBuilder, BulkParam, ComStmtClose, StmtExecuteError,
        StmtExecuteRequestBuilder, StmtPacket, StmtParam,
    },
};

use std::{
    borrow::Cow,
    collections::VecDeque,
    fmt,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use crate::{
    conn::routines::{ExecBulkRoutine, ExecRoutine, PrepareRoutine},
    consts::CapabilityFlags,
    error::*,
    from_row,
    io::MetadataPacketTooLarge,
    Column, Conn, LongDataMode, Params,
};

use super::AsQuery;

/// Result of one executed unit.
///
/// For `exec_prepared_stream` the unit is one parameter row; for
/// `exec_bulk_stream` it is one bulk unit (and requires `SEND_UNIT_RESULTS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UnitResult {
    id: u64,
    affected_rows: u64,
}

impl UnitResult {
    pub(crate) fn new(id: u64, affected_rows: u64) -> Self {
        Self { id, affected_rows }
    }

    /// Server-reported id; 0 when the server did not report one.
    ///
    /// For `INSERT` this is the generated id (the last one for a bulk unit), for `UPDATE` it may
    /// be `LAST_INSERT_ID(expr)`, and for `DELETE` it is 0.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Number of affected rows reported by the server for this unit.
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
    }
}

/// Aggregate result of a bulk execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BulkSummary {
    /// Number of input rows.
    pub rows: u64,
    /// Number of sent batches.
    pub batches: u64,
    /// Sum of server-reported affected rows.
    ///
    /// This is `affected_rows` semantics, not a physical row count: `CLIENT_FOUND_ROWS`,
    /// `ON DUPLICATE KEY UPDATE`, `REPLACE`, triggers and multi-result statements affect it.
    pub affected_rows: u64,
    /// Last non-zero server-reported insert id, if any.
    ///
    /// With `SEND_UNIT_RESULTS` this is the last non-zero unit id. Without it MariaDB may report
    /// the first id of a batch, so do not use it as the last generated id.
    pub last_insert_id: Option<u64>,
}

/// Result of [`crate::conn::BulkExecutor::finish`]/`execute`.
#[derive(Debug, Default)]
pub struct BulkResult {
    pub units: Vec<UnitResult>,
    pub summary: BulkSummary,
}

/// Options for [`crate::Queryable::exec_bulk_stream`].
#[derive(Debug, Clone, Copy, Default)]
pub struct BulkStreamOptions {
    /// Request and stream per-unit results (`SEND_UNIT_RESULTS`).
    pub unit_results: bool,
}

impl BulkStreamOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn unit_results(mut self, unit_results: bool) -> Self {
        self.unit_results = unit_results;
        self
    }
}

/// Stream of [`UnitResult`] produced by [`crate::Queryable::exec_bulk_stream`].
///
/// The stream is lazy: rows are not sent until it is polled. Consume it to completion (or call
/// [`BulkResultStream::finish`]) to execute all rows. Dropping it cancels the remaining work;
/// already completed batches are not rolled back. Dropping it while a MySQL command is in flight
/// leaves the connection unusable. When `unit_results == false` the stream yields no items, but
/// it still has to be polled (or finished) to execute the rows.
#[must_use = "consume the stream or call finish(); dropping it cancels the remaining rows"]
pub struct BulkResultStream<'a> {
    inner: Pin<Box<dyn Stream<Item = Result<UnitResult>> + Send + 'a>>,
    summary: Arc<Mutex<BulkSummary>>,
}

impl<'a> BulkResultStream<'a> {
    pub(crate) fn new<S>(
        conn: &'a mut Conn,
        stmt: &'a Statement,
        source: S,
        options: BulkStreamOptions,
    ) -> Self
    where
        S: Stream<Item = Result<Vec<BulkParam<'a>>>> + Send + 'a,
    {
        let mut builder =
            BulkExecuteRequestBuilder::new(conn.max_allowed_packet(), stmt.num_params());
        if options.unit_results {
            builder = builder.with_results();
        }

        let summary = Arc::new(Mutex::new(BulkSummary::default()));
        let state = BulkStreamState {
            conn,
            stmt,
            source: Box::pin(source),
            builder,
            pending: VecDeque::new(),
            summary: BulkSummary::default(),
            shared: Arc::clone(&summary),
            done: false,
        };

        let inner = stream::unfold(state, |mut state| async move {
            loop {
                if let Some(unit) = state.pending.pop_front() {
                    return Some((Ok(unit), state));
                }

                if state.done {
                    state.publish();
                    return None;
                }

                match state.source.next().await {
                    Some(Ok(row)) => {
                        if let Err(err) = state.push(row).await {
                            state.done = true;
                            state.publish();
                            return Some((Err(err), state));
                        }
                    }
                    Some(Err(err)) => {
                        state.done = true;
                        state.publish();
                        return Some((Err(err), state));
                    }
                    None => {
                        if let Err(err) = state.flush().await {
                            state.done = true;
                            state.publish();
                            return Some((Err(err), state));
                        }
                        state.done = true;
                        state.publish();

                        if let Some(unit) = state.pending.pop_front() {
                            return Some((Ok(unit), state));
                        }
                        return None;
                    }
                }
            }
        })
        .boxed();

        Self { inner, summary }
    }

    /// Returns the current aggregate summary.
    pub fn summary(&self) -> BulkSummary {
        *self.summary.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// Consumes the stream, reads all remaining unit results and returns the summary.
    pub async fn finish(mut self) -> Result<BulkSummary> {
        while let Some(item) = self.next().await {
            item?;
        }
        Ok(self.summary())
    }
}

impl<'a> Stream for BulkResultStream<'a> {
    type Item = Result<UnitResult>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

struct BulkStreamState<'a, S> {
    conn: &'a mut Conn,
    stmt: &'a Statement,
    source: Pin<Box<S>>,
    builder: BulkExecuteRequestBuilder,
    pending: VecDeque<UnitResult>,
    summary: BulkSummary,
    shared: Arc<Mutex<BulkSummary>>,
    done: bool,
}

impl<'a, S> BulkStreamState<'a, S> {
    fn publish(&self) {
        *self.shared.lock().unwrap_or_else(|err| err.into_inner()) = self.summary;
    }

    async fn push(&mut self, row: Vec<BulkParam<'a>>) -> Result<()> {
        let mut row = Some(row);
        while let Some(values) = row.take() {
            row = match self.builder.add_row(values)? {
                Some(values) => {
                    self.flush().await?;
                    Some(values)
                }
                None => None,
            };
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        if !self.builder.has_rows() {
            return Ok(());
        }

        let request = self.builder.build()?;
        let rows = request.row_count() as u64;
        let unit_results = request
            .flags()
            .contains(StmtBulkExecuteFlags::SEND_UNIT_RESULTS);
        let result = self.conn.exec_bulk(self.stmt, request).await?;

        let (units, affected_rows) = if unit_results {
            let mut units = Vec::new();
            let mut result = result;
            while let Some(row) = result.next().await? {
                let (id, affected_rows): (u64, u64) = from_row(row);
                units.push(UnitResult::new(id, affected_rows));
            }
            let affected_rows = units.iter().map(|unit| unit.affected_rows()).sum();
            (units, affected_rows)
        } else {
            result.drop_result().await?;
            (Vec::new(), self.conn.affected_rows())
        };

        let last_insert_id = units
            .iter()
            .rev()
            .find_map(|unit| (unit.id() != 0).then_some(unit.id()))
            .or_else(|| self.conn.last_insert_id());

        self.summary.rows += rows;
        self.summary.batches += 1;
        self.summary.affected_rows += affected_rows;
        if last_insert_id.is_some() {
            self.summary.last_insert_id = last_insert_id;
        }
        self.pending.extend(units);
        self.publish();

        Ok(())
    }
}

/// One prepared-statement execution: parameters and optional query attributes in wire order.
///
/// Entries are sent in insertion order. The first `num_params` entries belong to the statement;
/// any extra entries are query attributes and must be named. Names may also be assigned to
/// statement parameters. Query attributes require a negotiated `CLIENT_QUERY_ATTRIBUTES`
/// capability and cannot use long data.
#[derive(Debug, Clone, Default)]
pub struct StmtParams<'a> {
    entries: Vec<StmtParamEntry<'a>>,
}

/// One entry of [`StmtParams`], in wire order.
#[derive(Debug, Clone)]
pub(crate) struct StmtParamEntry<'a> {
    name: Option<String>,
    param: StmtParam<'a>,
}

impl<'a> StmtParams<'a> {
    /// Creates a list of unnamed statement parameters.
    pub fn new(params: impl IntoIterator<Item = StmtParam<'a>>) -> Self {
        Self {
            entries: params.into_iter().map(StmtParamEntry::param).collect(),
        }
    }

    /// Appends an unnamed entry.
    pub fn param(mut self, param: StmtParam<'a>) -> Self {
        self.entries.push(StmtParamEntry::param(param));
        self
    }

    /// Appends a named entry.
    ///
    /// The first `num_params` entries are statement parameters (the server also turns their
    /// names into attributes); later entries are query attributes. Names are copied into owned
    /// storage.
    pub fn named(mut self, name: impl Into<String>, param: StmtParam<'a>) -> Self {
        self.entries.push(StmtParamEntry::named(name, param));
        self
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Entries in wire order; `None` means an unnamed parameter.
    pub fn iter(&self) -> impl Iterator<Item = (Option<&str>, &StmtParam<'a>)> {
        self.entries
            .iter()
            .map(|entry| (entry.name.as_deref(), &entry.param))
    }

    pub(crate) fn into_entries(self) -> Vec<StmtParamEntry<'a>> {
        self.entries
    }
}

impl<'a> StmtParamEntry<'a> {
    fn param(param: StmtParam<'a>) -> Self {
        Self { name: None, param }
    }

    fn named(name: impl Into<String>, param: StmtParam<'a>) -> Self {
        Self {
            name: Some(name.into()),
            param,
        }
    }

    pub(crate) fn into_parts(self) -> (Option<String>, StmtParam<'a>) {
        (self.name, self.param)
    }

    pub(crate) fn param_mut(&mut self) -> &mut StmtParam<'a> {
        &mut self.param
    }
}

impl<'a> From<Vec<StmtParam<'a>>> for StmtParams<'a> {
    fn from(params: Vec<StmtParam<'a>>) -> Self {
        Self::new(params)
    }
}

impl<'a, const N: usize> From<[StmtParam<'a>; N]> for StmtParams<'a> {
    fn from(params: [StmtParam<'a>; N]) -> Self {
        Self::new(params)
    }
}

impl<'a> FromIterator<StmtParam<'a>> for StmtParams<'a> {
    fn from_iter<T: IntoIterator<Item = StmtParam<'a>>>(iter: T) -> Self {
        Self::new(iter)
    }
}

/// Stream of [`UnitResult`] produced by [`crate::Queryable::exec_prepared_stream`].
///
/// The stream is lazy: rows are not sent until it is polled. Consume it to completion or call
/// [`StmtResultStream::finish`] to execute all rows. Dropping it cancels the remaining work;
/// already executed rows are not rolled back. Dropping it while a MySQL command is in flight
/// leaves the connection unusable.
#[must_use = "consume the stream or call finish(); dropping it cancels the remaining rows"]
pub struct StmtResultStream<'a> {
    inner: Pin<Box<dyn Stream<Item = Result<UnitResult>> + Send + 'a>>,
}

impl<'a> StmtResultStream<'a> {
    pub(crate) fn new<S>(
        conn: &'a mut Conn,
        stmt: &'a Statement,
        source: S,
        options: ExecStreamOptions,
    ) -> Result<Self>
    where
        S: Stream<Item = Result<StmtParams<'a>>> + Send + 'a,
    {
        let builder = conn
            .stmt_execute_builder(stmt)?
            .server_flavor(conn.server_flavor());
        let state = StmtStreamState {
            conn,
            stmt,
            source: Box::pin(source),
            options,
            builder,
            done: false,
        };

        let inner = stream::unfold(state, |mut state| async move {
            match state.next_unit().await {
                Ok(Some(unit)) => Some((Ok(unit), state)),
                Ok(None) => None,
                Err(err) => {
                    state.done = true;
                    Some((Err(err), state))
                }
            }
        })
        .boxed();

        Ok(Self { inner })
    }

    /// Consumes the stream and executes all remaining rows.
    pub async fn finish(mut self) -> Result<()> {
        while let Some(item) = self.next().await {
            item?;
        }
        Ok(())
    }
}

impl<'a> Stream for StmtResultStream<'a> {
    type Item = Result<UnitResult>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

struct StmtStreamState<'a, S> {
    conn: &'a mut Conn,
    stmt: &'a Statement,
    source: Pin<Box<S>>,
    options: ExecStreamOptions,
    builder: StmtExecuteRequestBuilder,
    done: bool,
}

impl<'a, S> StmtStreamState<'a, S>
where
    S: Stream<Item = Result<StmtParams<'a>>>,
{
    async fn next_unit(&mut self) -> Result<Option<UnitResult>> {
        if self.done {
            return Ok(None);
        }

        let params = match self.source.next().await {
            Some(item) => item?,
            None => {
                self.done = true;
                return Ok(None);
            }
        };

        let num_params = usize::from(self.stmt.num_params());
        let entries = params.into_entries();

        if entries.len() < num_params {
            return Err(StmtExecuteError::ParamCountMismatch {
                expected: num_params,
                actual: entries.len(),
            }
            .into());
        }

        if self.options.type_reuse == TypeReuse::Never {
            self.builder.reset();
        }
        let chunk_size = self.builder.chunk_size();

        for (index, entry) in entries.into_iter().enumerate() {
            let (name, param) = entry.into_parts();
            if param.long_data_policy() == LongDataMode::External {
                return Err(DriverError::Stmt(StmtError::ExternalLongDataInStream).into());
            }

            let long = match name {
                Some(name) => self.builder.add_named_param(name, param)?,
                None => self.builder.add_param(param)?,
            };

            if let Some(long) = long {
                if index >= num_params {
                    return Err(StmtExecuteError::AttributeWithLongData {
                        index: long.index() as usize,
                    }
                    .into());
                }
                let index = long.index();
                for chunk in long.chunks(chunk_size) {
                    self.conn.send_long_data(self.stmt, index, chunk).await?;
                }
            }
        }

        let request = self.builder.build(self.stmt.id())?;
        let long_data = request.long_data_params().to_vec();
        let body = request.into_body();

        self.conn
            .exec_prepared_body(self.stmt, body, long_data, false)
            .await?
            .drop_result()
            .await?;

        Ok(Some(UnitResult::new(
            self.conn.last_insert_id().unwrap_or(0),
            self.conn.affected_rows(),
        )))
    }
}

/// Parameter type reuse policy for [`crate::Queryable::exec_prepared_stream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TypeReuse {
    /// Send the type array on every request.
    Never,

    /// Send the type array for the first request; subsequent requests omit it when their
    /// parameter metadata matches the last successfully executed request.
    #[default]
    IfSame,
}

/// Options for [`crate::Queryable::exec_prepared_stream`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ExecStreamOptions {
    /// Parameter type reuse policy; [`TypeReuse::IfSame`] by default.
    pub type_reuse: TypeReuse,
}

impl ExecStreamOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn type_reuse(mut self, type_reuse: TypeReuse) -> Self {
        self.type_reuse = type_reuse;
        self
    }
}

/// Result of a `StatementLike::to_statement` call.
pub enum ToStatementResult<'a> {
    /// Statement is immediately available.
    Immediate(Statement),
    /// We need some time to get a statement and the operation itself may fail.
    Mediate(crate::BoxFuture<'a, Statement>),
}

pub trait StatementLike: Send + Sync {
    /// Returns a statement.
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a;
}

fn to_statement_move<'a, T: AsQuery + 'a>(
    stmt: T,
    conn: &'a mut crate::Conn,
) -> ToStatementResult<'a> {
    let fut = async move {
        let query = stmt.as_query();
        let parsed = ParsedNamedParams::parse(query.as_ref())?;
        let inner_stmt = match conn.get_cached_stmt(parsed.query()) {
            Some(inner_stmt) => inner_stmt,
            None => {
                conn.prepare_statement(Cow::Borrowed(parsed.query()))
                    .await?
            }
        };
        Ok(Statement::new(
            inner_stmt,
            parsed
                .params()
                .iter()
                .map(|x| x.as_ref().to_vec())
                .collect::<Vec<_>>(),
        ))
    }
    .boxed();
    ToStatementResult::Mediate(fut)
}

impl StatementLike for Cow<'_, str> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for &'_ str {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for String {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Box<str> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Arc<str> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Cow<'_, [u8]> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for &'_ [u8] {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Vec<u8> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Box<[u8]> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Arc<[u8]> {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        to_statement_move(self, conn)
    }
}

impl StatementLike for Statement {
    fn to_statement<'a>(self, _conn: &'a mut crate::Conn) -> ToStatementResult<'static>
    where
        Self: 'a,
    {
        ToStatementResult::Immediate(self.clone())
    }
}

impl<T: StatementLike + Clone> StatementLike for &'_ T {
    fn to_statement<'a>(self, conn: &'a mut crate::Conn) -> ToStatementResult<'a>
    where
        Self: 'a,
    {
        self.clone().to_statement(conn)
    }
}

/// Statement data.
#[derive(Debug, Eq, PartialEq)]
pub struct StmtInner {
    pub(crate) raw_query: Arc<[u8]>,
    columns: Option<Arc<[Column]>>,
    /// This cached value overrides the column metadata stored in the `inner` field.
    ///
    /// See MARIADB_CLIENT_CACHE_METADATA capability.
    columns_cache: ColumnCache,
    params: Option<Box<[Column]>>,
    stmt_packet: StmtPacket,
    connection_id: u32,
}

impl StmtInner {
    pub(crate) fn from_payload(
        pld: &[u8],
        connection_id: u32,
        raw_query: Arc<[u8]>,
    ) -> std::io::Result<Self> {
        let stmt_packet = ParseBuf(pld).parse(())?;

        Ok(Self {
            raw_query,
            columns: None,
            columns_cache: ColumnCache::new(),
            params: None,
            stmt_packet,
            connection_id,
        })
    }

    pub(crate) fn with_params(mut self, params: Vec<Column>) -> Self {
        self.params = if params.is_empty() {
            None
        } else {
            Some(params.into_boxed_slice())
        };
        self
    }

    pub(crate) fn with_columns(mut self, columns: Vec<Column>) -> Self {
        self.columns = if columns.is_empty() {
            None
        } else {
            Some(Arc::from(columns))
        };
        self
    }

    pub(crate) fn columns(&self) -> Arc<[Column]> {
        self.columns_cache
            .get_columns()
            .or_else(|| self.columns.clone())
            .unwrap_or_default()
    }

    pub fn update_columns_metadata(&self, columns: Arc<[Column]>) {
        self.columns_cache.set_columns(columns);
    }

    pub(crate) fn params(&self) -> &[Column] {
        self.params.as_ref().map(AsRef::as_ref).unwrap_or(&[])
    }

    pub(crate) fn id(&self) -> u32 {
        self.stmt_packet.statement_id()
    }

    pub(crate) const fn connection_id(&self) -> u32 {
        self.connection_id
    }

    pub(crate) fn num_params(&self) -> u16 {
        self.stmt_packet.num_params()
    }

    pub(crate) fn num_columns(&self) -> u16 {
        self.stmt_packet.num_columns()
    }
}

/// Prepared statement.
///
/// Statement is only valid for connection with id `Statement::connection_id()`.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Statement {
    pub(crate) inner: Arc<StmtInner>,
    /// An empty vector in case of no named params.
    pub(crate) named_params: Vec<Vec<u8>>,
}

impl Statement {
    pub(crate) fn new(inner: Arc<StmtInner>, named_params: Vec<Vec<u8>>) -> Self {
        Self {
            inner,
            named_params,
        }
    }

    /// Returned columns.
    pub fn columns(&self) -> Arc<[Column]> {
        self.inner.columns()
    }

    /// Overrides columns metadata for this statement.
    ///
    /// See MARIADB_CLIENT_CACHE_METADATA capability.
    pub(crate) fn update_columns_metadata(&self, columns: Arc<[Column]>) {
        self.inner.update_columns_metadata(columns);
    }

    /// Required parameters.
    pub fn params(&self) -> &[Column] {
        self.inner.params()
    }

    /// MySql statement identifier.
    pub fn id(&self) -> u32 {
        self.inner.id()
    }

    /// MySql connection identifier.
    pub fn connection_id(&self) -> u32 {
        self.inner.connection_id()
    }

    /// Number of parameters.
    pub fn num_params(&self) -> u16 {
        self.inner.num_params()
    }

    /// Number of columns.
    pub fn num_columns(&self) -> u16 {
        self.inner.num_columns()
    }
}

impl crate::Conn {
    pub(crate) fn check_metadata_count(&self, count: u64) -> Result<usize> {
        let capacity_limit = isize::MAX as usize / std::mem::size_of::<Column>();
        let limit = self
            .opts()
            .max_metadata_count()
            .unwrap_or(capacity_limit)
            .min(capacity_limit);
        match usize::try_from(count) {
            Ok(count) if count <= limit => Ok(count),
            _ => Err(DriverError::MetadataCountExceeded { count, limit }.into()),
        }
    }

    /// Low-level helpers, that reads the given number of column packets terminated by EOF packet.
    ///
    /// Requires `num > 0`.
    pub(crate) async fn read_column_defs(&mut self, num: u64) -> Result<Vec<Column>> {
        let num = self.check_metadata_count(num)?;
        debug_assert!(num > 0);
        let byte_limit = self.opts().max_metadata_bytes();
        let limit = byte_limit.unwrap_or(usize::MAX);
        let mut remaining = limit;
        let mut defs = Vec::new();
        for _ in 0..num {
            let packet = match self
                .read_packet_with_metadata_limit(byte_limit.map(|_| remaining))
                .await
            {
                Err(Error::Io(IoError::Io(err)))
                    if err
                        .get_ref()
                        .is_some_and(|err| err.is::<MetadataPacketTooLarge>()) =>
                {
                    return Err(DriverError::MetadataBytesExceeded { limit }.into());
                }
                result => result?,
            };
            remaining = remaining
                .checked_sub(packet.len())
                .ok_or(DriverError::MetadataBytesExceeded { limit })?;
            defs.try_reserve(1)
                .map_err(DriverError::MetadataAllocationFailed)?;
            defs.push(ParseBuf(&packet).parse(())?);
        }

        if !self.has_capabilities(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
            self.read_packet().await?;
        }

        Ok(defs)
    }

    /// Helper, that retrieves `Statement` from `StatementLike`.
    pub(crate) async fn get_statement<U>(&mut self, stmt_like: U) -> Result<Statement>
    where
        U: StatementLike,
    {
        match stmt_like.to_statement(self) {
            ToStatementResult::Immediate(statement) => Ok(statement),
            ToStatementResult::Mediate(statement) => statement.await,
        }
    }

    /// Low-level helper, that prepares the given statement.
    ///
    /// `raw_query` is a query with `?` placeholders (if any).
    async fn prepare_statement(&mut self, raw_query: Cow<'_, [u8]>) -> Result<Arc<StmtInner>> {
        let inner_stmt = self.routine(PrepareRoutine::new(raw_query)).await?;

        if let Some(old_stmt) = self.cache_stmt(&inner_stmt) {
            self.close_statement(old_stmt.id()).await?;
        }

        Ok(inner_stmt)
    }

    /// Helper, that executes the given statement with the given params.
    pub(crate) async fn execute_statement<P>(
        &mut self,
        statement: &Statement,
        params: P,
    ) -> Result<()>
    where
        P: Into<Params>,
    {
        self.validate_statement(statement)?;
        self.routine(ExecRoutine::new(statement, params.into()))
            .await?;
        Ok(())
    }

    /// Helper, that executes the given statement as a bulk operation
    ///
    /// Available in MariaDb with MARIADB_CLIENT_STMT_BULK_OPERATIONS capability.
    pub(crate) async fn execute_bulk<P, I>(
        &mut self,
        statement: &Statement,
        params: I,
    ) -> Result<()>
    where
        P: Into<Params> + Send,
        I: IntoIterator<Item = P> + Send,
        I::IntoIter: Send,
    {
        self.validate_statement(statement)?;
        self.routine(ExecBulkRoutine::new(statement, params))
            .await?;
        Ok(())
    }

    /// Helper, that closes statement with the given id.
    pub(crate) async fn close_statement(&mut self, id: u32) -> Result<()> {
        self.stmt_cache_mut().remove(id);
        self.write_command(&ComStmtClose::new(id)).await
    }
}

struct ColumnCache {
    columns: ArcSwapOption<Arc<[Column]>>,
}

impl ColumnCache {
    fn new() -> Self {
        Self {
            columns: ArcSwapOption::const_empty(),
        }
    }

    fn get_columns(&self) -> Option<Arc<[Column]>> {
        self.columns.load_full().map(|x| (*x).clone())
    }

    fn set_columns(&self, new_columns: Arc<[Column]>) {
        self.columns.store(Some(Arc::new(new_columns)));
    }
}

impl fmt::Debug for ColumnCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ColumnCache")
            .field("columns", &self.get_columns())
            .finish()
    }
}

impl PartialEq for ColumnCache {
    fn eq(&self, other: &Self) -> bool {
        self.get_columns() == other.get_columns()
    }
}

impl Eq for ColumnCache {}

#[cfg(test)]
mod tests {
    use super::{ColumnCache, ExecStreamOptions, StmtParams, TypeReuse};
    use crate::{Column, Param, StmtParam};
    use mysql_common::constants::ColumnType;
    use std::{sync::Arc, thread};

    const ROUNDS: usize = if cfg!(miri) { 8 } else { 10_000 };

    fn columns(table: &str, len: usize) -> Arc<[Column]> {
        (0..len)
            .map(|_| Column::new(ColumnType::MYSQL_TYPE_LONG).with_table(table.as_bytes()))
            .collect::<Vec<_>>()
            .into()
    }

    #[test]
    fn exec_stream_options_default_to_if_same() {
        assert_eq!(ExecStreamOptions::default().type_reuse, TypeReuse::IfSame);
        assert_eq!(ExecStreamOptions::new().type_reuse, TypeReuse::IfSame);
    }

    #[test]
    fn stmt_params_preserves_named_and_unnamed_order() {
        let params = StmtParams::default()
            .named("first", StmtParam::from(Param::int(1)))
            .param(StmtParam::from(Param::int(2)))
            .named("third", StmtParam::from(Param::int(3)));

        let names: Vec<_> = params.iter().map(|(name, _)| name).collect();
        assert_eq!(names, [Some("first"), None, Some("third")]);
    }

    #[test]
    fn reader_keeps_columns_alive_while_writer_replaces_them() {
        let cache = Arc::new(ColumnCache::new());
        cache.set_columns(columns("t", 42));

        let writer = {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                for _ in 0..ROUNDS {
                    cache.set_columns(columns("t", 46));
                    cache.set_columns(columns("t", 42));
                }
            })
        };

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let cache = Arc::clone(&cache);
                thread::spawn(move || {
                    for _ in 0..ROUNDS {
                        let Some(columns) = cache.get_columns() else {
                            continue;
                        };
                        for column in columns.iter() {
                            assert_eq!(column.table_str(), "t");
                        }
                    }
                })
            })
            .collect();

        writer.join().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
    }
}
