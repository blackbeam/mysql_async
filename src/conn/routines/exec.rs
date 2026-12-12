use std::collections::VecDeque;

use futures_core::future::BoxFuture;
use futures_util::FutureExt;
use mysql_common::{
    packets::{BulkExecuteRequestBuilder, BulkParam, LongDataMode, StmtExecuteError, StmtParam},
    param::{Param, ParamType},
    params::Params,
    value::Value,
};
#[cfg(feature = "tracing")]
use tracing::{field, info_span, Level, Span};

use crate::{conn::MAX_STATEMENT_PARAMS, BinaryProtocol, Conn, QueryResult, Statement};

use super::Routine;

/// A routine that executes `COM_STMT_EXECUTE`.
#[derive(Debug, Clone)]
pub struct ExecRoutine<'a> {
    stmt: &'a Statement,
    params: Params,
}

impl<'a> ExecRoutine<'a> {
    pub fn new(stmt: &'a Statement, params: Params) -> Self {
        Self { stmt, params }
    }
}

impl Routine<()> for ExecRoutine<'_> {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        #[cfg(feature = "tracing")]
        let span = info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = conn.id(),
            mysql_async.statement.id = self.stmt.id(),
            mysql_async.query.params = field::Empty,
        );

        let expected_num_params = self.stmt.num_params();
        let params = self
            .params
            .into_values(Some(self.stmt.named_params.as_slice()).filter(|x| !x.is_empty()));

        let fut = async move {
            let params = params?;
            #[cfg(feature = "tracing")]
            if tracing::span_enabled!(Level::DEBUG) {
                // The params may contain sensitive data. Restrict to DEBUG.
                // TODO: make more efficient
                // TODO: use intersperse() once stable
                let sep = std::iter::repeat(", ");
                let ps = params
                    .iter()
                    .map(|p| p.as_sql(true))
                    .zip(sep)
                    .map(|(val, sep)| val + sep)
                    .collect::<String>();
                Span::current().record("mysql_async.query.params", ps);
            }

            if params.len() > MAX_STATEMENT_PARAMS {
                Err(StmtExecuteError::TooManyParams {
                    count: params.len(),
                })?
            }

            if expected_num_params as usize != params.len() {
                Err(StmtExecuteError::ParamCountMismatch {
                    expected: usize::from(expected_num_params),
                    actual: params.len(),
                })?
            }

            let mut builder = conn
                .stmt_execute_builder(self.stmt)?
                .server_flavor(conn.server_flavor());
            let chunk_size = builder.chunk_size();

            for param in params {
                if let Some(long) = builder.add_param(StmtParam::from(param))? {
                    if long.param().long_data_policy() != LongDataMode::External {
                        let index = long.index();
                        for chunk in long.chunks(chunk_size) {
                            conn.send_long_data(self.stmt, index, chunk).await?;
                        }
                    }
                }
            }

            let request = builder.build(self.stmt.id())?;
            // Leave the result set pending: this routine is used by `Queryable::exec_iter`,
            // which returns it to the caller as a `QueryResult`.
            let _result = conn.exec_prepared_reset_stale(self.stmt, request).await?;

            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}

struct PendingBulkRow {
    params: Vec<BulkParam<'static>>,
    unknown: Vec<usize>,
}

async fn add_bulk_row(
    conn: &mut Conn,
    stmt: &Statement,
    builder: &mut BulkExecuteRequestBuilder,
    mut row: Vec<BulkParam<'static>>,
) -> crate::Result<()> {
    loop {
        match builder.add_row(row)? {
            None => return Ok(()),
            Some(row_back) => {
                send_bulk_batch(&mut *conn, stmt, builder).await?;
                row = row_back;
            }
        }
    }
}

async fn send_bulk_batch(
    conn: &mut Conn,
    stmt: &Statement,
    builder: &mut BulkExecuteRequestBuilder,
) -> crate::Result<()> {
    let body = builder.build()?.into_body(stmt.id());
    conn.write_command_raw(crate::buffer_pool::PooledBuf::from_vec(body))
        .await?;
    conn.read_result_set::<BinaryProtocol>(true, Some(stmt))
        .await?;
    QueryResult::<'_, '_, BinaryProtocol>::new(&mut *conn)
        .drop_result()
        .await?;
    Ok(())
}

/// A routine that writes one pre-built `COM_STMT_BULK_EXECUTE` command and reads its response.
#[derive(Debug)]
pub(crate) struct BulkCommandRoutine<'s> {
    stmt: &'s Statement,
    body: crate::buffer_pool::PooledBuf,
}

impl<'s> BulkCommandRoutine<'s> {
    pub(crate) fn new(stmt: &'s Statement, body: crate::buffer_pool::PooledBuf) -> Self {
        Self { stmt, body }
    }
}

impl Routine<()> for BulkCommandRoutine<'_> {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        async move {
            // `write_command_raw` clears pending long data, resets the sequence id and writes
            // the already-serialized command payload.
            conn.write_command_raw(self.body).await?;
            conn.read_result_set::<BinaryProtocol>(true, Some(self.stmt))
                .await
        }
        .boxed()
    }
}

/// A routine that executes `COM_STMT_BULK_EXECUTE` (MariaDb feature).
#[derive(Debug, Clone)]
pub struct ExecBulkRoutine<'a, I> {
    stmt: &'a Statement,
    params_iter: I,
}

impl<'a, I> ExecBulkRoutine<'a, I> {
    pub fn new(stmt: &'a Statement, params: I) -> Self {
        Self {
            stmt,
            params_iter: params,
        }
    }
}

impl<P: Into<Params> + Send, I: IntoIterator<Item = P> + Send> Routine<()>
    for ExecBulkRoutine<'_, I>
where
    <I as IntoIterator>::IntoIter: Send,
{
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        let Self {
            stmt,
            params_iter: params,
        } = self;

        #[cfg(feature = "tracing")]
        let span = info_span!(
            "mysql_async::exec",
            mysql_async.connection.id = conn.id(),
            mysql_async.statement.id = stmt.id(),
            mysql_async.query.params = field::Empty,
        );

        // TODO: MariadbCapabilities::MARIADB_CLIENT_BULK_UNIT_RESULTS

        let fut = async move {
            let max_allowed_packet = conn.stream_ref()?.get_max_allowed_packet();
            let named = if stmt.named_params.is_empty() {
                None
            } else {
                Some(stmt.named_params.as_slice())
            };
            let mut builder = BulkExecuteRequestBuilder::new(max_allowed_packet, stmt.num_params());

            let mut column_types: Vec<Option<ParamType>> = Vec::new();
            let mut pending: VecDeque<PendingBulkRow> = VecDeque::new();

            for params in params {
                let values = params.into().into_values(named)?;
                let mut row = Vec::with_capacity(values.len());
                let mut unknown = Vec::new();
                let mut types_changed = false;

                for (index, value) in values.into_iter().enumerate() {
                    if index >= column_types.len() {
                        column_types.resize(index + 1, None);
                    }

                    match value {
                        Value::NULL => match column_types[index] {
                            Some(ty) => row.push(Param::null_as(ty).into()),
                            None => {
                                row.push(Param::null().into());
                                unknown.push(index);
                            }
                        },
                        value => {
                            let param = Param::from(value);
                            if column_types[index].is_none() {
                                column_types[index] =
                                    Some(param.param_type().unwrap_or(ParamType::Null));
                                types_changed = true;
                            }
                            row.push(param.into());
                        }
                    }
                }

                pending.push_back(PendingBulkRow {
                    params: row,
                    unknown,
                });

                if types_changed {
                    for row in &mut pending {
                        let mut i = 0;
                        while i < row.unknown.len() {
                            let index = row.unknown[i];
                            if let Some(Some(ty)) = column_types.get(index) {
                                row.params[index] = Param::null_as(*ty).into();
                                row.unknown.swap_remove(i);
                            } else {
                                i += 1;
                            }
                        }
                    }
                }

                while pending.front().is_some_and(|row| row.unknown.is_empty()) {
                    let row = pending.pop_front().unwrap();
                    add_bulk_row(&mut *conn, stmt, &mut builder, row.params).await?;
                }
            }

            while let Some(mut row) = pending.pop_front() {
                for index in row.unknown {
                    row.params[index] = Param::null_as(ParamType::VarString).into();
                }
                add_bulk_row(&mut *conn, stmt, &mut builder, row.params).await?;
            }

            if builder.has_rows() {
                send_bulk_batch(&mut *conn, stmt, &mut builder).await?;
            }

            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}
