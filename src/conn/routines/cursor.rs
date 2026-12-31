use std::num::NonZeroU32;

use futures_core::future::BoxFuture;
use futures_util::FutureExt;
use mysql_common::{
    constants::{CapabilityFlags, Command, CursorType, StatusFlags},
    packets::ComStmtExecuteRequestBuilder,
    proto::MySerialize,
    value::Value,
};
#[cfg(feature = "tracing")]
use tracing::info_span;

use crate::{
    queryable::{query_result::ResultSetMeta, Protocol},
    BinaryProtocol, Conn, QueryResult, Statement,
};

use super::Routine;

/// Offset of the cursor type in a `COM_STMT_EXECUTE` packet: it follows the command and the statement id.
const CURSOR_TYPE_OFFSET: usize = 5;

/// A routine that executes `COM_STMT_EXECUTE` asking for a read-only cursor.
///
/// Evaluates to `false` if the server didn't open one. The result, if any, is pending then.
#[derive(Debug, Clone)]
pub struct OpenCursorRoutine<'a> {
    stmt: &'a Statement,
    params: Vec<Value>,
}

impl<'a> OpenCursorRoutine<'a> {
    /// The number of `params` must be that of `stmt`.
    pub fn new(stmt: &'a Statement, params: Vec<Value>) -> Self {
        Self { stmt, params }
    }
}

impl Routine<bool> for OpenCursorRoutine<'_> {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<bool>>
    where
        Self: 'a,
    {
        #[cfg(feature = "tracing")]
        let span = info_span!(
            "mysql_async::open_cursor",
            mysql_async.connection.id = conn.id(),
            mysql_async.statement.id = self.stmt.id(),
        );

        let fut = async move {
            let stmt_id = self.stmt.id();
            let (request, as_long_data) =
                ComStmtExecuteRequestBuilder::new(stmt_id).build(&self.params);

            if as_long_data {
                conn.send_long_data(stmt_id, self.params.iter()).await?;
            }

            // `mysql_common` always writes `CURSOR_TYPE_NO_CURSOR`.
            let mut body = Vec::new();
            request.serialize(&mut body);
            body[CURSOR_TYPE_OFFSET] = CursorType::CURSOR_TYPE_READ_ONLY.bits();

            conn.write_command_data(Command::COM_STMT_EXECUTE, &body[1..])
                .await?;
            conn.read_result_set::<BinaryProtocol>(true, Some(self.stmt))
                .await?;

            if QueryResult::<BinaryProtocol>::new(&mut *conn)
                .columns_ref()
                .is_empty()
            {
                return Ok(false);
            }

            // Without `CLIENT_DEPRECATE_EOF` the status came with the EOF packet that follows the columns.
            if conn.has_capabilities(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
                let packet = match conn.read_packet().await {
                    Ok(packet) => packet,
                    Err(error) => {
                        conn.set_pending_result(None)?;
                        return Err(error);
                    }
                };
                if !BinaryProtocol::is_last_result_set_packet(conn.capabilities(), &packet) {
                    // It's a row: the server is sending the whole result.
                    return Ok(false);
                }
                if !has_cursor(conn) {
                    conn.set_pending_result(None)?;
                    return Ok(false);
                }
            } else if !has_cursor(conn) {
                return Ok(false);
            }

            conn.set_pending_result(None)?;
            Ok(true)
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}

fn has_cursor(conn: &Conn) -> bool {
    conn.status()
        .contains(StatusFlags::SERVER_STATUS_CURSOR_EXISTS)
}

/// A routine that executes `COM_STMT_FETCH`. The rows are pending after it.
#[derive(Debug, Clone)]
pub struct FetchCursorRoutine<'a> {
    stmt: &'a Statement,
    count: NonZeroU32,
}

impl<'a> FetchCursorRoutine<'a> {
    pub fn new(stmt: &'a Statement, count: NonZeroU32) -> Self {
        Self { stmt, count }
    }
}

impl Routine<()> for FetchCursorRoutine<'_> {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        #[cfg(feature = "tracing")]
        let span = info_span!(
            "mysql_async::fetch_cursor",
            mysql_async.connection.id = conn.id(),
            mysql_async.statement.id = self.stmt.id(),
        );

        let fut = async move {
            let mut data = [0; 8];
            data[..4].copy_from_slice(&self.stmt.id().to_le_bytes());
            data[4..].copy_from_slice(&self.count.get().to_le_bytes());
            conn.write_command_data(Command::COM_STMT_FETCH, data)
                .await?;
            conn.set_pending_result(Some(ResultSetMeta::Binary(self.stmt.columns())))?;
            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}
