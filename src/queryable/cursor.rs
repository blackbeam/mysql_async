// Copyright (c) 2026 mysql_async contributors
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use std::{num::NonZeroU32, sync::Arc};

use mysql_common::named_params::ParsedNamedParams;

use crate::{
    conn::routines::{FetchCursorRoutine, OpenCursorRoutine, PrepareRoutine},
    error::*,
    BinaryProtocol, Column, Conn, Params, QueryResult, Statement,
};

use super::AsQuery;

/// Read-only server-side cursor (see [`Conn::open_cursor`]).
///
/// Cursor is only valid for the connection that opened it, and until the end of the transaction
/// it was opened in.
#[derive(Debug)]
pub struct Cursor {
    stmt: Statement,
}

impl Cursor {
    /// Returned columns.
    pub fn columns(&self) -> Arc<[Column]> {
        self.stmt.columns()
    }
}

impl Conn {
    /// Opens a server-side cursor over the result of the given query.
    ///
    /// Unlike a [`QueryResult`], an open cursor doesn't occupy the connection: other queries may run,
    /// and other cursors may be opened and fetched, between calls to [`Conn::fetch_cursor`].
    ///
    /// The server computes the whole result, into a temporary table, before this function returns.
    ///
    /// Emits [`DriverError::CursorNotOpened`] if the server gives no cursor for the query. Note that
    /// the query was executed in this case.
    ///
    /// The statement bypasses the statement cache, because the server allows only one open cursor
    /// per statement. It lives until [`Conn::close_cursor`] or until the connection is reset.
    ///
    /// ```rust
    /// # use mysql_async::test_misc::get_opts;
    /// # #[tokio::main]
    /// # async fn main() -> mysql_async::Result<()> {
    /// use mysql_async::*;
    /// use std::num::NonZeroU32;
    ///
    /// let mut conn = Conn::new(get_opts()).await?;
    /// let count = NonZeroU32::new(2).unwrap();
    ///
    /// let query = "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3";
    /// let mut cursor = conn.open_cursor(query, ()).await?;
    /// let mut fetched: Vec<Vec<u32>> = Vec::new();
    /// loop {
    ///     let rows = conn.fetch_cursor(&mut cursor, count).await?;
    ///     fetched.push(rows.collect_and_drop().await?);
    ///     if fetched.last().unwrap().len() < 2 {
    ///         break;
    ///     }
    /// }
    /// conn.close_cursor(cursor).await?;
    ///
    /// assert_eq!(fetched, [vec![1, 2], vec![3]]);
    /// # conn.disconnect().await }
    /// ```
    pub async fn open_cursor<Q, P>(&mut self, query: Q, params: P) -> Result<Cursor>
    where
        Q: AsQuery,
        P: Into<Params>,
    {
        let query = query.as_query();
        let parsed = ParsedNamedParams::parse(query.as_ref())?;
        let named_params: Vec<Vec<u8>> = parsed
            .params()
            .iter()
            .map(|name| name.as_ref().to_vec())
            .collect();
        let params = params
            .into()
            .into_values(Some(named_params.as_slice()).filter(|names| !names.is_empty()))?;
        if params.len() > MAX_STATEMENT_PARAMS {
            return Err(DriverError::StmtParamsNumberExceedsLimit {
                supplied: params.len(),
            }
            .into());
        }

        let inner = self
            .routine(PrepareRoutine::new(parsed.query().into()))
            .await?;
        let stmt = Statement::new(inner, named_params);

        if usize::from(stmt.num_params()) != params.len() {
            self.close_statement(stmt.id()).await?;
            return Err(DriverError::StmtParamsMismatch {
                required: stmt.num_params(),
                supplied: params.len(),
            }
            .into());
        }

        let refused = match self.routine(OpenCursorRoutine::new(&stmt, params)).await {
            Ok(true) => return Ok(Cursor { stmt }),
            Ok(false) => self.drop_result().await,
            Err(error) => Err(error),
        };
        match refused {
            Err(error) if error.is_fatal() => Err(error),
            refused => {
                self.close_statement(stmt.id()).await?;
                refused?;
                Err(DriverError::CursorNotOpened.into())
            }
        }
    }

    /// Fetches at most `count` next rows of the given cursor.
    ///
    /// There are no more rows if it gives fewer than `count`. The server closes the cursor then, so
    /// another fetch is an error.
    ///
    /// Rows of an unconsumed result are lost, i.e. the next fetch will start after them.
    pub async fn fetch_cursor<'a>(
        &'a mut self,
        cursor: &mut Cursor,
        count: NonZeroU32,
    ) -> Result<QueryResult<'a, 'static, BinaryProtocol>> {
        self.routine(FetchCursorRoutine::new(&cursor.stmt, count))
            .await?;
        Ok(QueryResult::new(self))
    }

    /// Closes the given cursor along with its statement.
    pub async fn close_cursor(&mut self, cursor: Cursor) -> Result<()> {
        self.close_statement(cursor.stmt.id()).await
    }
}

#[cfg(test)]
mod test {
    use std::num::NonZeroU32;

    use crate::{
        prelude::*, test_misc::get_opts, Conn, Cursor, DriverError, Error, OptsBuilder, Value,
    };

    const NUMBERS: &str = "WITH RECURSIVE n (id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n \
                           WHERE id < ?) SELECT id, REPEAT('x', 100) FROM n";

    fn opts() -> [OptsBuilder; 2] {
        [true, false].map(|deprecate_eof| get_opts().deprecate_eof(deprecate_eof))
    }

    async fn fetch(conn: &mut Conn, cursor: &mut Cursor, count: u32) -> crate::Result<Vec<u32>> {
        let count = NonZeroU32::new(count).unwrap();
        let rows: Vec<(u32, String)> = conn
            .fetch_cursor(cursor, count)
            .await?
            .collect_and_drop()
            .await?;
        assert!(rows.iter().all(|(_, text)| text.len() == 100));
        Ok(rows.into_iter().map(|(id, _)| id).collect())
    }

    async fn open_statements(conn: &mut Conn) -> crate::Result<u32> {
        let sql = "SELECT COUNT(*) FROM performance_schema.prepared_statements_instances \
                   WHERE OWNER_THREAD_ID = PS_CURRENT_THREAD_ID()";
        Ok(conn.query_first(sql).await?.unwrap())
    }

    #[tokio::test]
    async fn cursors_of_one_query_are_fetched_in_turns() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut a = conn.open_cursor(NUMBERS, (250,)).await?;
            let mut b = conn.open_cursor(NUMBERS, (120,)).await?;
            assert_eq!(a.columns().len(), 2);

            let (mut of_a, mut of_b) = (Vec::new(), Vec::new());
            for _ in 0..3 {
                of_a.extend(fetch(&mut conn, &mut a, 100).await?);
                let one: Option<u32> = conn.query_first("SELECT 1").await?;
                assert_eq!(one, Some(1));
                of_b.extend(fetch(&mut conn, &mut b, 50).await?);
            }
            assert_eq!(of_a, (1..=250).collect::<Vec<_>>());
            assert_eq!(of_b, (1..=120).collect::<Vec<_>>());

            conn.close_cursor(a).await?;
            conn.close_cursor(b).await?;
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn last_fetch_gives_fewer_rows_than_asked() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (20,)).await?;
            for expected in [10, 10, 0] {
                assert_eq!(fetch(&mut conn, &mut cursor, 10).await?.len(), expected);
            }
            conn.close_cursor(cursor).await?;

            let none = "SELECT 1, 'x' FROM DUAL WHERE FALSE";
            let mut cursor = conn.open_cursor(none, ()).await?;
            assert!(fetch(&mut conn, &mut cursor, 10).await?.is_empty());
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn abandoned_fetch_leaves_the_connection_usable() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (30,)).await?;
            let mut rows = conn
                .fetch_cursor(&mut cursor, NonZeroU32::new(10).unwrap())
                .await?;
            assert!(rows.next().await?.is_some());
            drop(rows);
            let one: Option<u32> = conn.query_first("SELECT 1").await?;
            assert_eq!(one, Some(1));
            let next = fetch(&mut conn, &mut cursor, 10).await?;
            assert_eq!(next, (11..=20).collect::<Vec<_>>());
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_open_leaves_no_statement() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let failing = "SELECT EXP(n.a) FROM (SELECT 1 a UNION ALL SELECT 100000) n";
            let error = conn.open_cursor(failing, ()).await.unwrap_err();
            assert!(
                matches!(&error, Error::Server(e) if e.code == 1690),
                "{error}"
            );

            let error = conn.open_cursor(NUMBERS, ()).await.unwrap_err();
            assert!(
                matches!(error, Error::Driver(DriverError::StmtParamsMismatch { .. })),
                "{error}"
            );
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn statement_without_a_cursor_is_an_error() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            // So that the last status seen is that of an open cursor.
            let open = conn.open_cursor("SELECT 1", ()).await?;

            // The server sends its rows at once.
            let error = conn.open_cursor("EXPLAIN SELECT 1", ()).await.unwrap_err();
            assert!(
                matches!(error, Error::Driver(DriverError::CursorNotOpened)),
                "{error}"
            );
            let error = conn.open_cursor("SET @a = 1", ()).await.unwrap_err();
            assert!(matches!(error, Error::Server(_)), "{error}");

            conn.close_cursor(open).await?;
            assert_eq!(open_statements(&mut conn).await?, 0);
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetch_after_the_last_row_is_an_error() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn.open_cursor(NUMBERS, (5,)).await?;
            assert_eq!(fetch(&mut conn, &mut cursor, 10).await?.len(), 5);
            let error = fetch(&mut conn, &mut cursor, 10).await.unwrap_err();
            assert!(
                matches!(&error, Error::Server(e) if e.code == 1421),
                "{error}"
            );
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn params_may_be_named_or_long() -> crate::Result<()> {
        for opts in opts() {
            let mut conn = Conn::new(opts).await?;
            let mut cursor = conn
                .open_cursor("SELECT :a + :b, :a", params! { "a" => 1, "b" => 2 })
                .await?;
            let row: Vec<(i64, i64)> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::MIN)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(row, [(3, 1)]);
            conn.close_cursor(cursor).await?;

            let long = Value::Bytes(vec![b'x'; 17 << 20]);
            let mut cursor = conn.open_cursor("SELECT LENGTH(?)", (long,)).await?;
            let row: Vec<u64> = conn
                .fetch_cursor(&mut cursor, NonZeroU32::MIN)
                .await?
                .collect_and_drop()
                .await?;
            assert_eq!(row, [17 << 20]);
            conn.close_cursor(cursor).await?;
            conn.disconnect().await?;
        }
        Ok(())
    }
}
