use futures_core::future::BoxFuture;
use futures_util::FutureExt;
use mysql_common::{
    constants::Command,
    io::ParseBuf,
    packets::{ComStmtReset, CommonOkPacket, OkPacketDeserializer},
};
#[cfg(feature = "tracing")]
use tracing::debug_span;

use crate::Conn;

use super::Routine;

/// A routine that performs `COM_RESET_CONNECTION`.
#[derive(Debug, Copy, Clone)]
pub struct ResetRoutine;

impl Routine<()> for ResetRoutine {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        #[cfg(feature = "tracing")]
        let span = debug_span!("mysql_async::reset", mysql_async.connection.id = conn.id());

        let fut = async move {
            conn.write_command_data(Command::COM_RESET_CONNECTION, &[])
                .await?;
            conn.read_packet().await?;
            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}

/// A routine that performs `COM_STMT_RESET`.
#[derive(Debug, Copy, Clone)]
pub(crate) struct ResetStatementRoutine {
    pub stmt_id: u32,
}

impl Routine<()> for ResetStatementRoutine {
    fn call<'a>(self, conn: &'a mut Conn) -> BoxFuture<'a, crate::Result<()>>
    where
        Self: 'a,
    {
        #[cfg(feature = "tracing")]
        let span = debug_span!(
            "mysql_async::reset_statement",
            mysql_async.connection.id = conn.id(),
            mysql_async.statement.id = self.stmt_id
        );

        let fut = async move {
            conn.write_command_unchecked(&ComStmtReset::new(self.stmt_id))
                .await?;
            let packet = conn.read_packet().await?;
            let ok: OkPacketDeserializer<CommonOkPacket> =
                ParseBuf(&packet).parse(conn.capabilities())?;
            conn.handle_ok(ok.into_inner().into_owned());
            Ok(())
        };

        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);

        fut.boxed()
    }
}
