//! Deterministic protocol-cancellation tests for the transport-ownership model.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use futures_util::{stream, FutureExt, StreamExt};
use mysql_common::{
    constants::{CapabilityFlags, Command},
    packets::{ErrPacket, ProgressReport, StmtExecuteError},
    proto::MySerialize,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

use crate::{
    prelude::*, queryable::stmt::StmtInner, test_misc::get_opts, Conn, DriverError, Error,
    ExecStreamOptions, OptsBuilder, Pool, PoolConstraints, PoolOpts, Statement, StmtError,
    StmtParam, StmtParams, Value,
};

const PACKET_LIMIT: usize = 1024;
const OK: &[u8] = &[0x00, 0, 0, 2, 0, 0, 0];
const OK_EOF: &[u8] = &[0xfe, 0, 0, 2, 0, 0, 0];
const MORE_RESULTS_EOF: &[u8] = &[0xfe, 0, 0, 0x0a, 0, 0, 0];

struct MockPeer {
    stream: TcpStream,
}

impl std::ops::Deref for MockPeer {
    type Target = TcpStream;

    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

impl std::ops::DerefMut for MockPeer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stream
    }
}

impl MockPeer {
    async fn connect() -> (Conn, Self) {
        Self::connect_with(OptsBuilder::default()).await
    }

    async fn connect_with(opts: OptsBuilder) -> (Conn, Self) {
        timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let opts = opts
                .ip_or_hostname("127.0.0.1")
                .tcp_port(listener.local_addr().unwrap().port())
                .max_allowed_packet(Some(PACKET_LIMIT));
            let mut conn = Conn::empty(opts.into());
            let (stream, peer) = tokio::join!(
                crate::io::Stream::connect_tcp(conn.opts().hostport_or_url(), None),
                listener.accept()
            );
            conn.inner.stream = Some(stream.unwrap());
            conn.setup_stream().unwrap();
            conn.inner.capabilities = CapabilityFlags::CLIENT_PROTOCOL_41
                | CapabilityFlags::CLIENT_SECURE_CONNECTION
                | CapabilityFlags::CLIENT_PLUGIN_AUTH
                | CapabilityFlags::CLIENT_DEPRECATE_EOF;
            conn.inner.handshake_complete = true;
            conn.inner.version = (8, 0, 0);
            (
                conn,
                Self {
                    stream: peer.unwrap().0,
                },
            )
        })
        .await
        .expect("test peer deadline")
    }

    async fn header(&mut self, len: usize, seq: u8) {
        let len = u32::try_from(len).unwrap().to_le_bytes();
        self.stream
            .write_all(&[len[0], len[1], len[2], seq])
            .await
            .unwrap();
    }

    async fn packet(&mut self, body: &[u8], seq: u8) {
        self.header(body.len(), seq).await;
        self.stream.write_all(body).await.unwrap();
    }

    async fn request(&mut self) -> Vec<u8> {
        let mut header = [0; 4];
        self.stream.read_exact(&mut header).await.unwrap();
        let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
        assert!(len <= PACKET_LIMIT);
        let mut body = vec![0; len];
        self.stream.read_exact(&mut body).await.unwrap();
        body
    }

    async fn closed(&mut self) {
        assert_eq!(self.stream.read(&mut [0]).await.unwrap(), 0);
    }

    fn definition(name: &[u8]) -> Vec<u8> {
        let mut payload = Vec::new();
        mysql_common::packets::Column::new(mysql_common::constants::ColumnType::MYSQL_TYPE_LONG)
            .with_name(name)
            .serialize(&mut payload);
        payload
    }

    fn prepared(params: u16, columns: u16) -> Vec<u8> {
        let mut payload = vec![0];
        payload.extend_from_slice(&1_u32.to_le_bytes());
        payload.extend_from_slice(&columns.to_le_bytes());
        payload.extend_from_slice(&params.to_le_bytes());
        payload.extend_from_slice(&[0, 0, 0]);
        payload
    }

    fn err_packet(code: u16, message: &str) -> Vec<u8> {
        let mut payload = vec![0xff];
        payload.extend_from_slice(&code.to_le_bytes());
        payload.extend_from_slice(b"#HY000");
        payload.extend_from_slice(message.as_bytes());
        payload
    }

    fn text_row(value: &[u8]) -> Vec<u8> {
        let mut row = vec![value.len() as u8];
        row.extend_from_slice(value);
        row
    }

    async fn send_single_text_result(&mut self, rows: &[&[u8]], eof: &[u8]) {
        self.request().await;
        self.packet(&[1], 1).await;
        self.packet(&Self::definition(b"v"), 2).await;
        let mut seq = 3;
        for row in rows {
            self.packet(&Self::text_row(row), seq).await;
            seq += 1;
        }
        self.packet(eof, seq).await;
    }
}

impl Conn {
    fn synthetic_statement(&self, params: u16) -> Statement {
        let inner = StmtInner::from_payload(
            &MockPeer::prepared(params, 0),
            self.id(),
            Arc::from(&b"SELECT ?"[..]),
        )
        .unwrap();
        Statement::new(Arc::new(inner), Vec::new())
    }
}

trait PollOnceExt {
    type Output;

    fn poll_once(&mut self) -> Poll<Self::Output>;
}

impl<F: Future> PollOnceExt for Pin<Box<F>> {
    type Output = F::Output;

    fn poll_once(&mut self) -> Poll<Self::Output> {
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        self.as_mut().poll(&mut cx)
    }
}

#[tokio::test]
async fn t01_client_errors_and_unpolled_futures_do_not_take_transport() -> crate::Result<()> {
    let (mut conn, mut peer) = MockPeer::connect().await;
    let unpolled = conn.ping();
    drop(unpolled);
    assert!(!conn.is_disconnected());

    let stmt = conn.synthetic_statement(1);
    assert!(matches!(
        conn.send_long_data(&stmt, 1, b"x").await.unwrap_err(),
        Error::Driver(DriverError::Stmt(StmtError::InvalidParamIndex { .. }))
    ));
    assert!(!conn.is_disconnected());

    let builder =
        mysql_common::packets::StmtExecuteRequestBuilder::new(conn.max_allowed_packet(), 1, false)?
            .server_flavor(conn.server_flavor());
    let err = match crate::conn::PreparedExecute::new(
        &conn,
        &stmt,
        builder,
        &[],
        StmtParams::from(Vec::new()),
    ) {
        Ok(_) => panic!("missing parameter was accepted"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        Error::Driver(DriverError::Stmt(StmtError::Execute(
            StmtExecuteError::ParamCountMismatch { .. }
        )))
    ));
    assert!(!conn.is_disconnected());

    let builder =
        mysql_common::packets::StmtExecuteRequestBuilder::new(conn.max_allowed_packet(), 1, false)?
            .server_flavor(conn.server_flavor());
    let err = match crate::conn::PreparedExecute::new(
        &conn,
        &stmt,
        builder,
        &[],
        StmtParams::from(vec![StmtParam::from(Value::Date(2024, 13, 1, 0, 0, 0, 0))]),
    ) {
        Ok(_) => panic!("invalid date was accepted"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        Error::Driver(DriverError::Stmt(StmtError::Execute(
            StmtExecuteError::InvalidParam { .. }
        )))
    ));
    assert!(!conn.is_disconnected());

    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
        peer.closed().await;
    });
    conn.ping().await?;
    conn.disarm();
    drop(conn);
    peer_task.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn t02_two_pending_polls_do_not_drop_ping() -> crate::Result<()> {
    let (mut conn, mut peer) = MockPeer::connect().await;
    let (seen_tx, seen_rx) = oneshot::channel();
    let (go_tx, go_rx) = oneshot::channel();
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        seen_tx.send(()).unwrap();
        go_rx.await.unwrap();
        peer.packet(OK, 1).await;
        assert!(
            timeout(Duration::from_millis(20), peer.request())
                .await
                .is_err(),
            "ping must be sent once"
        );
    });

    let mut ping = Box::pin(conn.ping());
    assert!(ping.poll_once().is_pending());
    seen_rx.await.unwrap();
    assert!(ping.poll_once().is_pending());
    go_tx.send(()).unwrap();
    ping.await?;
    peer_task.await.unwrap();
    conn.disarm();
    drop(conn);
    Ok(())
}

#[tokio::test]
async fn t04_query_cancellation_stops_at_every_packet_boundary() {
    for stop_part in 0..=2 {
        let (mut conn, mut peer) = MockPeer::connect().await;
        let peer_task = tokio::spawn(async move {
            peer.request().await;
            match stop_part {
                0 => {}
                1 => {
                    peer.header(10, 1).await;
                    peer.write_all(&[42, 43]).await.unwrap();
                }
                _ => {
                    peer.packet(&[1], 1).await;
                    peer.header(10, 2).await;
                    peer.write_all(&[42, 43]).await.unwrap();
                }
            }
            std::future::pending::<()>().await;
        });
        assert!(
            timeout(Duration::from_millis(30), conn.query_iter("SELECT x"))
                .await
                .is_err()
        );
        assert!(conn.is_disconnected());
        peer_task.abort();
    }
}

#[tokio::test]
async fn t05_complete_ok_err_progress_are_recoverable_others_discard() -> crate::Result<()> {
    // OK, then a second command proves the transport was returned.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    conn.ping().await?;
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Terminal ERR leaves the connection usable.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&MockPeer::err_packet(1064, "bad"), 1).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    assert!(matches!(conn.ping().await, Err(Error::Server(_))));
    assert!(!conn.is_disconnected());
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Progress report followed by OK.
    let (mut conn, mut peer) = MockPeer::connect().await;
    conn.inner
        .capabilities
        .insert(CapabilityFlags::CLIENT_PROGRESS_OBSOLETE);
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        let mut progress = Vec::new();
        ErrPacket::Progress(ProgressReport::new(1, 1, 50_000, vec![b'x'; 8]))
            .serialize(&mut progress);
        peer.packet(&progress, 1).await;
        peer.packet(OK, 2).await;
    });
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Malformed, out-of-order, and EOF responses discard the transport.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[0x00, 0x00], 1).await;
        std::future::pending::<()>().await;
    });
    assert!(conn.ping().await.is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();

    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(OK, 2).await;
        std::future::pending::<()>().await;
    });
    assert!(conn.ping().await.is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();

    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        drop(peer);
    });
    assert!(conn.ping().await.is_err());
    assert!(conn.is_disconnected());
    peer_task.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn t06_drop_after_metadata_and_between_rows_preserves_next_reply() -> crate::Result<()> {
    // Drop after metadata: cleanup must consume the pending rows before the next command.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.send_single_text_result(&[b"a", b"b"], OK_EOF).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let result = conn.query_iter("SELECT v").await?;
    drop(result);
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Drop between rows.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.send_single_text_result(&[b"a", b"b"], OK_EOF).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let mut result = conn.query_iter("SELECT v").await?;
    assert_eq!(
        result.next().await?.unwrap().get::<String, _>(0).unwrap(),
        "a"
    );
    drop(result);
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Idle stream holds the metadata as Taken; dropping it still leaves the connection usable.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.send_single_text_result(&[b"a", b"b"], OK_EOF).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let stream = conn
        .query_iter("SELECT v")
        .await?
        .stream_and_drop::<String>()
        .await?
        .unwrap();
    drop(stream);
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();
    Ok(())
}

#[tokio::test]
async fn t08_multi_result_boundary_cancellation_and_delayed_error() -> crate::Result<()> {
    // Normal multi-result sequence.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        peer.packet(&MockPeer::text_row(b"a"), 3).await;
        peer.packet(MORE_RESULTS_EOF, 4).await;
        peer.packet(&[1], 5).await;
        peer.packet(&MockPeer::definition(b"v"), 6).await;
        peer.packet(&MockPeer::text_row(b"b"), 7).await;
        peer.packet(OK_EOF, 8).await;
    });
    let mut result = conn.query_iter("SELECT 1; SELECT 2").await?;
    assert_eq!(result.collect::<String>().await?, vec!["a"]);
    assert_eq!(result.collect::<String>().await?, vec!["b"]);
    peer_task.await.unwrap();
    conn.disarm();

    // Cancellation after the MORE_RESULTS terminator, before the next metadata.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        peer.packet(&MockPeer::text_row(b"a"), 3).await;
        peer.packet(MORE_RESULTS_EOF, 4).await;
        std::future::pending::<()>().await;
    });
    let mut result = conn.query_iter("SELECT 1; SELECT 2").await?;
    assert!(
        timeout(Duration::from_millis(30), result.collect::<String>())
            .await
            .is_err()
    );
    drop(result);
    assert!(conn.is_disconnected());
    peer_task.abort();

    // ERR in the second result set is reported once and leaves the connection usable.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        peer.packet(&MockPeer::text_row(b"a"), 3).await;
        peer.packet(MORE_RESULTS_EOF, 4).await;
        peer.packet(&MockPeer::err_packet(1146, "missing"), 5).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let mut result = conn.query_iter("SELECT 1; SELECT missing").await?;
    assert_eq!(result.collect::<String>().await?, vec!["a"]);
    assert!(matches!(
        result.collect::<String>().await,
        Err(Error::Server(_))
    ));
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();
    Ok(())
}

#[tokio::test]
async fn t10_prepare_cancellation_and_cache_publication() -> crate::Result<()> {
    // Success: both parameter and column blocks are published only after complete parsing.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_STMT_PREPARE as u8);
        peer.packet(&MockPeer::prepared(1, 1), 1).await;
        peer.packet(&MockPeer::definition(b"?"), 2).await;
        peer.packet(&MockPeer::definition(b"v"), 3).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let stmt = conn.prep("SELECT ?").await?;
    assert_eq!(stmt.params().len(), 1);
    assert_eq!(stmt.columns().len(), 1);
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    // Cancellation between parameter and column metadata.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&MockPeer::prepared(1, 1), 1).await;
        peer.packet(&MockPeer::definition(b"?"), 2).await;
        std::future::pending::<()>().await;
    });
    assert!(timeout(Duration::from_millis(30), conn.prep("SELECT ?"))
        .await
        .is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();

    // EOF while reading definition payload.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&MockPeer::prepared(1, 1), 1).await;
        peer.header(10, 2).await;
        peer.write_all(&[42, 43]).await.unwrap();
        drop(peer);
    });
    assert!(conn.prep("SELECT ?").await.is_err());
    assert!(conn.is_disconnected());
    peer_task.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn t19_forgotten_exchange_cannot_be_reacquired() -> crate::Result<()> {
    if std::env::var_os("EXCHANGE_T19_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "conn::exchange_tests::t19_forgotten_exchange_cannot_be_reacquired",
                "--nocapture",
            ])
            .env("EXCHANGE_T19_CHILD", "1")
            .status()?;
        assert!(status.success());
        return Ok(());
    }

    let (mut conn, _peer) = MockPeer::connect().await;
    let exchange = conn.begin_exchange()?;
    std::mem::forget(exchange);
    assert!(conn.is_disconnected());
    assert!(matches!(
        conn.ping().await,
        Err(Error::Driver(DriverError::ConnectionClosed))
    ));
    Ok(())
}

#[tokio::test]
async fn t03_cancel_mid_write_and_close_without_response() -> crate::Result<()> {
    // Peer never reads: the chunk loop eventually blocks and the future is cancelled.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let stmt = conn.synthetic_statement(1);
    let peer_task = tokio::spawn(async move {
        let _keep = &mut peer;
        tokio::time::sleep(Duration::from_millis(200)).await;
    });
    let data = vec![b'x'; 8 * 1024 * 1024];
    assert!(timeout(
        Duration::from_millis(30),
        conn.send_long_data(&stmt, 0, &data)
    )
    .await
    .is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();

    // COM_STMT_CLOSE has no response; success returns the transport.
    let (mut conn, mut peer) = MockPeer::connect().await;
    let stmt = conn.synthetic_statement(0);
    let id = stmt.id();
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_STMT_CLOSE as u8);
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    conn.close_statement(id).await?;
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();
    Ok(())
}

#[tokio::test]
async fn t07_active_row_read_cancellation_and_preserved_next_future() -> crate::Result<()> {
    let (mut conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        std::future::pending::<()>().await;
    });
    let mut result = conn.query_iter("SELECT v").await?;
    let mut next = Box::pin(result.next());
    assert!(next.poll_once().is_pending());
    drop(next);
    drop(result);
    assert!(conn.is_disconnected());
    peer_task.abort();

    let (mut conn, mut peer) = MockPeer::connect().await;
    let (meta_tx, meta_rx) = oneshot::channel();
    let (go_tx, go_rx) = oneshot::channel();
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        meta_tx.send(()).unwrap();
        go_rx.await.unwrap();
        peer.packet(&MockPeer::text_row(b"a"), 3).await;
        peer.packet(OK_EOF, 4).await;
    });
    let result = conn.query_iter("SELECT v").await?;
    let mut stream = result.stream_and_drop::<String>().await?.unwrap();
    meta_rx.await.unwrap();
    let mut next = Box::pin(stream.next());
    assert!(next.poll_once().is_pending());
    drop(next);
    go_tx.send(()).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), "a");
    drop(stream);
    conn.disarm();
    peer_task.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn t09_local_infile_success_and_cancellation() -> crate::Result<()> {
    let handler = |_file: &[u8]| {
        let data = stream::iter(vec![Ok::<Bytes, std::io::Error>(Bytes::from_static(
            b"abc",
        ))])
        .boxed();
        async move { Ok(data) }.boxed()
    };
    let (mut conn, mut peer) =
        MockPeer::connect_with(OptsBuilder::default().local_infile_handler(Some(handler))).await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        let mut infile = vec![0xfb];
        infile.extend_from_slice(b"phantom.txt");
        peer.packet(&infile, 1).await;
        assert_eq!(peer.request().await, b"abc");
        assert!(peer.request().await.is_empty());
        peer.packet(OK, 4).await;
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });
    let result = conn
        .query_iter("LOAD DATA LOCAL INFILE 'phantom.txt' INTO TABLE t")
        .await?;
    drop(result);
    conn.ping().await?;
    peer_task.await.unwrap();
    conn.disarm();

    let handler = |_file: &[u8]| {
        let data = stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from_static(b"abc")) })
            .chain(stream::pending())
            .boxed();
        async move { Ok(data) }.boxed()
    };
    let (mut conn, mut peer) =
        MockPeer::connect_with(OptsBuilder::default().local_infile_handler(Some(handler))).await;
    let peer_task = tokio::spawn(async move {
        peer.request().await;
        let mut infile = vec![0xfb];
        infile.extend_from_slice(b"phantom.txt");
        peer.packet(&infile, 1).await;
        std::future::pending::<()>().await;
    });
    assert!(timeout(
        Duration::from_millis(30),
        conn.query_iter("LOAD DATA LOCAL INFILE 'phantom.txt' INTO TABLE t")
    )
    .await
    .is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();
    Ok(())
}

#[tokio::test]
async fn t14_reset_and_setup_sequence_cancellation() {
    let (mut conn, mut peer) =
        MockPeer::connect_with(OptsBuilder::default().setup(vec!["DO 1"])).await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_RESET_CONNECTION as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_QUERY as u8);
        std::future::pending::<()>().await;
    });
    assert!(timeout(Duration::from_millis(30), conn.reset())
        .await
        .is_err());
    assert!(conn.is_disconnected());
    peer_task.abort();
}

#[tokio::test]
async fn t20_setup_result_set_mid_row_error_clears_pending() {
    let (mut conn, mut peer) =
        MockPeer::connect_with(OptsBuilder::default().setup(vec!["SELECT v"])).await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_RESET_CONNECTION as u8);
        peer.packet(OK, 1).await;

        assert_eq!(peer.request().await[0], Command::COM_QUERY as u8);
        peer.packet(&[1], 1).await;
        peer.packet(&MockPeer::definition(b"v"), 2).await;
        peer.packet(&MockPeer::text_row(b"a"), 3).await;
        peer.packet(&MockPeer::err_packet(1064, "setup failed"), 4)
            .await;

        // The terminal ERR must leave the connection at a command boundary: the
        // next command must be sent instead of the driver trying to drain a ghost
        // result set.
        assert_eq!(peer.request().await[0], Command::COM_PING as u8);
        peer.packet(OK, 1).await;
    });

    let reset = timeout(Duration::from_millis(200), conn.reset())
        .await
        .expect("reset must not hang")
        .unwrap_err();
    assert!(matches!(reset, Error::Server(ref err) if err.code == 1064));
    assert!(!conn.is_disconnected());
    assert!(
        !conn.has_pending_result(),
        "mid-row ERR must not leave a pending result"
    );

    timeout(Duration::from_millis(200), conn.ping())
        .await
        .expect("the command after a mid-row setup ERR must not hang")
        .unwrap();
    peer_task.await.unwrap();
}

#[tokio::test]
async fn t21_failed_reset_discards_pending_long_data_transport() {
    let (mut conn, mut peer) = MockPeer::connect().await;
    let stmt = conn.synthetic_statement(1);

    let make_request = |conn: &Conn| {
        let mut builder = mysql_common::packets::StmtExecuteRequestBuilder::new(
            conn.max_allowed_packet(),
            stmt.num_params(),
            conn.query_attributes_enabled(),
        )
        .unwrap()
        .server_flavor(conn.server_flavor());
        builder
            .add_param(StmtParam::external_long_data(
                mysql_common::param::ParamType::Blob,
            ))
            .unwrap();
        builder.build(stmt.id()).unwrap()
    };

    conn.send_long_data(&stmt, 0, b"stale").await.unwrap();

    let peer_task = tokio::spawn(async move {
        assert_eq!(
            peer.request().await[0],
            Command::COM_STMT_SEND_LONG_DATA as u8
        );
        assert_eq!(peer.request().await[0], Command::COM_STMT_EXECUTE as u8);
        peer.packet(&MockPeer::err_packet(1064, "execute failed"), 1)
            .await;

        assert_eq!(peer.request().await[0], Command::COM_STMT_RESET as u8);
        peer.packet(&MockPeer::err_packet(1040, "reset failed"), 1)
            .await;
    });

    let err = conn
        .exec_prepared(&stmt, make_request(&conn))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Server(ref err) if err.code == 1064));
    assert!(
        conn.is_disconnected(),
        "failed COM_STMT_RESET must discard the transport"
    );

    // The stale pending state must not allow another low-level execute over the
    // lost server-side statement state.
    let err = conn
        .exec_prepared(&stmt, make_request(&conn))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Driver(DriverError::ConnectionClosed)));
    peer_task.await.unwrap();
}

#[tokio::test]
async fn pending_and_error_restore_packet_limit() {
    let (mut conn, mut peer) = MockPeer::connect().await;

    assert!(conn
        .stream_mut()
        .unwrap()
        .read_packet(Some(8))
        .now_or_never()
        .is_none());
    assert_eq!(conn.stream_mut().unwrap().set_metadata_limit(None), None);
    assert_eq!(
        conn.stream_ref().unwrap().get_max_allowed_packet(),
        PACKET_LIMIT
    );

    timeout(Duration::from_secs(10), async {
        tokio::join!(
            async {
                assert_eq!(
                    conn.exchange_unchecked(async |exchange| exchange.read_packet().await)
                        .await
                        .unwrap()
                        .len(),
                    64
                );
                assert!(conn
                    .stream_mut()
                    .unwrap()
                    .read_packet(Some(8))
                    .await
                    .is_err());
            },
            async {
                peer.packet(&[42; 64], 0).await;
                peer.header(64, 1).await;
                peer.write_all(&[42]).await.unwrap();
            }
        );
    })
    .await
    .unwrap();

    assert_eq!(conn.stream_mut().unwrap().set_metadata_limit(None), None);
    assert_eq!(
        conn.stream_ref().unwrap().get_max_allowed_packet(),
        PACKET_LIMIT
    );
}

#[tokio::test]
async fn t22_failed_long_data_send_preserves_original_io_error() {
    use mysql_common::param::Param;

    let (mut conn, mut peer) = MockPeer::connect().await;
    let stmt = conn.synthetic_statement(1);

    let peer_task = tokio::spawn(async move {
        assert_eq!(
            peer.request().await[0],
            Command::COM_STMT_SEND_LONG_DATA as u8
        );
        drop(peer);
    });

    let exec = conn.exec_prepared_with(&stmt).await.unwrap();
    let data = vec![b'x'; 8 * 1024 * 1024];
    let err = exec
        .execute(vec![StmtParam::from(Param::blob(data.as_slice()))])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Io(_)),
        "the original I/O error must not be replaced by secondary cleanup: {err:?}"
    );
    assert!(conn.is_disconnected());
    peer_task.await.unwrap();
}

#[tokio::test]
async fn t23_local_infile_handler_server_error_discards_incomplete_exchange() {
    let (mut conn, mut peer) = MockPeer::connect().await;
    conn.set_infile_handler(async {
        Err::<crate::InfileData, _>(Error::Server(crate::ServerError {
            code: 1064,
            message: "handler failed".into(),
            state: "HY000".into(),
        }))
    });

    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_QUERY as u8);
        let mut infile = vec![0xfb];
        infile.extend_from_slice(b"phantom.txt");
        peer.packet(&infile, 1).await;
        peer.closed().await;
    });

    let result = conn
        .query_iter("LOAD DATA LOCAL INFILE 'phantom.txt' INTO TABLE t")
        .await;
    let err = match result {
        Err(err) => err,
        Ok(_) => panic!("local infile handler error was not propagated"),
    };
    assert!(matches!(err, Error::Server(ref err) if err.code == 1064));
    assert!(
        conn.is_disconnected(),
        "a handler-returned Server error does not prove the LOCAL INFILE exchange completed"
    );
    timeout(Duration::from_millis(200), peer_task)
        .await
        .expect("peer must observe the discarded transport")
        .unwrap();
}

#[tokio::test]
async fn t14_transaction_drop_between_commands_is_rolled_back() -> crate::Result<()> {
    let mut conn = Conn::new(get_opts()).await?;
    conn.query_drop("CREATE TEMPORARY TABLE t14_tx (v INT)")
        .await?;
    let mut tx = conn.start_transaction(Default::default()).await?;
    tx.query_drop("INSERT INTO t14_tx VALUES (1)").await?;
    drop(tx);
    let count: Option<u64> = conn.query_first("SELECT COUNT(*) FROM t14_tx").await?;
    assert_eq!(count, Some(0));
    conn.disconnect().await?;
    Ok(())
}

#[tokio::test]
async fn t15_query_ignore_cancellation_with_pool() -> crate::Result<()> {
    let opts = OptsBuilder::from_opts(get_opts()).pool_opts(
        PoolOpts::default()
            .with_constraints(PoolConstraints::new(1, 1).unwrap())
            .with_reset_connection(false),
    );
    let pool = Pool::new(opts);
    let mut conn = pool.get_conn().await?;
    let id = conn.id();
    assert!(timeout(
        Duration::from_millis(30),
        "SELECT SLEEP(2)".ignore(&mut conn)
    )
    .await
    .is_err());
    assert!(conn.is_disconnected());
    drop(conn);
    let mut conn = pool.get_conn().await?;
    assert_ne!(conn.id(), id);
    conn.ping().await?;
    drop(conn);

    let owned = pool.get_conn().await?;
    let id = owned.id();
    assert!(
        timeout(Duration::from_millis(30), "SELECT SLEEP(2)".ignore(owned))
            .await
            .is_err()
    );
    let mut conn = pool.get_conn().await?;
    assert_ne!(conn.id(), id);
    conn.ping().await?;
    drop(conn);

    let borrowed_pool = pool.clone();
    assert!(timeout(
        Duration::from_millis(30),
        "SELECT SLEEP(2)".ignore(&borrowed_pool)
    )
    .await
    .is_err());
    let mut conn = pool.get_conn().await?;
    conn.ping().await?;
    drop(conn);
    pool.disconnect().await?;
    Ok(())
}

#[tokio::test]
async fn t16_drop_sends_quit_once_without_recursion() -> crate::Result<()> {
    let (conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_QUIT as u8);
        peer.closed().await;
    });
    drop(conn);
    timeout(Duration::from_secs(2), peer_task)
        .await
        .unwrap()
        .unwrap();
    Ok(())
}

#[tokio::test]
async fn t18_pool_waiter_wakes_after_cancelled_connection() -> crate::Result<()> {
    let opts = OptsBuilder::from_opts(get_opts()).pool_opts(
        PoolOpts::default()
            .with_constraints(PoolConstraints::new(1, 1).unwrap())
            .with_reset_connection(false),
    );
    let pool = Pool::new(opts);
    let mut conn = pool.get_conn().await?;
    let id = conn.id();
    let waiter_pool = pool.clone();
    let waiter = tokio::spawn(async move { waiter_pool.get_conn().await });
    assert!(timeout(
        Duration::from_millis(30),
        "SELECT SLEEP(2)".ignore(&mut conn)
    )
    .await
    .is_err());
    drop(conn);
    let mut conn = timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_ne!(conn.id(), id);
    conn.ping().await?;
    drop(conn);
    pool.disconnect().await?;
    Ok(())
}

#[tokio::test]
async fn t13_prepared_stream_between_commands_and_inflight_cancellation() -> crate::Result<()> {
    let mut conn = Conn::new(get_opts()).await?;
    let stmt = conn.prep("SELECT ?").await?;
    let input = stream::iter(vec![Ok::<StmtParams<'_>, Error>(
        vec![StmtParam::from(Value::Int(1))].into(),
    )])
    .chain(stream::pending());
    let mut results = conn
        .exec_prepared_stream(&stmt, input, ExecStreamOptions::default())
        .await?;
    assert!(results.next().await.unwrap().is_ok());
    drop(results);
    assert!(!conn.is_disconnected());
    conn.ping().await?;

    let stmt = conn.prep("SELECT SLEEP(?)").await?;
    let input = stream::iter(vec![Ok::<StmtParams<'_>, Error>(
        vec![StmtParam::from(Value::Int(2))].into(),
    )]);
    let mut results = conn
        .exec_prepared_stream(&stmt, input, ExecStreamOptions::default())
        .await?;
    assert!(timeout(Duration::from_millis(30), results.next())
        .await
        .is_err());
    drop(results);
    assert!(conn.is_disconnected());
    Ok(())
}

#[cfg(feature = "binlog")]
#[tokio::test]
async fn t17_binlog_register_cancellation_and_drop_after_dump() -> crate::Result<()> {
    use crate::conn::binlog_stream::request::BinlogStreamRequest;

    // Cancellation while waiting for COM_REGISTER_SLAVE's OK: no cleanup command follows.
    let (conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_QUERY as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_REGISTER_SLAVE as u8);
        let mut byte = [0_u8; 1];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
    });
    assert!(timeout(
        Duration::from_millis(30),
        conn.get_binlog_stream(BinlogStreamRequest::new(7))
    )
    .await
    .is_err());
    peer_task.await.unwrap();

    // Dropping a started binlog stream discards its transport without SQL cleanup.
    let (conn, mut peer) = MockPeer::connect().await;
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_QUERY as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_REGISTER_SLAVE as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_BINLOG_DUMP as u8);
        let mut byte = [0_u8; 1];
        assert_eq!(peer.read(&mut byte).await.unwrap(), 0);
    });
    let stream = conn.get_binlog_stream(BinlogStreamRequest::new(8)).await?;
    drop(stream);
    peer_task.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn t12_confirmed_reset_then_cancelled_execute_discards_transport() {
    let (mut conn, mut peer) = MockPeer::connect().await;
    let stmt = conn.synthetic_statement(1);
    conn.inner.pending_long_data = Some(crate::conn::PendingLongData {
        stmt_id: stmt.id(),
        params: vec![0],
    });
    let peer_task = tokio::spawn(async move {
        assert_eq!(peer.request().await[0], Command::COM_STMT_RESET as u8);
        peer.packet(OK, 1).await;
        assert_eq!(peer.request().await[0], Command::COM_STMT_EXECUTE as u8);
        std::future::pending::<()>().await;
    });
    assert!(
        timeout(Duration::from_millis(30), conn.exec_drop(&stmt, (1,)))
            .await
            .is_err()
    );
    assert!(conn.is_disconnected());
    peer_task.abort();
}

#[test]
fn t16_drop_outside_runtime_does_not_panic() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let conn = rt.block_on(async {
        let (conn, _peer) = MockPeer::connect().await;
        conn
    });
    drop(conn);
}
