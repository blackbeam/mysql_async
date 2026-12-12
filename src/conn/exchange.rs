use std::sync::Arc;

use mysql_common::{
    auth::plugins::ChallengeResponsePlugin as _,
    constants::Command,
    io::{ParseBuf, ReadMysqlExt},
    packets::{
        AuthSwitchRequest, ComChangeUser, ComChangeUserMoreData, CommonOkPacket, ErrPacket,
        HandshakePacket, HandshakeResponse, LocalInfilePacket, OkPacketDeserializer,
        OldAuthSwitchRequest as OldAuthSwitchPacket, OldEofPacket, ResultSetTerminator, SslRequest,
    },
    proto::MySerialize,
};

use futures_util::StreamExt;

use crate::{
    buffer_pool::PooledBuf,
    error::*,
    io::Stream,
    queryable::{query_result::ResultSetMeta, Protocol},
    Column, Conn, DriverError, Statement,
};

/// Exclusive ownership of the protocol transport for one uninterrupted exchange.
///
/// While an `Exchange` exists, `Conn::inner.stream` is `None`. Completing the exchange is the
/// only way to return the transport to the connection. Dropping an incomplete exchange discards
/// the transport, so the connection can never be reused with an unknown protocol state.
pub(crate) struct Exchange<'a> {
    pub(crate) conn: &'a mut Conn,
    pub(crate) stream: Stream,
    /// Set only after an actual ERR packet has been parsed from the server.
    pub(crate) terminal_server_error: bool,
}

impl<'a> Exchange<'a> {
    /// Read-only access to the connection owning this exchange.
    pub(crate) fn conn(&self) -> &Conn {
        self.conn
    }

    pub(crate) fn complete(self) {
        debug_assert!(self.conn.inner.stream.is_none());
        self.conn.inner.stream = Some(self.stream);
    }

    /// Completes the exchange if the protocol outcome is a resolved boundary.
    ///
    /// Only an ERR packet parsed from the server is a complete server-terminal outcome.
    /// An arbitrary `Error::Server` (for example one returned by a LOCAL INFILE handler)
    /// does not prove that the exchange reached a boundary and therefore discards the
    /// transport.
    pub(crate) fn finish<T>(self, result: Result<T>) -> Result<T> {
        let should_complete = matches!(&result, Ok(_))
            || (self.terminal_server_error && matches!(&result, Err(crate::Error::Server(_))));
        if should_complete {
            self.complete();
        }
        result
    }

    /// Consumes the exchange and returns its transport without restoring it to the connection.
    pub(crate) fn into_stream(self) -> Stream {
        self.stream
    }

    pub(crate) fn is_secure(&self) -> bool {
        #[cfg(any(feature = "native-tls-tls", feature = "rustls-tls"))]
        {
            self.stream.is_secure()
        }
        #[cfg(not(any(feature = "native-tls-tls", feature = "rustls-tls")))]
        {
            false
        }
    }

    pub(crate) fn is_socket(&self) -> bool {
        #[cfg(unix)]
        {
            self.stream.is_socket()
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub(crate) fn use_pending_result(
        &mut self,
    ) -> std::result::Result<Option<&crate::conn::PendingResult>, ServerError> {
        self.conn.use_pending_result()
    }

    pub(crate) fn set_pending_result(
        &mut self,
        meta: Option<ResultSetMeta>,
    ) -> std::result::Result<Option<crate::conn::PendingResult>, ServerError> {
        self.conn.set_pending_result(meta)
    }

    pub(crate) fn set_pending_result_error(
        &mut self,
        error: ServerError,
    ) -> std::result::Result<Option<crate::conn::PendingResult>, ServerError> {
        self.conn.set_pending_result_error(error)
    }

    pub(crate) async fn read_packet(&mut self) -> Result<PooledBuf> {
        self.read_packet_with_metadata_limit(None).await
    }

    /// Sends a serialized command and consumes its `OK` response.
    pub(super) async fn write_command_and_read_ok<T: MySerialize>(
        &mut self,
        cmd: &T,
    ) -> Result<()> {
        self.write_command_unchecked(cmd).await?;
        self.read_ok().await
    }

    /// Sends command data and consumes its `OK` response.
    pub(super) async fn write_command_data_and_read_ok(
        &mut self,
        cmd: Command,
        data: &[u8],
    ) -> Result<()> {
        self.write_command_data(cmd, data).await?;
        self.read_ok().await
    }

    /// Resets the session state after `COM_RESET_CONNECTION`/`COM_CHANGE_USER`.
    ///
    /// Runs the configured setup commands in reverse order.
    pub(super) async fn reset_session_state(&mut self) -> Result<()> {
        self.conn.inner.pending_long_data = None;
        self.conn.inner.stmt_cache.clear();
        self.conn.inner.infile_handler = None;
        let setup = self.conn.inner.opts.setup().to_vec();
        for query in setup.into_iter().rev() {
            self.query_drop_unchecked(query.as_bytes()).await?;
        }
        Ok(())
    }

    /// Reads and applies a terminal `OK` response.
    pub(super) async fn read_ok(&mut self) -> Result<()> {
        let packet = self.read_packet().await?;
        let ok: OkPacketDeserializer<CommonOkPacket> =
            ParseBuf(&packet).parse(self.conn.capabilities())?;
        self.conn.handle_ok(ok.into_inner().into_owned());
        Ok(())
    }

    pub(crate) async fn read_packet_with_metadata_limit(
        &mut self,
        limit: Option<usize>,
    ) -> Result<PooledBuf> {
        loop {
            let packet = self.stream.read_packet(limit).await.map_err(Error::from)?;
            if self.handle_packet(&packet)? {
                continue;
            } else {
                self.conn.inner.last_io = std::time::Instant::now();
                return Ok(packet);
            }
        }
    }

    /// Returns `true` for ProgressReport packet.
    fn handle_packet(&mut self, packet: &PooledBuf) -> Result<bool> {
        let ok_packet = if self.conn.has_pending_result() {
            if self
                .conn
                .has_capabilities(crate::consts::CapabilityFlags::CLIENT_DEPRECATE_EOF)
            {
                ParseBuf(packet)
                    .parse::<OkPacketDeserializer<ResultSetTerminator>>(self.conn.capabilities())
                    .map(|x| x.into_inner())
            } else {
                ParseBuf(packet)
                    .parse::<OkPacketDeserializer<OldEofPacket>>(self.conn.capabilities())
                    .map(|x| x.into_inner())
            }
        } else {
            ParseBuf(packet)
                .parse::<OkPacketDeserializer<CommonOkPacket>>(self.conn.capabilities())
                .map(|x| x.into_inner())
        };

        if let Ok(ok_packet) = ok_packet {
            self.conn.handle_ok(ok_packet.into_owned());
        } else {
            // If we haven't completed the handshake the server will not be aware of our
            // capabilities and so it will behave as if we have none.
            let capabilities = if self.conn.inner.handshake_complete {
                self.conn.capabilities()
            } else {
                crate::consts::CapabilityFlags::empty()
            };
            let err_packet = ParseBuf(packet).parse::<ErrPacket>(capabilities);
            if let Ok(err_packet) = err_packet {
                if let ErrPacket::Error(_) = &err_packet {
                    self.terminal_server_error = true;
                }
                self.conn.handle_err(err_packet)?;
                return Ok(true);
            }
        }

        Ok(false)
    }

    pub(crate) async fn write_packet(&mut self, data: PooledBuf) -> Result<()> {
        self.stream.write_packet(data).await.map_err(Error::from)
    }

    pub(crate) async fn write_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let buf = crate::buffer_pool().get_with(bytes);
        self.write_packet(buf).await
    }

    pub(crate) async fn write_struct<T: MySerialize>(&mut self, x: &T) -> Result<()> {
        let mut buf = crate::buffer_pool().get();
        x.serialize(buf.as_mut());
        self.write_packet(buf).await
    }

    pub(crate) async fn write_command_unchecked<T: MySerialize>(&mut self, cmd: &T) -> Result<()> {
        self.stream.reset_seq_id();
        self.write_struct(cmd).await
    }

    pub(crate) async fn write_command_body_unchecked(&mut self, body: PooledBuf) -> Result<()> {
        self.stream.reset_seq_id();
        self.write_packet(body).await
    }

    pub(crate) async fn write_command_data(&mut self, cmd: Command, data: &[u8]) -> Result<()> {
        let mut buf = crate::buffer_pool().get();
        let body = buf.as_mut();
        body.push(cmd as u8);
        body.extend_from_slice(data);
        self.write_command_body_unchecked(buf).await
    }

    pub(crate) fn sync_seq_id(&mut self) {
        self.stream.sync_seq_id();
    }

    pub(crate) async fn read_column_defs(&mut self, num: u64) -> Result<Vec<Column>> {
        let num = self.conn.check_metadata_count(num)?;
        debug_assert!(num > 0);
        let byte_limit = self.conn.opts().max_metadata_bytes();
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
                        .is_some_and(|err| err.is::<crate::io::MetadataPacketTooLarge>()) =>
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

        if !self
            .conn
            .has_capabilities(crate::consts::CapabilityFlags::CLIENT_DEPRECATE_EOF)
        {
            self.read_packet().await?;
        }

        Ok(defs)
    }

    pub(crate) async fn read_result_set<P>(
        &mut self,
        is_first_result_set: bool,
        stmt: Option<&Statement>,
    ) -> Result<()>
    where
        P: Protocol,
    {
        let packet = match self.read_packet().await {
            Ok(packet) => packet,
            Err(err @ Error::Server(_)) if is_first_result_set => return Err(err),
            Err(Error::Server(error)) => {
                self.set_pending_result_error(error)?;
                return Ok(());
            }
            Err(err) => return Err(err),
        };

        match packet.first() {
            Some(0x00) => {
                self.set_pending_result(Some(P::result_set_meta(Arc::from(
                    Vec::new().into_boxed_slice(),
                ))))?;
            }
            Some(0xFB) => self.handle_local_infile::<P>(&packet).await?,
            _ => self.handle_result_set::<P>(&packet, stmt).await?,
        }

        Ok(())
    }

    async fn handle_local_infile<P>(&mut self, packet: &[u8]) -> Result<()>
    where
        P: Protocol,
    {
        let local_infile = ParseBuf(packet).parse::<LocalInfilePacket>(())?;

        let mut infile_data = if let Some(handler) = self.conn.inner.infile_handler.take() {
            handler.await?
        } else if let Some(handler) = self.conn.opts().local_infile_handler() {
            handler.handle(local_infile.file_name_ref()).await?
        } else {
            return Err(LocalInfileError::NoHandler.into());
        };

        let mut result = Ok(());
        while let Some(bytes) = infile_data.next().await {
            match bytes {
                Ok(bytes) => {
                    if !bytes.is_empty() {
                        self.write_bytes(&bytes).await?;
                    }
                }
                Err(err) => {
                    result = Err(LocalInfileError::from(err));
                    break;
                }
            }
        }
        self.write_bytes(&[]).await?;

        self.read_packet().await?;
        self.set_pending_result(Some(P::result_set_meta(Arc::from(
            Vec::new().into_boxed_slice(),
        ))))?;

        result.map_err(Into::into)
    }

    pub(crate) async fn handle_result_set<P>(
        &mut self,
        mut packet: &[u8],
        stmt: Option<&Statement>,
    ) -> Result<()>
    where
        P: Protocol,
    {
        let column_count = packet.read_lenenc_int()?;
        let expected = self.conn.check_metadata_count(column_count)?;
        let meta = if !(P::metadata_skip_possible(self.conn) && packet.first() == Some(&0x00)) {
            let columns: Arc<[Column]> = self.read_column_defs(column_count).await?.into();
            if let Some(stmt) = stmt {
                stmt.update_columns_metadata(columns.clone());
            }
            P::result_set_meta(columns)
        } else {
            let columns = stmt
                .ok_or_else(|| DriverError::UnexpectedPacket {
                    payload: packet.to_vec(),
                })?
                .columns();
            if columns.len() != expected {
                return Err(DriverError::MetadataCountMismatch {
                    expected,
                    actual: columns.len(),
                }
                .into());
            }
            P::result_set_meta(columns)
        };
        self.set_pending_result(Some(meta))?;
        Ok(())
    }
}

impl Exchange<'_> {
    pub(super) async fn handle_handshake(&mut self) -> Result<()> {
        let packet = self.read_packet().await?;
        let handshake = ParseBuf(&packet).parse::<HandshakePacket>(())?;

        // Handshake scramble is always 21 bytes length (20 + zero terminator)
        self.conn.inner.nonce = {
            let mut nonce = Vec::from(handshake.scramble_1_ref());
            nonce.extend_from_slice(handshake.scramble_2_ref().unwrap_or(&[][..]));
            // Trim zero terminator. Fill with zeroes if nonce
            // is somehow smaller than 20 bytes (this matches the server behavior).
            nonce.resize(20, 0);
            nonce
        };

        self.conn.inner.version = handshake
            .maria_db_server_version_parsed()
            .inspect(|_| self.conn.inner.is_mariadb = true)
            .or_else(|| handshake.server_version_parsed())
            .unwrap_or((0, 0, 0));
        self.conn.inner.capabilities =
            handshake.capabilities() & self.conn.inner.opts.get_capabilities();
        // CLIENT_QUERY_ATTRIBUTES is supported by MySQL 8.0.26+; earlier 8.0 releases mishandle
        // the flags byte, and MariaDB does not support the MySQL query-attributes layout.
        if self.conn.inner.is_mariadb || self.conn.inner.version < (8, 0, 26) {
            self.conn
                .inner
                .capabilities
                .remove(crate::consts::CapabilityFlags::CLIENT_QUERY_ATTRIBUTES);
        }
        self.conn.inner.id = handshake.connection_id();
        self.conn.inner.status = handshake.status_flags();

        // If we have a MariaDB server version, we are using mariadb extended capabilities from the handshake packet.
        // MariaDB does not set the first standard capability flag bit to indicate that it supports extended capabilities.
        if self.conn.inner.is_mariadb
            && !self
                .conn
                .has_capabilities(crate::consts::CapabilityFlags::CLIENT_LONG_PASSWORD)
        {
            self.conn.inner.mariadb_capabilities = handshake.mariadb_ext_capabilities()
                & self.conn.inner.opts.get_mariadb_capabilities();
        }

        // Only plugins that MySQL may advertise in the initial handshake are
        // accepted here. Other supported plugins are negotiated by auth switch.
        self.conn.inner.auth_plugin = match handshake.auth_plugin() {
            Some(mysql_common::packets::AuthPlugin::CachingSha2Password) => {
                mysql_common::packets::AuthPlugin::CachingSha2Password
            }
            Some(mysql_common::packets::AuthPlugin::Sha256Password) => {
                mysql_common::packets::AuthPlugin::Sha256Password
            }
            _ => mysql_common::packets::AuthPlugin::MysqlNativePassword,
        };

        Ok(())
    }

    pub(super) async fn switch_to_ssl_if_needed(&mut self) -> Result<()> {
        if self
            .conn
            .inner
            .opts
            .get_capabilities()
            .contains(crate::consts::CapabilityFlags::CLIENT_SSL)
        {
            if !self
                .conn
                .has_capabilities(crate::consts::CapabilityFlags::CLIENT_SSL)
            {
                return Err(DriverError::NoClientSslFlagFromServer.into());
            }

            let collation = if self.conn.inner.version >= (5, 5, 3) {
                crate::consts::UTF8MB4_GENERAL_CI
            } else {
                crate::consts::UTF8_GENERAL_CI
            };

            let ssl_request = SslRequest::new(
                self.conn.capabilities(),
                self.stream.get_max_allowed_packet() as u32,
                collation as u8,
            )
            .with_mariadb_capabilities(self.conn.inner.mariadb_capabilities);
            self.write_struct(&ssl_request).await?;
            let ssl_opts = self
                .conn
                .opts()
                .ssl_opts_and_connector()
                .expect("unreachable")
                .clone();
            let zero_config_check = self
                .conn
                .mariadb_fallback_possible()
                .then(|| std::sync::Arc::new(std::sync::Mutex::new(None)));
            self.conn.inner.zero_config_check = zero_config_check.clone();
            let domain = ssl_opts
                .ssl_opts()
                .tls_hostname_override()
                .unwrap_or_else(|| self.conn.opts().ip_or_hostname())
                .into();
            let tls_connector = ssl_opts.build_tls_connector(zero_config_check).await?;
            self.stream.make_secure(domain, &tls_connector).await?;
            Ok(())
        } else {
            Ok(())
        }
    }

    pub(super) async fn validate_mariadb_certificate_if_needed(
        &mut self,
        auth_proc: mysql_common::auth::plugins::AuthProc,
    ) -> Result<()> {
        let leaf_cert_fingerprint = match self.conn.zero_config_leaf_cert_fingerprint() {
            Some(f) => f,
            None => return Ok(()),
        };

        let auth_context = self.auth_context().await?;
        let shared_secret = self
            .conn
            .last_ok_packet()
            .and_then(|ok| ok.info_ref())
            .and_then(|info| info.strip_prefix(&[1_u8]))
            .ok_or(DriverError::CertificateCannotBeValidated)?;

        let password_hash = auth_proc
            .password_hash(&auth_context)
            .ok_or(DriverError::CertificateCannotBeValidated)?;
        if !mysql_common::crypto::verify_mariadb_shared_secret(
            shared_secret,
            &password_hash,
            &self.conn.inner.nonce,
            &leaf_cert_fingerprint,
        ) {
            self.conn.inner.zero_config_check = None;
            return Err(DriverError::CertificateCannotBeValidated.into());
        }

        self.conn.inner.zero_config_check = None;
        #[cfg(test)]
        {
            self.conn.zero_config_tls = true;
        }
        Ok(())
    }

    async fn auth_context(&mut self) -> crate::Result<crate::conn::AuthContext> {
        if self.conn.inner.server_key_pem.is_none() {
            if let Some(server_key_path) = self.conn.inner.opts.server_key_path() {
                let mut server_key_data = vec![];
                let mut server_key_file = tokio::fs::File::open(server_key_path).await?;
                tokio::io::AsyncReadExt::read_to_end(&mut server_key_file, &mut server_key_data)
                    .await?;
                self.conn.inner.server_key_pem = Some(Some(server_key_data));
            } else {
                self.conn.inner.server_key_pem = Some(None);
            }
        }

        Ok(crate::conn::AuthContext {
            pass: self
                .conn
                .inner
                .opts
                .pass()
                .map(str::as_bytes)
                .unwrap_or_default()
                .to_vec(),
            is_ipc_transport: self.is_socket(),
            is_tls_transport: self.is_secure(),
            scramble: self.conn.inner.nonce.clone(),
            server_key_pem: self
                .conn
                .inner
                .server_key_pem
                .as_ref()
                .and_then(|x| x.clone()),
        })
    }

    async fn start_auth(
        &mut self,
        plugin: &mysql_common::packets::AuthPlugin<'_>,
        challenge: &[u8],
    ) -> Result<crate::conn::AuthState> {
        if matches!(plugin, mysql_common::packets::AuthPlugin::MysqlOldPassword)
            && self.conn.inner.opts.secure_auth()
        {
            return Err(DriverError::MysqlOldPasswordDisabled.into());
        }
        if matches!(
            plugin,
            mysql_common::packets::AuthPlugin::MysqlClearPassword
        ) && !self.conn.inner.opts.enable_cleartext_plugin()
        {
            return Err(DriverError::CleartextPluginDisabled.into());
        }

        let context = self.auth_context().await?;
        let mut procedure = plugin.init().map_err(DriverError::from)?;
        let response = procedure
            .run(&context, challenge)
            .map_err(DriverError::from)?;
        Ok((context, procedure, response))
    }

    pub(super) async fn do_handshake_response(&mut self) -> Result<crate::conn::AuthState> {
        let plugin = self.conn.inner.auth_plugin.clone();
        let nonce = self.conn.inner.nonce.clone();
        let state = self.start_auth(&plugin, &nonce).await?;

        let handshake_response = HandshakeResponse::new(
            state.2.data(),
            self.conn.inner.version,
            self.conn.inner.opts.user().map(|x| x.as_bytes()),
            self.conn.inner.opts.db_name().map(|x| x.as_bytes()),
            Some(self.conn.inner.auth_plugin.borrow()),
            self.conn.capabilities(),
            self.conn.connect_attributes_to_send().cloned(),
            self.stream.get_max_allowed_packet() as u32,
        )
        .with_mariadb_ext_capabilities(self.conn.inner.mariadb_capabilities);

        let mut buf = crate::buffer_pool().get();
        handshake_response.serialize(buf.as_mut());

        self.write_packet(buf).await?;
        self.conn.inner.handshake_complete = true;
        Ok(state)
    }

    async fn perform_auth_switch(
        &mut self,
        auth_switch_request: AuthSwitchRequest<'_>,
    ) -> Result<crate::conn::AuthState> {
        #[cfg(feature = "rustls")]
        if self.conn.zero_config_fallback_pending()
            && !auth_switch_request.auth_plugin().supports_password_hash()
        {
            return Err(
                rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer).into(),
            );
        }
        let state = self
            .start_auth(
                &auth_switch_request.auth_plugin(),
                auth_switch_request.plugin_data(),
            )
            .await?;
        if let Some(data) = state.2.data() {
            self.write_bytes(data).await?;
        }
        Ok(state)
    }

    pub(super) async fn continue_auth(
        &mut self,
        mut auth_switched: bool,
        mut context: crate::conn::AuthContext,
        mut procedure: mysql_common::auth::plugins::AuthProc,
        mut previous_response: mysql_common::auth::plugins::Response,
    ) -> Result<mysql_common::auth::plugins::AuthProc> {
        use mysql_common::auth::plugins::{AuthProc, Response};

        loop {
            let packet = self.read_packet().await?;

            if packet.first() == Some(&0xfe) && !auth_switched {
                let auth_switch = if packet.len() > 1 {
                    ParseBuf(&packet)
                        .parse::<AuthSwitchRequest>(())?
                        .into_owned()
                } else {
                    let _ = ParseBuf(&packet).parse::<OldAuthSwitchPacket>(())?;
                    AuthSwitchRequest::new(
                        "mysql_old_password".as_bytes(),
                        self.conn.inner.nonce.clone(),
                    )
                };
                (context, procedure, previous_response) =
                    self.perform_auth_switch(auth_switch).await?;
                auth_switched = true;
                continue;
            }

            if packet.first() == Some(&0x00) {
                let mut data = ParseBuf(&packet);
                let _: OkPacketDeserializer<CommonOkPacket> =
                    data.parse(self.conn.capabilities())?;
                if !data.is_empty() {
                    return Err(DriverError::UnexpectedPacket {
                        payload: packet.to_vec(),
                    }
                    .into());
                }
                return Ok(procedure);
            }

            let challenge = packet.strip_prefix(b"\x01").unwrap_or(&packet);

            if self.conn.inner.server_key_pem.is_none()
                && ((matches!(procedure, AuthProc::CachingSha2Password(_))
                    && previous_response.data() == Some(&[0x02]))
                    || (matches!(procedure, AuthProc::Sha256Password(_))
                        && previous_response.data() == Some(&[0x01])))
                && challenge.starts_with(b"-----BEGIN")
            {
                self.conn.inner.server_key_pem = Some(Some(challenge.to_vec()));
            }

            match previous_response {
                Response::Next { .. } => {
                    let response = procedure
                        .run(&context, challenge)
                        .map_err(DriverError::from)?;
                    if let Some(data) = response.data() {
                        self.write_bytes(data).await?;
                    }
                    previous_response = response;
                }
                Response::Last { .. } => {
                    return Err(DriverError::UnexpectedPacket {
                        payload: packet.to_vec(),
                    }
                    .into());
                }
            }
        }
    }

    pub(super) fn switch_to_compression(&mut self) -> Result<()> {
        if self
            .conn
            .has_capabilities(crate::consts::CapabilityFlags::CLIENT_COMPRESS)
        {
            if let Some(compression) = self.conn.inner.opts.compression() {
                self.stream.compress(compression);
            }
        }
        Ok(())
    }
}

impl Exchange<'_> {
    /// Sends a text query and leaves its result set pending in the exchange.
    pub(super) async fn query_unchecked(&mut self, query: &[u8]) -> Result<()> {
        if self.conn.query_attributes_enabled() {
            let mut data = Vec::with_capacity(query.len() + 2);
            data.extend_from_slice(&[0, 1]);
            data.extend_from_slice(query);
            self.write_command_data(Command::COM_QUERY, &data).await?;
        } else {
            self.write_command_data(Command::COM_QUERY, query).await?;
        }
        self.read_result_set::<crate::TextProtocol>(true, None)
            .await
    }

    /// Sends a prepared/bulk execute body and reads its binary result set.
    pub(super) async fn execute_binary_unchecked(
        &mut self,
        stmt: &Statement,
        body: PooledBuf,
    ) -> Result<()> {
        self.write_command_body_unchecked(body).await?;
        self.read_result_set::<crate::BinaryProtocol>(true, Some(stmt))
            .await
    }

    /// Sends a text query and consumes its complete response, including all result sets.
    pub(crate) async fn query_drop_unchecked(&mut self, query: &[u8]) -> Result<()> {
        #[cfg(feature = "tracing")]
        let span = {
            let span = tracing::info_span!(
                "mysql_async::query",
                mysql_async.connection.id = self.conn.id(),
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

        let fut = async { self.query_unchecked(query).await };
        #[cfg(feature = "tracing")]
        let fut = instrument_result!(fut, span);
        fut.await?;

        self.drain_pending_results::<crate::TextProtocol>().await
    }

    pub(crate) async fn drain_pending_results<P: Protocol>(&mut self) -> Result<()> {
        loop {
            let pending = self.use_pending_result()?.cloned();
            match pending {
                Some(crate::conn::PendingResult::Pending(meta)) => {
                    let columns = match &meta {
                        ResultSetMeta::Text(columns) | ResultSetMeta::Binary(columns) => {
                            columns.clone()
                        }
                    };
                    if columns.is_empty() {
                        self.set_pending_result(None)?;
                    } else {
                        loop {
                            let packet = match self.read_packet().await {
                                Ok(packet) => packet,
                                Err(err @ Error::Server(_)) => {
                                    // An ERR packet terminates the current result set and the
                                    // whole command. Do not leave the result-set metadata
                                    // attached to the connection after that boundary.
                                    self.set_pending_result(None)?;
                                    return Err(err);
                                }
                                Err(err) => return Err(err),
                            };
                            if P::is_last_result_set_packet(self.conn.capabilities(), &packet) {
                                self.set_pending_result(None)?;
                                break;
                            }
                        }
                    }
                }
                Some(crate::conn::PendingResult::Taken(_)) => {
                    self.set_pending_result(None)?;
                }
                None => {}
            }

            if !self.conn.more_results_exists() {
                break;
            }
            self.sync_seq_id();
            #[cfg(feature = "tracing")]
            let span = tracing::debug_span!(
                "mysql_async::next_set",
                mysql_async.connection.id = self.conn.id()
            );
            let fut = async { self.read_result_set::<P>(false, None).await };
            #[cfg(feature = "tracing")]
            let fut = instrument_result!(fut, span);
            fut.await?;
        }
        Ok(())
    }

    /// Performs `COM_CHANGE_USER` using the currently configured options.
    pub(super) async fn change_user(&mut self) -> Result<()> {
        let plugin = self.conn.inner.auth_plugin.clone();
        let nonce = self.conn.inner.nonce.clone();
        let (context, procedure, response) = self.start_auth(&plugin, &nonce).await?;

        let com_change_user = ComChangeUser::new()
            .with_user(self.conn.opts().user().map(|x| x.as_bytes()))
            .with_database(self.conn.opts().db_name().map(|x| x.as_bytes()))
            .with_auth_plugin_data(response.data())
            .with_more_data(Some(
                ComChangeUserMoreData::new(if self.conn.inner.version >= (5, 5, 3) {
                    crate::consts::UTF8MB4_GENERAL_CI
                } else {
                    crate::consts::UTF8_GENERAL_CI
                })
                .with_auth_plugin(Some(self.conn.inner.auth_plugin.clone()))
                .with_connect_attributes(self.conn.connect_attributes_to_send().cloned()),
            ))
            .into_owned();

        self.write_command_unchecked(&com_change_user).await?;
        self.continue_auth(false, context, procedure, response)
            .await?;
        Ok(())
    }
}
