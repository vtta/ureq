use std::fmt;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::{io, time};

use crate::util::IoResultExt;
use crate::Error;

use super::chain::Either;
use super::time::Duration;
use super::{Buffers, ConnectionDetails, Connector, LazyBuffers, NextTimeout, Transport};

/// Connector for Unix domain sockets.
///
/// This connector allows communication with services listening on Unix
/// domain sockets (e.g., Docker daemon at `/var/run/docker.sock`).
///
/// The socket path can be provided either at construction time (for custom
/// connector chains) or via [`Config::unix_socket()`](crate::config::Config::unix_socket)
/// (for use with the default connector chain).
///
/// # Example
///
/// ```no_run
/// use ureq::Agent;
///
/// let agent: Agent = Agent::config_builder()
///     .unix_socket("/var/run/docker.sock")
///     .build()
///     .into();
///
/// let response = agent.get("http://localhost/v1.40/version").call().unwrap();
/// ```
pub struct UnixConnector {
    path: Option<Arc<PathBuf>>,
}

impl UnixConnector {
    /// Create a connector with a fixed socket path.
    ///
    /// Use this for custom connector chains via [`Agent::with_parts`](crate::Agent::with_parts).
    pub fn new(path: impl Into<PathBuf>) -> Self {
        UnixConnector {
            path: Some(Arc::new(path.into())),
        }
    }
}

impl Default for UnixConnector {
    /// Create a connector that reads the socket path from
    /// [`Config::unix_socket()`](crate::config::Config::unix_socket) at connect time.
    fn default() -> Self {
        UnixConnector { path: None }
    }
}

impl<In: Transport> Connector<In> for UnixConnector {
    type Out = Either<In, UnixTransport>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, Error> {
        if chained.is_some() {
            trace!("Skip");
            return Ok(chained.map(Either::A));
        }

        // Use path from constructor, or fall back to config.
        let path = self
            .path
            .as_deref()
            .or_else(|| details.config.unix_socket());

        let path = match path {
            Some(p) => p,
            None => return Ok(None),
        };

        trace!("Connecting to unix socket: {:?}", path);

        let stream = UnixStream::connect(path).map_err(|e| {
            debug!("Failed to connect to unix socket {:?}: {}", path, e);
            Error::Io(e)
        })?;

        debug!("Connected to unix socket: {:?}", path);

        let buffers = LazyBuffers::new(
            details.config.input_buffer_size(),
            details.config.output_buffer_size(),
        );

        let transport = UnixTransport {
            stream,
            buffers,
            timeout_write: None,
            timeout_read: None,
        };

        Ok(Some(Either::B(transport)))
    }
}

pub struct UnixTransport {
    stream: UnixStream,
    buffers: LazyBuffers,
    timeout_write: Option<Duration>,
    timeout_read: Option<Duration>,
}

fn maybe_update_timeout(
    timeout: NextTimeout,
    previous: &mut Option<Duration>,
    stream: &UnixStream,
    f: impl Fn(&UnixStream, Option<time::Duration>) -> io::Result<()>,
) -> io::Result<()> {
    let maybe_timeout = timeout.not_zero();

    if maybe_timeout != *previous {
        (f)(stream, maybe_timeout.map(|t| *t))?;
        *previous = maybe_timeout;
    }

    Ok(())
}

impl Transport for UnixTransport {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        maybe_update_timeout(
            timeout,
            &mut self.timeout_write,
            &self.stream,
            UnixStream::set_write_timeout,
        )?;

        let output = &self.buffers.output()[..amount];
        match self.stream.write_all(output).normalize_would_block() {
            Ok(v) => Ok(v),
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Err(Error::Timeout(timeout.reason)),
            Err(e) => Err(e.into()),
        }?;

        Ok(())
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        maybe_update_timeout(
            timeout,
            &mut self.timeout_read,
            &self.stream,
            UnixStream::set_read_timeout,
        )?;

        let input = self.buffers.input_append_buf();
        let amount = match self.stream.read(input).normalize_would_block() {
            Ok(v) => Ok(v),
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Err(Error::Timeout(timeout.reason)),
            Err(e) => Err(e.into()),
        }?;
        self.buffers.input_appended(amount);

        Ok(amount > 0)
    }

    fn is_open(&mut self) -> bool {
        probe_unix_stream(&mut self.stream).unwrap_or(false)
    }
}

fn probe_unix_stream(stream: &mut UnixStream) -> Result<bool, Error> {
    stream.set_nonblocking(true)?;

    let mut buf = [0];
    match stream.read(&mut buf) {
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
            // Correct condition: no waiting bytes, reading would block.
        }
        Ok(_) => {
            debug!("Unexpected bytes from server. Closing connection");
            return Ok(false);
        }
        Err(_) => return Ok(false),
    };

    stream.set_nonblocking(false)?;

    Ok(true)
}

impl fmt::Debug for UnixConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnixConnector")
            .field("path", &self.path)
            .finish()
    }
}

impl fmt::Debug for UnixTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnixTransport")
            .field("addr", &self.stream.peer_addr().ok())
            .finish()
    }
}
