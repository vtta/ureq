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

#[cfg(test)]
mod test {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::config::Config;
    use crate::unversioned::resolver::DefaultResolver;
    use crate::unversioned::transport::tcp::TcpConnector;
    use crate::unversioned::transport::Connector;
    use crate::Agent;

    use super::UnixConnector;

    struct TestUnixServer {
        path: PathBuf,
    }

    impl TestUnixServer {
        fn new() -> (Self, UnixListener) {
            static COUNTER: AtomicUsize = AtomicUsize::new(0);
            let count = COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "ureq_test_{}_{}.sock",
                std::process::id(),
                count
            ));
            // Clean up any leftover socket from a previous run.
            let _ = std::fs::remove_file(&path);
            let listener = UnixListener::bind(&path).expect("bind unix listener");
            (TestUnixServer { path }, listener)
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TestUnixServer {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn make_agent(socket_path: &Path) -> Agent {
        let config = Config::builder().unix_socket(socket_path).build();
        let connector = ().chain(UnixConnector::default()).chain(TcpConnector::default());
        Agent::with_parts(config, connector, DefaultResolver::default())
    }

    fn serve_one(listener: &UnixListener, status: u16, body: &str) {
        let (stream, _) = listener.accept().expect("accept");
        let mut reader = BufReader::new(&stream);
        // Read headers, track Content-Length if present.
        let mut content_length: usize = 0;
        let mut chunked = false;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("read line");
            if line == "\r\n" {
                break;
            }
            let lower = line.to_ascii_lowercase();
            if let Some(val) = lower.strip_prefix("content-length: ") {
                content_length = val.trim().parse().unwrap_or(0);
            }
            if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
                chunked = true;
            }
        }
        // Drain request body if present.
        if content_length > 0 {
            let mut discard = vec![0u8; content_length];
            std::io::Read::read_exact(&mut reader, &mut discard).expect("read body");
        } else if chunked {
            // Read chunked body until "0\r\n\r\n".
            loop {
                let mut size_line = String::new();
                reader.read_line(&mut size_line).expect("read chunk size");
                let size = usize::from_str_radix(size_line.trim(), 16).unwrap_or(0);
                if size == 0 {
                    // Read trailing \r\n.
                    let mut end = String::new();
                    reader.read_line(&mut end).expect("read chunk end");
                    break;
                }
                let mut chunk = vec![0u8; size];
                std::io::Read::read_exact(&mut reader, &mut chunk).expect("read chunk");
                // Read trailing \r\n after chunk data.
                let mut crlf = String::new();
                reader.read_line(&mut crlf).expect("read chunk crlf");
            }
        }
        let response = format!(
            "HTTP/1.1 {} OK\r\nContent-Length: {}\r\n\r\n{}",
            status,
            body.len(),
            body,
        );
        let mut writer = reader.into_inner();
        writer.write_all(response.as_bytes()).expect("write response");
        writer.flush().expect("flush");
    }

    #[test]
    fn test_unix_socket_get() {
        let (server, listener) = TestUnixServer::new();
        let handle = std::thread::spawn(move || {
            serve_one(&listener, 200, "hello unix");
        });

        let agent = make_agent(server.path());
        let response = agent.get("http://localhost/test").call().expect("call");

        assert_eq!(response.status(), 200);
        let body = response.into_body().read_to_string().expect("read body");
        assert_eq!(body, "hello unix");

        handle.join().expect("server thread");
    }

    #[test]
    fn test_unix_socket_post() {
        let (server, listener) = TestUnixServer::new();
        let handle = std::thread::spawn(move || {
            serve_one(&listener, 200, "ok");
        });

        let agent = make_agent(server.path());
        let response = agent
            .post("http://localhost/test")
            .send("request data")
            .expect("call");

        assert_eq!(response.status(), 200);
        let body = response.into_body().read_to_string().expect("read body");
        assert_eq!(body, "ok");

        handle.join().expect("server thread");
    }

    #[test]
    fn test_unix_socket_nonexistent_path() {
        let path = std::env::temp_dir().join("ureq_test_nonexistent.sock");
        let agent = make_agent(&path);
        let result = agent.get("http://localhost/test").call();

        match result {
            Err(crate::Error::Io(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
            }
            other => panic!("expected Io NotFound error, got: {:?}", other),
        }
    }

    #[test]
    fn test_unix_socket_arbitrary_host() {
        let (server, listener) = TestUnixServer::new();
        let handle = std::thread::spawn(move || {
            serve_one(&listener, 200, "ok");
        });

        let agent = make_agent(server.path());
        let response = agent
            .get("http://not-a-real-host.invalid/test")
            .call()
            .expect("call");

        assert_eq!(response.status(), 200);

        handle.join().expect("server thread");
    }

    #[test]
    fn test_unix_socket_connection_pooling() {
        let (server, listener) = TestUnixServer::new();
        let handle = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let mut reader = BufReader::new(&stream);
            // Handle two HTTP requests on the same connection.
            for body in &["first", "second"] {
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).expect("read line");
                    if line == "\r\n" {
                        break;
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body,
                );
                let writer = reader.get_mut();
                writer.write_all(response.as_bytes()).expect("write response");
                writer.flush().expect("flush");
            }
        });

        let agent = make_agent(server.path());

        let resp1 = agent.get("http://localhost/one").call().expect("first call");
        assert_eq!(resp1.status(), 200);
        let body1 = resp1.into_body().read_to_string().expect("read body 1");
        assert_eq!(body1, "first");

        // After consuming the first response, connection should be pooled.
        assert_eq!(agent.pool_count(), 1);

        let resp2 = agent.get("http://localhost/two").call().expect("second call");
        assert_eq!(resp2.status(), 200);
        let body2 = resp2.into_body().read_to_string().expect("read body 2");
        assert_eq!(body2, "second");

        handle.join().expect("server thread");
    }

    #[test]
    fn test_unix_connector_passthrough() {
        use crate::unversioned::resolver::Resolver;
        use crate::unversioned::transport::{ConnectionDetails, NextTimeout};
        use crate::unversioned::transport::time::{Duration, Instant};

        let connector = UnixConnector::default();
        let config = Config::builder().build();
        let uri: crate::http::Uri = "http://localhost/test".parse().expect("parse uri");
        let resolver = DefaultResolver::default();
        let now = Instant::NotHappening;
        let timeout = NextTimeout {
            after: Duration::NotHappening,
            reason: crate::Timeout::Global,
        };
        let details = ConnectionDetails {
            uri: &uri,
            addrs: resolver.empty(),
            config: &config,
            request_level: false,
            resolver: &resolver,
            now,
            timeout,
            current_time: std::sync::Arc::new(|| Instant::NotHappening),
            run_connector: std::sync::Arc::new(|_| {
                Err(crate::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "not implemented",
                )))
            }),
        };

        let result =
            <UnixConnector as Connector<()>>::connect(&connector, &details, None);
        match result {
            Ok(None) => {} // expected: yields to next connector
            other => panic!("expected Ok(None), got: {:?}", other),
        }
    }
}
