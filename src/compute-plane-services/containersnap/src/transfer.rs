// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! HTTP transfer — serves erofs images and chain-index, downloads from peers.
//!
//! Server endpoints:
//!   GET /chains          — JSON list of available chain IDs
//!   GET /erofs/<id>.erofs — download erofs image (streaming, supports Range)
//!   GET /health          — liveness check
//!
//! Client:
//!   parallel_download()  — 8-worker HTTP range request downloader

use crate::cache::ErofsCache;
use crate::chainindex::ChainIndex;
use crate::metrics::{Gauges, Metrics};

use anyhow::{Context, Result};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tracing::{info, warn};

/// Max concurrent HTTP connections served at once. Beyond this, accept
/// blocks until a permit frees. Sized for the realistic worst-case of
/// every cluster peer fetching from us simultaneously × a few keep-
/// alive sessions each; 256 covers up to ~50-node clusters with
/// headroom.
const MAX_HTTP_CONNECTIONS: usize = 256;

/// Hard ceiling on a single HTTP request line OR header line. RFC
/// doesn't pin this but 8 KiB is what nginx and most servers use by
/// default. A slow-loris that never sends a newline can no longer
/// fill memory unbounded.
const MAX_REQUEST_LINE_BYTES: u64 = 8 * 1024;

/// Per-request read deadline: how long we'll wait for the request
/// line + all headers to arrive. A hung client gets dropped instead
/// of pinning the connection task.
const REQUEST_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Start the HTTP server for erofs images, chain-index, metrics, health.
#[allow(clippy::too_many_arguments)]
pub async fn serve_http(
    port: u16,
    root: PathBuf,
    chain_index: ChainIndex,
    metrics: Arc<Metrics>,
    erofs_cache: Arc<ErofsCache>,
    bt_info_cache: Option<Arc<BtInfoCache>>,
) -> Result<()> {
    let erofs_dir = root.join("erofs");
    let addr: std::net::SocketAddr = ([0, 0, 0, 0], port).into();

    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("HTTP server listening on {}", addr);

    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_HTTP_CONNECTIONS));

    loop {
        // Acquire BEFORE accept so we don't accept a connection we
        // can't immediately serve. The accept loop naturally
        // back-pressures via the semaphore.
        let permit = semaphore.clone().acquire_owned().await?;
        let (mut stream, _) = listener.accept().await?;
        // Disable Nagle's algorithm for high-bandwidth file serving.
        // With 16 MiB read chunks below we don't have small-write
        // coalescing concerns, and Nagle's RTT-batching delay was
        // a measured source of stalls in chain dissemination.
        // Failure to set is non-fatal —
        // log and continue.
        if let Err(e) = stream.set_nodelay(true) {
            warn!("TcpStream::set_nodelay failed: {e}");
        }
        let erofs_dir = erofs_dir.clone();
        let chain_index = chain_index.clone();
        let metrics = metrics.clone();
        let erofs_cache = erofs_cache.clone();
        let bt_info_cache = bt_info_cache.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_connection(
                &mut stream,
                &erofs_dir,
                &chain_index,
                &metrics,
                &erofs_cache,
                &bt_info_cache,
            )
            .await
            {
                warn!("HTTP connection error: {}", e);
            }
            drop(permit);
        });
    }
}

/// Compute the on-demand gauges from the chain-index and the erofs/ dir.
/// Cheap: stat()s each erofs file.
fn collect_gauges(chain_index: &ChainIndex, erofs_dir: &std::path::Path) -> Gauges {
    let chain_count = chain_index.snapshot_map().len() as u64;

    let mut erofs_files = 0u64;
    let mut erofs_bytes = 0u64;
    if let Ok(entries) = std::fs::read_dir(erofs_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if s.ends_with(".erofs") {
                erofs_files += 1;
                if let Ok(meta) = entry.metadata() {
                    erofs_bytes += meta.len();
                }
            }
        }
    }

    Gauges {
        chain_index_entries: chain_count,
        erofs_files,
        erofs_bytes,
    }
}

/// Handle a single HTTP connection (may have multiple requests via keep-alive).
async fn handle_connection(
    stream: &mut tokio::net::TcpStream,
    erofs_dir: &std::path::Path,
    chain_index: &ChainIndex,
    metrics: &Metrics,
    erofs_cache: &ErofsCache,
    bt_info_cache: &Option<Arc<BtInfoCache>>,
) -> Result<()> {
    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncReadExt;

    // Capture the socket's raw file descriptor before splitting.
    // serve_file_sendfile() (the puller fast path for /erofs/*) needs
    // it to call sendfile(2) directly via nix, bypassing the userspace
    // copy that was capping per-connection throughput at ~95 MB/s.
    use std::os::fd::AsRawFd;
    let socket_fd = stream.as_raw_fd();

    let (reader, mut writer) = stream.split();
    let mut buf_reader = tokio::io::BufReader::new(reader);

    loop {
        // Wrap the entire request-line + header read in a deadline.
        // A slow-loris that streams bytes-per-second can no longer
        // pin this task forever — we drop after REQUEST_READ_TIMEOUT.
        let request_result = tokio::time::timeout(REQUEST_READ_TIMEOUT, async {
            // Cap the request line at MAX_REQUEST_LINE_BYTES. A
            // pathological client that never sends a newline can no
            // longer fill memory via read_line.
            let mut request_line = String::new();
            let n = (&mut buf_reader)
                .take(MAX_REQUEST_LINE_BYTES)
                .read_line(&mut request_line)
                .await?;
            if n == 0 {
                return Ok::<Option<(String, String, Option<String>)>, anyhow::Error>(None);
            }
            // If we hit the byte cap without a newline, treat it as a
            // malformed/oversized request — close the connection.
            if !request_line.ends_with('\n') {
                anyhow::bail!("request line exceeded {} bytes", MAX_REQUEST_LINE_BYTES);
            }

            let parts: Vec<&str> = request_line.split_whitespace().collect();
            if parts.len() < 2 {
                return Ok(None);
            }
            let method = parts[0].to_string();
            let path = parts[1].to_string();

            // Read headers, each capped at MAX_REQUEST_LINE_BYTES.
            let mut range_header = None;
            loop {
                let mut header_line = String::new();
                let hn = (&mut buf_reader)
                    .take(MAX_REQUEST_LINE_BYTES)
                    .read_line(&mut header_line)
                    .await?;
                if hn == 0 {
                    // EOF before end-of-headers — peer closed
                    // mid-request. Treat as no-op + close.
                    return Ok(None);
                }
                if !header_line.ends_with('\n') {
                    anyhow::bail!("header line exceeded {} bytes", MAX_REQUEST_LINE_BYTES);
                }
                if header_line.trim().is_empty() {
                    break;
                }
                let lower = header_line.to_lowercase();
                if lower.starts_with("range:") {
                    range_header = Some(header_line.trim().to_string());
                }
            }

            Ok(Some((method, path, range_header)))
        })
        .await;

        let (method, path, range_header) = match request_result {
            Ok(Ok(Some(parts))) => parts,
            Ok(Ok(None)) => return Ok(()), // clean close
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                // Timed out waiting for request — drop the connection.
                return Ok(());
            }
        };
        let method: &str = &method;

        // Route request.
        if path == "/health" || path == "/healthz" {
            write_response(&mut writer, 200, "text/plain", b"ok").await?;
        } else if path == "/metrics" {
            let gauges = collect_gauges(chain_index, erofs_dir);
            let body = metrics.render(&gauges);
            // Prometheus exposition format uses text/plain; version 0.0.4
            write_response(
                &mut writer,
                200,
                "text/plain; version=0.0.4",
                body.as_bytes(),
            )
            .await?;
        } else if path == "/chains" {
            let chains = chain_index.list_chains();
            let json = serde_json::to_vec(&chains).unwrap_or_default();
            write_response(&mut writer, 200, "application/json", &json).await?;
        } else if let Some(chain_name) = path.strip_prefix("/bt/info/") {
            // BT piece-info endpoint — only active when --bt-port is set.
            if let Some(cache) = bt_info_cache {
                // Chain names are our own sanitized basenames: alphanumeric + '_'.
                if chain_name.is_empty()
                    || !chain_name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    write_response(&mut writer, 400, "text/plain", b"bad request").await?;
                    writer.flush().await?;
                    continue;
                }
                let erofs_path = erofs_dir.join(format!("{}.erofs", chain_name));
                let cached = cache.read().ok().and_then(|g| g.get(chain_name).cloned());
                let pi = if let Some(pi) = cached {
                    pi
                } else {
                    if !erofs_path.exists() {
                        write_response(&mut writer, 404, "text/plain", b"not found").await?;
                        writer.flush().await?;
                        continue;
                    }
                    let chain_id = chain_name.to_string();
                    let path = erofs_path.clone();
                    match tokio::task::spawn_blocking(move || BtPieceInfo::build(&chain_id, &path))
                        .await
                    {
                        Ok(Ok(pi)) => {
                            let pi = Arc::new(pi);
                            if let Ok(mut g) = cache.write() {
                                g.insert(chain_name.to_string(), pi.clone());
                            }
                            pi
                        }
                        _ => {
                            write_response(
                                &mut writer,
                                500,
                                "text/plain",
                                b"piece info build failed",
                            )
                            .await?;
                            writer.flush().await?;
                            continue;
                        }
                    }
                };
                let json = serde_json::to_vec(&*pi).unwrap_or_default();
                write_response(&mut writer, 200, "application/json", &json).await?;
            } else {
                write_response(&mut writer, 404, "text/plain", b"bt not enabled").await?;
            }
        } else if let Some(filename) = path.strip_prefix("/imageinfo/") {
            // CRI-O mode: the layer list of an image this node holds, by
            // image key (see crio/mod.rs).
            let Some(file_path) = safe_imageinfo_path(erofs_dir, filename) else {
                write_response(&mut writer, 400, "text/plain", b"bad request").await?;
                writer.flush().await?;
                continue;
            };
            match tokio::fs::read(&file_path).await {
                Ok(body) => write_response(&mut writer, 200, "application/json", &body).await?,
                Err(_) => write_response(&mut writer, 404, "text/plain", b"not found").await?,
            }
        } else if path.starts_with("/erofs/") && method == "HEAD" {
            let filename = &path[7..];
            let Some(file_path) = safe_erofs_path(erofs_dir, filename) else {
                write_response(&mut writer, 400, "text/plain", b"bad request").await?;
                writer.flush().await?;
                continue;
            };
            match tokio::fs::metadata(&file_path).await {
                Ok(meta) => {
                    let sha_header = sha256_header(&file_path);
                    let headers = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n{}\r\n",
                        meta.len(),
                        sha_header
                    );
                    writer.write_all(headers.as_bytes()).await?;
                }
                Err(_) => {
                    write_response(&mut writer, 404, "text/plain", b"not found").await?;
                }
            }
        } else if let Some(filename) = path.strip_prefix("/erofs/") {
            let Some(file_path) = safe_erofs_path(erofs_dir, filename) else {
                write_response(&mut writer, 400, "text/plain", b"bad request").await?;
                writer.flush().await?;
                continue;
            };
            match tokio::fs::File::open(&file_path).await {
                Ok(file) => {
                    metrics.inc_erofs_serve();
                    erofs_cache.mark_used(&file_path);
                    let t_serve = std::time::Instant::now();
                    let bytes_sent = serve_file(
                        &mut writer,
                        socket_fd,
                        file,
                        &file_path,
                        range_header.as_deref(),
                    )
                    .await?;
                    metrics.observe_http_serve(t_serve.elapsed().as_secs_f64(), bytes_sent);
                }
                Err(_) => {
                    write_response(&mut writer, 404, "text/plain", b"not found").await?;
                }
            }
        } else {
            write_response(&mut writer, 404, "text/plain", b"not found").await?;
        }

        writer.flush().await?;
    }
}

/// Validate a request-path component that the client claims is an erofs
/// file basename, and return the on-disk path it should resolve to.
/// Returns None for anything that isn't a strict
/// `<chain-sanitized>.erofs` pattern.
///
/// Closes the path-traversal hole: any `..`, `/`, or absolute path would
/// silently escape `erofs_dir` via `PathBuf::join` (which RESETS the
/// path when the argument is absolute, and follows `..` literally
/// otherwise). We reject anything that isn't a basename + the .erofs
/// suffix + only hex digits and underscores in the body — the same
/// alphabet our internal chain-id sanitization produces.
fn safe_erofs_path(erofs_dir: &std::path::Path, filename: &str) -> Option<std::path::PathBuf> {
    // Reject absolute paths and anything containing a separator or
    // parent traversal. The basename must be the entire filename.
    if filename.is_empty()
        || filename.contains('/')
        || filename.contains('\\')
        || filename == "."
        || filename == ".."
    {
        return None;
    }
    // Must end with .erofs.
    let stem = filename.strip_suffix(".erofs")?;
    // Internal sanitization (chain_id.replace([':','/'], "_")) produces
    // ASCII alphanumeric + underscore. Anything else is either malformed
    // or hostile.
    if stem.is_empty() || !stem.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    Some(erofs_dir.join(filename))
}

/// `/imageinfo/<stem>.json` → `<erofs_dir>/<stem>.imageinfo.json`, with the
/// same stem rules as [`safe_erofs_path`].
pub(crate) fn safe_imageinfo_path(
    erofs_dir: &std::path::Path,
    filename: &str,
) -> Option<std::path::PathBuf> {
    let stem = filename.strip_suffix(".json")?;
    safe_erofs_path(erofs_dir, &format!("{stem}.erofs"))?;
    Some(erofs_dir.join(format!("{stem}.imageinfo.json")))
}

/// Write a simple HTTP response.
async fn write_response(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    status: u16,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    let status_text = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        206 => "Partial Content",
        500 => "Internal Server Error",
        _ => "OK",
    };
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n\r\n",
        status,
        status_text,
        content_type,
        body.len()
    );
    writer.write_all(header.as_bytes()).await?;
    writer.write_all(body).await?;
    Ok(())
}

/// Serve a file with streaming, supporting Range requests.
/// Serve the requested byte range of `file` to the socket.
///
/// Writes the HTTP response headers via the tokio writer, then hands
/// the body off to `sendfile(2)` running in a blocking thread.
/// `sendfile(2)` lets the kernel copy file pages directly into the
/// socket's send queue, bypassing the userspace `tokio::io::copy`
/// loop that was capping per-connection throughput at ~95 MB/s.
/// Falls back to the tokio loop on any
/// sendfile error so a kernel that doesn't support it (or a quirk
/// of the runtime) still produces a correct response.
async fn serve_file(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    socket_fd: std::os::fd::RawFd,
    file: tokio::fs::File,
    file_path: &std::path::Path,
    range_header: Option<&str>,
) -> Result<u64> {
    let meta = file.metadata().await?;
    let total_size = meta.len();

    // Parse Range header if present.
    let (start, end) = if let Some(range) = range_header {
        parse_range(range, total_size)?
    } else {
        (0, total_size - 1)
    };

    let content_length = end - start + 1;
    let sha_header = sha256_header(file_path);

    let header = if range_header.is_some() {
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nAccept-Ranges: bytes\r\n{}\r\n",
            content_length, start, end, total_size, sha_header
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n{}\r\n",
            content_length, sha_header
        )
    };
    writer.write_all(header.as_bytes()).await?;
    // Flush headers before handing off to sendfile so the receiver
    // can start parsing while the body is in flight.
    writer.flush().await?;

    // Try the kernel-bypass path. Consumes the tokio File.
    match sendfile_body(socket_fd, file, start, content_length).await {
        Ok(n) => Ok(n),
        Err(e) => {
            warn!(
                "sendfile fast-path failed for {}: {} — falling back to tokio copy",
                file_path.display(),
                e
            );
            // Fallback path: re-open the file (the previous attempt
            // consumed our handle) and copy via tokio. Same content
            // delivered, just slower.
            let mut file2 = tokio::fs::File::open(file_path).await?;
            file2.seek(std::io::SeekFrom::Start(start)).await?;
            let mut reader =
                tokio::io::BufReader::with_capacity(16 * 1024 * 1024, file2.take(content_length));
            let n = tokio::io::copy(&mut reader, writer).await?;
            Ok(n)
        }
    }
}

/// Send `content_length` bytes from `file` starting at `start` to the
/// socket at `socket_fd` via `sendfile(2)`. Runs the syscall in a
/// blocking thread so the tokio runtime stays available for other tasks.
async fn sendfile_body(
    socket_fd: std::os::fd::RawFd,
    file: tokio::fs::File,
    start: u64,
    content_length: u64,
) -> Result<u64> {
    // Convert the tokio File to std so we can use it from a blocking
    // thread without runtime interference. The tokio File is consumed.
    let std_file = file.into_std().await;

    tokio::task::spawn_blocking(move || -> Result<u64> {
        use std::os::fd::{AsRawFd, BorrowedFd};

        let file_fd_raw = std_file.as_raw_fd();
        // SAFETY: the socket fd is owned by the caller's tokio TcpStream
        // which the caller's task holds for the full duration of our
        // spawn_blocking await. The file fd is owned by std_file moved
        // into this closure. Both fds live longer than the BorrowedFd.
        let socket_bfd = unsafe { BorrowedFd::borrow_raw(socket_fd) };
        let file_bfd = unsafe { BorrowedFd::borrow_raw(file_fd_raw) };

        // tokio sets sockets to O_NONBLOCK. sendfile on a non-blocking
        // socket returns EAGAIN whenever the send buffer is full, which
        // would force us into a retry loop. Easier: temporarily clear
        // O_NONBLOCK for the duration of the sendfile, restore on exit.
        // We're inside spawn_blocking, so a blocking syscall doesn't
        // freeze the tokio runtime.
        //
        // nix 0.29's fcntl takes `RawFd` directly, not AsFd — different
        // shape from sys::sendfile which uses AsFd. Pass the raw int.
        let orig_flags_bits = nix::fcntl::fcntl(socket_fd, nix::fcntl::FcntlArg::F_GETFL)?;
        let orig_flags = nix::fcntl::OFlag::from_bits_truncate(orig_flags_bits);
        let blocking_flags = orig_flags & !nix::fcntl::OFlag::O_NONBLOCK;
        nix::fcntl::fcntl(socket_fd, nix::fcntl::FcntlArg::F_SETFL(blocking_flags))?;

        // sendfile loop. The kernel may send less than `count` per call
        // (e.g. when the send buffer fills); keep going until we've
        // pushed `content_length` total or hit EOF / error.
        let mut offset = start as libc::off64_t;
        let mut total_sent: u64 = 0;
        let mut result: Result<()> = Ok(());
        while total_sent < content_length {
            let remaining = content_length - total_sent;
            // Cap each syscall at 2 GiB. sendfile's `count` is usize,
            // and the kernel never sends more than INT_MAX per call
            // anyway. Loop covers larger files.
            let to_send = remaining.min(2 * 1024 * 1024 * 1024) as usize;
            match nix::sys::sendfile::sendfile64(socket_bfd, file_bfd, Some(&mut offset), to_send) {
                Ok(0) => break, // EOF — shouldn't happen since size is known
                Ok(n) => total_sent += n as u64,
                Err(e) => {
                    result = Err(anyhow::anyhow!("sendfile: {}", e));
                    break;
                }
            }
        }

        // Restore the socket's original O_NONBLOCK regardless of
        // success/failure. Critical for tokio: after our blocking
        // hand-off completes, the runtime expects nonblocking semantics
        // back. Best-effort — log if restore fails.
        if let Err(e) = nix::fcntl::fcntl(socket_fd, nix::fcntl::FcntlArg::F_SETFL(orig_flags)) {
            warn!("failed to restore socket O_NONBLOCK: {}", e);
        }

        result?;
        if total_sent < content_length {
            // Partial transfer with no error reported — surface as error
            // so the caller's keep-alive loop reconnects cleanly.
            return Err(anyhow::anyhow!(
                "sendfile short transfer: {} of {} bytes",
                total_sent,
                content_length
            ));
        }
        Ok(total_sent)
    })
    .await?
}

/// Parse a Range header like "Range: bytes=0-1023" or "bytes=1024-".
fn parse_range(header: &str, total: u64) -> Result<(u64, u64)> {
    // Header format: "Range: bytes=START-END"
    let value = header
        .split_once(':')
        .map(|(_, v)| v.trim())
        .unwrap_or(header.trim());

    let range = value
        .strip_prefix("bytes=")
        .ok_or_else(|| anyhow::anyhow!("invalid range: {}", header))?;

    let parts: Vec<&str> = range.split('-').collect();
    if parts.len() != 2 {
        anyhow::bail!("invalid range: {}", header);
    }

    let start: u64 = parts[0].parse().unwrap_or(0);
    let end: u64 = if parts[1].is_empty() {
        total - 1
    } else {
        parts[1].parse().unwrap_or(total - 1)
    };

    Ok((start, std::cmp::min(end, total - 1)))
}

/// HTTP response header advertising the source-side sha256 of the erofs
/// file. The downloading peer verifies its received bytes against this
/// before mounting; mismatch signals corruption (transit) or divergence
/// (peer disagrees with us).
const SHA_HEADER_NAME: &str = "X-Containersnap-SHA256";

/// Result of a parallel_download — the bytes are on disk; the optional
/// sha is what the source advertised in its response headers (for the
/// caller to verify against `integrity::compute_sha256(dst)`).
pub struct DownloadResult {
    pub size: u64,
    pub source_sha256: Option<String>,
}

/// Build the `X-Containersnap-SHA256: <hex>\r\n` line for an HTTP response,
/// or empty if there is no trustworthy hash (the file changed after it was
/// recorded, or cannot be read). Peers refuse a file sent without it.
fn sha256_header(file_path: &std::path::Path) -> String {
    match crate::integrity::ensure_sha256(file_path) {
        Ok(d) => format!("{}: {}\r\n", SHA_HEADER_NAME, d),
        Err(e) => {
            warn!("not vouching for {}: {:#}", file_path.display(), e);
            String::new()
        }
    }
}

/// Number of attempts (initial + retries) for each per-worker HTTP
/// range request. A transient 5xx or connection reset on a single
/// worker shouldn't fail the whole download; the cost is bounded.
const HTTP_RETRY_ATTEMPTS: u32 = 3;

/// A download in progress: its worker tasks and temporary file. Dropped
/// before `done` (the caller gave up and dropped the future, or a worker
/// failed), it aborts the workers and deletes the file, so no download
/// keeps running or keeps its partial file after its caller has gone.
struct InFlight<T> {
    workers: Vec<tokio::task::JoinHandle<T>>,
    tmp: Option<std::path::PathBuf>,
}

impl<T> InFlight<T> {
    fn new(tmp: &std::path::Path) -> Self {
        Self {
            workers: Vec::new(),
            tmp: Some(tmp.to_path_buf()),
        }
    }

    /// The temporary file has been renamed into place: keep it.
    fn done(mut self) {
        self.tmp = None;
    }
}

impl<T> Drop for InFlight<T> {
    fn drop(&mut self) {
        for w in &self.workers {
            w.abort();
        }
        if let Some(tmp) = self.tmp.take() {
            let _ = std::fs::remove_file(tmp);
        }
    }
}

/// Download a file using parallel HTTP range requests.
pub async fn parallel_download(
    url: &str,
    dst: &std::path::Path,
    workers: usize,
) -> Result<DownloadResult> {
    let client = reqwest::Client::new();

    // HEAD request to get content length AND the source-advertised sha256.
    // Don't trust Content-Length even on a 4xx/5xx
    // — a 404 body of "not found" would yield total_size=9 and we'd write
    // an HTML error page as the erofs. Validate the status code first.
    let head = client.head(url).send().await.context("HEAD request")?;
    if !head.status().is_success() {
        anyhow::bail!("HEAD {} returned status {}", url, head.status());
    }
    let total_size = head
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or_else(|| anyhow::anyhow!("no content-length from {}", url))?;
    let source_sha256 = head
        .headers()
        .get(SHA_HEADER_NAME)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit()));

    if total_size == 0 {
        tokio::fs::write(dst, b"").await?;
        return Ok(DownloadResult {
            size: 0,
            source_sha256,
        });
    }

    // For small files, single request is faster.
    if total_size < 1_000_000 || workers <= 1 {
        // Stream the body straight to disk instead of buffering the
        // whole response in RAM. The body is < 1 MB on this branch
        // so it's mostly hygiene, but keeps the path uniform with
        // the parallel path below. Status MUST be 200 OK.
        let resp = client.get(url).send().await.context("download GET")?;
        if !resp.status().is_success() {
            anyhow::bail!(
                "GET {} returned status {} (expected 200)",
                url,
                resp.status()
            );
        }
        let mut resp = resp;
        // Into a temporary file, renamed when complete: a short or
        // cancelled read must not leave a truncated image under the
        // final name, where it would pass for a downloaded one.
        let tmp_path = dst.with_extension("erofs.dl");
        let inflight = InFlight::<()>::new(&tmp_path);
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        let mut written: u64 = 0;
        while let Some(chunk) = resp.chunk().await? {
            file.write_all(&chunk).await?;
            written += chunk.len() as u64;
        }
        file.flush().await?;
        // Validate byte count matches Content-Length. Without this a
        // short read would produce a truncated erofs that mounts but
        // fails reads partway through a layer.
        if written != total_size {
            anyhow::bail!(
                "short read from {}: got {} bytes, expected {}",
                url,
                written,
                total_size
            );
        }
        tokio::fs::rename(&tmp_path, dst).await?;
        inflight.done();
        return Ok(DownloadResult {
            size: total_size,
            source_sha256,
        });
    }

    // Split into chunks for parallel download.
    let chunk_size = total_size.div_ceil(workers as u64);
    let tmp_path = dst.with_extension("erofs.dl");

    // Pre-allocate file.
    let mut inflight = InFlight::new(&tmp_path);
    {
        let file = tokio::fs::File::create(&tmp_path).await?;
        file.set_len(total_size).await?;
    }

    let start_time = std::time::Instant::now();
    for i in 0..workers {
        let start = i as u64 * chunk_size;
        let end = std::cmp::min(start + chunk_size - 1, total_size - 1);
        if start > total_size - 1 {
            break;
        }
        let expected = end - start + 1;

        let client = client.clone();
        let url = url.to_string();
        let tmp_path = tmp_path.clone();

        inflight.workers.push(tokio::spawn(async move {
            // Check the response status and the byte count. A server that
            // ignored Range and returned 200 with the full body would
            // have every worker overwriting the file at conflicting
            // offsets; a transient 5xx would corrupt one chunk.
            //
            // Now: require 206 Partial Content (the spec-correct
            // response to a Range request — 200 means the server
            // ignored Range), validate the byte count matches the
            // expected window, retry transient failures up to
            // HTTP_RETRY_ATTEMPTS times.
            let range = format!("bytes={}-{}", start, end);

            let mut last_err: Option<anyhow::Error> = None;
            for attempt in 0..HTTP_RETRY_ATTEMPTS {
                let resp_result = client.get(&url).header("Range", &range).send().await;

                let resp = match resp_result {
                    Ok(r) => r,
                    Err(e) => {
                        last_err = Some(anyhow::anyhow!("attempt {} send: {}", attempt + 1, e));
                        continue;
                    }
                };

                let status = resp.status();
                // Per RFC 7233, a Range request that the server
                // honored returns 206. 200 means the server ignored
                // the Range header — we'd write the full body at
                // this worker's offset, corrupting the file.
                if status != reqwest::StatusCode::PARTIAL_CONTENT {
                    last_err = Some(anyhow::anyhow!(
                        "attempt {} got status {} (expected 206 Partial Content)",
                        attempt + 1,
                        status
                    ));
                    // 4xx is not transient; 5xx is. Bail immediately on 4xx.
                    if status.is_client_error() {
                        break;
                    }
                    continue;
                }

                let mut file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&tmp_path)
                    .await?;
                file.seek(std::io::SeekFrom::Start(start)).await?;

                let mut written: u64 = 0;
                let mut resp = resp;
                let stream_result: anyhow::Result<()> = async {
                    while let Some(chunk) = resp.chunk().await? {
                        file.write_all(&chunk).await?;
                        written += chunk.len() as u64;
                    }
                    file.flush().await?;
                    Ok(())
                }
                .await;

                if let Err(e) = stream_result {
                    last_err = Some(anyhow::anyhow!("attempt {} stream: {}", attempt + 1, e));
                    continue;
                }

                // Final byte-count check: 206 said this range, the
                // server better have delivered exactly that many
                // bytes. Short reads silently corrupt the file.
                if written != expected {
                    last_err = Some(anyhow::anyhow!(
                        "attempt {} short read: got {} bytes, expected {}",
                        attempt + 1,
                        written,
                        expected
                    ));
                    continue;
                }

                return Ok::<u64, anyhow::Error>(written);
            }

            Err(last_err.unwrap_or_else(|| anyhow::anyhow!("download failed after all retries")))
        }));
    }

    for worker in inflight.workers.iter_mut() {
        worker.await??;
    }

    // Atomic rename.
    tokio::fs::rename(&tmp_path, dst).await?;
    inflight.done();

    let elapsed = start_time.elapsed();
    let speed = if elapsed.as_millis() > 0 {
        total_size / elapsed.as_millis() as u64 // bytes per ms = KB/s
    } else {
        0
    };

    info!(
        "download: {} -> {} ({}MB in {:?}, {} MB/s, {} workers)",
        url,
        dst.display(),
        total_size / 1_000_000,
        elapsed,
        speed / 1000, // KB/s to MB/s
        workers
    );

    Ok(DownloadResult {
        size: total_size,
        source_sha256,
    })
}

// ===========================================================================
// BitTorrent peer wire protocol (opt-in via --bt-port)
//
// A datacenter-local swarming transport for erofs chains, layered ALONGSIDE
// the default HTTP transfer above. Disabled unless --bt-port is set. Discovery
// is handled by the mesh/registry backends — we skip DHT and trackers entirely.
//
// Wire format follows BEP-0003 (handshake + length-prefixed messages) with two
// deliberate deviations: the protocol identifier is "containersnap bt v1" (not
// "BitTorrent protocol"), and piece integrity uses SHA-256 (not SHA-1). One
// torrent == one erofs chain, so existing chain-by-chain pipelining is
// preserved. TCP only — uTP/LEDBAT congestion backoff is pointless on a DC
// spine where nodes don't compete with WAN traffic.
// ===========================================================================

/// Shared cache: sanitized chain filename → computed BtPieceInfo.
/// `None` (at the call sites) when --bt-port is not set (BT disabled).
pub type BtInfoCache =
    std::sync::RwLock<std::collections::HashMap<String, std::sync::Arc<BtPieceInfo>>>;

/// Per-chain piece metadata for BT swarming.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BtPieceInfo {
    pub chain_id: String,
    pub file_size: u64,
    pub piece_size: u32,
    pub piece_count: u32,
    /// SHA-256 of each piece, lowercase hex. Last piece may be shorter.
    pub piece_hashes: Vec<String>,
}

const BT_PROTO: &[u8] = b"containersnap bt v1";
const BT_PIECE_SIZE: u32 = 256 * 1024; // 256 KiB

// BEP-0003 handshake: pstrlen(1) + pstr + reserved(8) + info_hash(20) + peer_id(20).
// Offsets derive from BT_PROTO so changing the identifier can't desync them.
const BT_HS_RESERVED: usize = 1 + BT_PROTO.len();
const BT_HS_INFO_HASH: usize = BT_HS_RESERVED + 8;
const BT_HS_PEER_ID: usize = BT_HS_INFO_HASH + 20;
const BT_HANDSHAKE_LEN: usize = BT_HS_PEER_ID + 20;
const BT_PIPELINE: usize = 4;
const BT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const BT_PIECE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const BT_MAX_MSG_LEN: usize = BT_PIECE_SIZE as usize + 64;
const BT_MAX_BT_PEERS: usize = 50;
// BT message IDs (BEP-0003). BT_KEEPALIVE is a synthetic id for the
// zero-length keep-alive frame (which has no id byte on the wire).
const BT_KEEPALIVE: u8 = 255;
const BT_CHOKE: u8 = 0;
const BT_UNCHOKE: u8 = 1;
const BT_INTERESTED: u8 = 2;
const BT_NOT_INTERESTED: u8 = 3;
const BT_HAVE: u8 = 4;
const BT_BITFIELD: u8 = 5;
const BT_REQUEST: u8 = 6;
const BT_PIECE_MSG: u8 = 7;
const BT_CANCEL: u8 = 8;

impl BtPieceInfo {
    /// Compute piece info by hashing the erofs file. CPU+IO intensive —
    /// callers run this in spawn_blocking.
    pub fn build(chain_id: &str, path: &std::path::Path) -> Result<Self> {
        use sha2::{Digest, Sha256};
        use std::io::{Read, Seek, SeekFrom};
        let mut f = std::fs::File::open(path)?;
        let file_size = f.metadata()?.len();
        if file_size == 0 {
            return Ok(Self {
                chain_id: chain_id.to_string(),
                file_size: 0,
                piece_size: BT_PIECE_SIZE,
                piece_count: 0,
                piece_hashes: vec![],
            });
        }
        let piece_count = file_size.div_ceil(BT_PIECE_SIZE as u64) as u32;
        let mut piece_hashes = Vec::with_capacity(piece_count as usize);
        let mut buf = vec![0u8; BT_PIECE_SIZE as usize];
        for i in 0..piece_count {
            let offset = i as u64 * BT_PIECE_SIZE as u64;
            let len = ((file_size - offset) as u32).min(BT_PIECE_SIZE) as usize;
            f.seek(SeekFrom::Start(offset))?;
            f.read_exact(&mut buf[..len])?;
            piece_hashes.push(bt_hex(&Sha256::digest(&buf[..len])));
        }
        Ok(Self {
            chain_id: chain_id.to_string(),
            file_size,
            piece_size: BT_PIECE_SIZE,
            piece_count,
            piece_hashes,
        })
    }

    pub fn piece_len(&self, i: u32) -> u32 {
        let offset = i as u64 * self.piece_size as u64;
        ((self.file_size - offset) as u32).min(self.piece_size)
    }

    /// 20-byte info_hash: first 20 bytes of SHA-256(chain_id).
    pub fn info_hash(&self) -> [u8; 20] {
        use sha2::{Digest, Sha256};
        let h = Sha256::digest(self.chain_id.as_bytes());
        let mut out = [0u8; 20];
        out.copy_from_slice(&h[..20]);
        out
    }

    /// 20-byte peer_id derived from node IP.
    pub fn peer_id(my_addr: std::net::IpAddr) -> [u8; 20] {
        use sha2::{Digest, Sha256};
        let h = Sha256::digest(my_addr.to_string().as_bytes());
        let mut out = [0u8; 20];
        out.copy_from_slice(&h[..20]);
        out
    }

    pub fn verify_piece(&self, idx: u32, data: &[u8]) -> bool {
        use sha2::{Digest, Sha256};
        match self.piece_hashes.get(idx as usize) {
            Some(h) => bt_hex(&Sha256::digest(data)) == *h,
            None => false,
        }
    }
}

fn bt_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

async fn bt_send_handshake(
    w: &mut (impl tokio::io::AsyncWrite + Unpin),
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut frame = [0u8; BT_HANDSHAKE_LEN];
    frame[0] = BT_PROTO.len() as u8;
    frame[1..1 + BT_PROTO.len()].copy_from_slice(BT_PROTO);
    // [BT_HS_RESERVED..BT_HS_INFO_HASH] reserved = 0
    frame[BT_HS_INFO_HASH..BT_HS_PEER_ID].copy_from_slice(info_hash);
    frame[BT_HS_PEER_ID..BT_HANDSHAKE_LEN].copy_from_slice(peer_id);
    w.write_all(&frame).await?;
    Ok(())
}

async fn bt_recv_handshake(
    r: &mut (impl tokio::io::AsyncRead + Unpin),
) -> Result<([u8; 20], [u8; 20])> {
    use tokio::io::AsyncReadExt;
    let mut frame = [0u8; BT_HANDSHAKE_LEN];
    r.read_exact(&mut frame).await?;
    let pstrlen = frame[0] as usize;
    if pstrlen != BT_PROTO.len() || &frame[1..1 + pstrlen] != BT_PROTO {
        anyhow::bail!("bt: unexpected protocol identifier in handshake");
    }
    let mut info_hash = [0u8; 20];
    let mut pid = [0u8; 20];
    info_hash.copy_from_slice(&frame[BT_HS_INFO_HASH..BT_HS_PEER_ID]);
    pid.copy_from_slice(&frame[BT_HS_PEER_ID..BT_HANDSHAKE_LEN]);
    Ok((info_hash, pid))
}

async fn bt_recv_msg(r: &mut (impl tokio::io::AsyncRead + Unpin)) -> Result<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 {
        return Ok((BT_KEEPALIVE, vec![]));
    }
    if len > BT_MAX_MSG_LEN {
        anyhow::bail!("bt: message too large ({} bytes)", len);
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok((payload[0], payload[1..].to_vec()))
}

async fn bt_send_msg(
    w: &mut (impl tokio::io::AsyncWrite + Unpin),
    msg_id: u8,
    payload: &[u8],
) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let len = (1 + payload.len()) as u32;
    let mut hdr = [0u8; 5];
    hdr[..4].copy_from_slice(&len.to_be_bytes());
    hdr[4] = msg_id;
    w.write_all(&hdr).await?;
    if !payload.is_empty() {
        w.write_all(payload).await?;
    }
    Ok(())
}

fn full_bitfield(piece_count: u32) -> Vec<u8> {
    if piece_count == 0 {
        return vec![];
    }
    let byte_count = (piece_count as usize).div_ceil(8);
    let mut bits = vec![0xFFu8; byte_count];
    let spare = (byte_count * 8) as u32 - piece_count;
    if spare > 0 {
        *bits.last_mut().unwrap() &= 0xFF << spare;
    }
    bits
}

#[allow(dead_code)] // puller-side; wired into snapshotter in a follow-up
fn parse_bitfield(bytes: &[u8], piece_count: u32) -> Vec<bool> {
    (0..piece_count as usize)
        .map(|i| {
            let byte_idx = i / 8;
            let bit = 7 - (i % 8);
            byte_idx < bytes.len() && (bytes[byte_idx] >> bit) & 1 == 1
        })
        .collect()
}

/// Start the BT peer wire server on `bt_port`. Only spawned when --bt-port > 0.
pub async fn serve_bt(
    bt_port: u16,
    erofs_dir: std::path::PathBuf,
    chain_index: crate::chainindex::ChainIndex,
    bt_info_cache: std::sync::Arc<BtInfoCache>,
    my_addr: std::net::IpAddr,
) -> Result<()> {
    let addr: std::net::SocketAddr = ([0, 0, 0, 0], bt_port).into();
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("BT peer wire server listening on {}", addr);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_HTTP_CONNECTIONS));

    loop {
        let permit = semaphore.clone().acquire_owned().await?;
        let (stream, peer_addr) = listener.accept().await?;
        if let Err(e) = stream.set_nodelay(true) {
            warn!("bt set_nodelay: {e}");
        }
        let erofs_dir = erofs_dir.clone();
        let chain_index = chain_index.clone();
        let bt_info_cache = bt_info_cache.clone();
        tokio::spawn(async move {
            if let Err(e) =
                bt_serve_peer(stream, &erofs_dir, &chain_index, &bt_info_cache, my_addr).await
            {
                warn!("bt peer {} error: {}", peer_addr, e);
            }
            drop(permit);
        });
    }
}

/// Handle one seeder-side BT peer connection.
async fn bt_serve_peer(
    stream: tokio::net::TcpStream,
    erofs_dir: &std::path::Path,
    chain_index: &crate::chainindex::ChainIndex,
    bt_info_cache: &std::sync::Arc<BtInfoCache>,
    my_addr: std::net::IpAddr,
) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let (mut reader, mut writer) = tokio::io::split(stream);

    let (their_info_hash, _) =
        tokio::time::timeout(BT_CONNECT_TIMEOUT, bt_recv_handshake(&mut reader))
            .await
            .context("bt handshake timeout")??;

    // Find the chain matching their info_hash (check cache, then build).
    let piece_info =
        bt_find_piece_info(their_info_hash, erofs_dir, chain_index, bt_info_cache).await?;

    let pid = BtPieceInfo::peer_id(my_addr);
    bt_send_handshake(&mut writer, &piece_info.info_hash(), &pid).await?;
    bt_send_msg(&mut writer, BT_UNCHOKE, &[]).await?;
    bt_send_msg(
        &mut writer,
        BT_BITFIELD,
        &full_bitfield(piece_info.piece_count),
    )
    .await?;
    writer.flush().await?;

    let erofs_path = {
        let s = piece_info.chain_id.replace([':', '/'], "_");
        erofs_dir.join(format!("{}.erofs", s))
    };

    loop {
        let (msg_id, payload) = tokio::time::timeout(BT_PIECE_TIMEOUT, bt_recv_msg(&mut reader))
            .await
            .context("bt receive timeout")??;

        match msg_id {
            BT_KEEPALIVE | BT_INTERESTED | BT_CHOKE | BT_HAVE | BT_CANCEL => {}
            BT_NOT_INTERESTED => break,
            BT_REQUEST => {
                if payload.len() < 12 {
                    anyhow::bail!("bt: Request too short");
                }
                let piece_idx = u32::from_be_bytes(payload[0..4].try_into().unwrap());
                let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let length = u32::from_be_bytes(payload[8..12].try_into().unwrap());
                if piece_idx >= piece_info.piece_count {
                    anyhow::bail!("bt: piece_idx {} out of range", piece_idx);
                }
                let max = piece_info.piece_len(piece_idx).saturating_sub(begin);
                let length = length.min(max);
                if length == 0 {
                    continue;
                }
                let offset = piece_idx as u64 * piece_info.piece_size as u64 + begin as u64;
                let path = erofs_path.clone();
                let data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                    use std::io::{Read, Seek, SeekFrom};
                    let mut f = std::fs::File::open(&path)?;
                    f.seek(SeekFrom::Start(offset))?;
                    let mut buf = vec![0u8; length as usize];
                    f.read_exact(&mut buf)?;
                    Ok(buf)
                })
                .await??;
                let mut p = Vec::with_capacity(8 + data.len());
                p.extend_from_slice(&piece_idx.to_be_bytes());
                p.extend_from_slice(&begin.to_be_bytes());
                p.extend_from_slice(&data);
                bt_send_msg(&mut writer, BT_PIECE_MSG, &p).await?;
                writer.flush().await?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Find piece info for the given info_hash, building it if not cached.
async fn bt_find_piece_info(
    target_hash: [u8; 20],
    erofs_dir: &std::path::Path,
    chain_index: &crate::chainindex::ChainIndex,
    bt_info_cache: &std::sync::Arc<BtInfoCache>,
) -> Result<std::sync::Arc<BtPieceInfo>> {
    // Check cache first.
    if let Ok(g) = bt_info_cache.read() {
        for pi in g.values() {
            if pi.info_hash() == target_hash {
                return Ok(pi.clone());
            }
        }
    }
    // Build piece info for erofs chains until we find a matching info_hash.
    for c in chain_index.list_chains() {
        if !c.erofs {
            continue;
        }
        let sanitized = c.id.replace([':', '/'], "_");
        // Skip if already cached (it would have matched above).
        if bt_info_cache
            .read()
            .ok()
            .map(|g| g.contains_key(&sanitized))
            .unwrap_or(false)
        {
            continue;
        }
        let erofs_path = erofs_dir.join(format!("{}.erofs", sanitized));
        if !erofs_path.exists() {
            continue;
        }
        let chain_id = c.id.clone();
        let path = erofs_path.clone();
        let pi =
            tokio::task::spawn_blocking(move || BtPieceInfo::build(&chain_id, &path)).await??;
        let pi = std::sync::Arc::new(pi);
        if let Ok(mut g) = bt_info_cache.write() {
            g.insert(sanitized, pi.clone());
        }
        if pi.info_hash() == target_hash {
            return Ok(pi);
        }
    }
    anyhow::bail!("bt: no chain matches the requested info_hash")
}

/// Download an erofs chain from multiple BT peers simultaneously.
/// Peers are divided into contiguous piece slices; each peer downloads its
/// slice concurrently. Enable with --bt-port; `bt_port` must match on all
/// peers.
pub async fn bt_download(
    piece_info: &BtPieceInfo,
    peers: &[crate::discovery::PeerInfo],
    bt_port: u16,
    my_addr: std::net::IpAddr,
    dst: &std::path::Path,
) -> Result<DownloadResult> {
    if peers.is_empty() {
        anyhow::bail!("bt_download: no peers");
    }
    if piece_info.piece_count == 0 {
        tokio::fs::write(dst, b"").await?;
        return Ok(DownloadResult {
            size: 0,
            source_sha256: None,
        });
    }

    let tmp = dst.with_extension("erofs.bt");
    let mut inflight = InFlight::new(&tmp);
    {
        let f = tokio::fs::File::create(&tmp).await?;
        f.set_len(piece_info.file_size).await?;
    }

    let n_peers = peers.len().min(BT_MAX_BT_PEERS);
    let pieces_per_peer = (piece_info.piece_count as usize).div_ceil(n_peers);
    let pi = std::sync::Arc::new(piece_info.clone());
    let tmp_arc = std::sync::Arc::new(tmp.to_path_buf());

    let (piece_tx, mut piece_rx) =
        tokio::sync::mpsc::channel::<(u32, Vec<u8>)>(n_peers * BT_PIPELINE * 2);

    for (i, peer) in peers[..n_peers].iter().enumerate() {
        let start = (i * pieces_per_peer) as u32;
        let end = ((i + 1) * pieces_per_peer).min(piece_info.piece_count as usize) as u32;
        if start >= piece_info.piece_count {
            break;
        }
        let peer_addr = std::net::SocketAddr::new(peer.addr, bt_port);
        let pi2 = pi.clone();
        let tx = piece_tx.clone();
        inflight.workers.push(tokio::spawn(async move {
            if let Err(e) = bt_peer_download_range(peer_addr, pi2, start..end, tx, my_addr).await {
                warn!("bt peer {}: {}", peer_addr, e);
            }
        }));
    }
    drop(piece_tx);

    let mut completed = 0u32;
    while let Some((piece_idx, data)) = piece_rx.recv().await {
        let offset = piece_idx as u64 * pi.piece_size as u64;
        let path = tmp_arc.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            use std::io::{Seek, SeekFrom, Write};
            let mut f = std::fs::OpenOptions::new().write(true).open(&*path)?;
            f.seek(SeekFrom::Start(offset))?;
            f.write_all(&data)?;
            Ok(())
        })
        .await??;
        completed += 1;
        if completed.is_multiple_of(256) || completed == pi.piece_count {
            info!("bt download: {}/{} pieces", completed, pi.piece_count);
        }
    }

    for w in inflight.workers.iter_mut() {
        let _ = w.await;
    }

    if completed < pi.piece_count {
        // `inflight` deletes the partial file.
        anyhow::bail!(
            "bt download incomplete: {}/{} pieces",
            completed,
            pi.piece_count
        );
    }

    let dst = dst.to_path_buf();
    tokio::fs::rename(&*tmp_arc, &dst).await?;
    inflight.done();
    info!(
        "bt download complete: {} pieces ({} MB)",
        pi.piece_count,
        pi.file_size / 1_000_000
    );

    Ok(DownloadResult {
        size: pi.file_size,
        source_sha256: None,
    })
}

async fn bt_peer_download_range(
    peer_addr: std::net::SocketAddr,
    pi: std::sync::Arc<BtPieceInfo>,
    piece_range: std::ops::Range<u32>,
    piece_tx: tokio::sync::mpsc::Sender<(u32, Vec<u8>)>,
    my_addr: std::net::IpAddr,
) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let stream = tokio::time::timeout(
        BT_CONNECT_TIMEOUT,
        tokio::net::TcpStream::connect(peer_addr),
    )
    .await
    .context("bt connect timeout")?
    .context("bt connect")?;
    if let Err(e) = stream.set_nodelay(true) {
        warn!("bt set_nodelay: {}", e);
    }

    let (mut reader, mut writer) = tokio::io::split(stream);
    let info_hash = pi.info_hash();
    let pid = BtPieceInfo::peer_id(my_addr);

    bt_send_handshake(&mut writer, &info_hash, &pid).await?;
    let (their_hash, _) = tokio::time::timeout(BT_CONNECT_TIMEOUT, bt_recv_handshake(&mut reader))
        .await
        .context("bt handshake timeout")??;
    if their_hash != info_hash {
        anyhow::bail!("bt: info_hash mismatch from {}", peer_addr);
    }

    // Wait for unchoke (seeder sends it right after handshake).
    let mut am_choked = true;
    for _ in 0..10 {
        let (msg_id, _) = tokio::time::timeout(BT_CONNECT_TIMEOUT, bt_recv_msg(&mut reader))
            .await
            .context("bt unchoke timeout")??;
        if msg_id == BT_UNCHOKE {
            am_choked = false;
            break;
        }
    }
    if am_choked {
        anyhow::bail!("bt: never unchoked by {}", peer_addr);
    }

    bt_send_msg(&mut writer, BT_INTERESTED, &[]).await?;
    writer.flush().await?;

    let pieces: Vec<u32> = piece_range.collect();
    for batch in pieces.chunks(BT_PIPELINE) {
        for &idx in batch {
            let len = pi.piece_len(idx);
            let mut req = [0u8; 12];
            req[0..4].copy_from_slice(&idx.to_be_bytes());
            req[4..8].copy_from_slice(&0u32.to_be_bytes());
            req[8..12].copy_from_slice(&len.to_be_bytes());
            bt_send_msg(&mut writer, BT_REQUEST, &req).await?;
        }
        writer.flush().await?;

        let mut received: std::collections::HashMap<u32, Vec<u8>> =
            std::collections::HashMap::new();
        while received.len() < batch.len() {
            let (msg_id, payload) =
                tokio::time::timeout(BT_PIECE_TIMEOUT, bt_recv_msg(&mut reader))
                    .await
                    .context("bt piece timeout")??;
            if msg_id == BT_KEEPALIVE {
                continue;
            }
            if msg_id != BT_PIECE_MSG {
                continue;
            }
            if payload.len() < 8 {
                anyhow::bail!("bt: Piece payload too short");
            }
            let recv_idx = u32::from_be_bytes(payload[0..4].try_into().unwrap());
            let data = payload[8..].to_vec();
            if !pi.verify_piece(recv_idx, &data) {
                anyhow::bail!("bt: piece {} from {} failed SHA-256", recv_idx, peer_addr);
            }
            received.insert(recv_idx, data);
        }
        for &idx in batch {
            if let Some(data) = received.remove(&idx) {
                piece_tx
                    .send((idx, data))
                    .await
                    .map_err(|_| anyhow::anyhow!("bt: writer channel closed"))?;
            }
        }
    }

    bt_send_msg(&mut writer, BT_NOT_INTERESTED, &[]).await?;
    writer.flush().await?;
    Ok(())
}

/// Fetch BtPieceInfo from a peer via HTTP GET /bt/info/<chain>.
/// Called before connecting to the BT port.
pub async fn fetch_bt_piece_info(
    peer_addr: std::net::IpAddr,
    http_port: u16,
    chain_id: &str,
) -> Result<BtPieceInfo> {
    let sanitized = chain_id.replace([':', '/'], "_");
    let url = format!("http://{}:{}/bt/info/{}", peer_addr, http_port, sanitized);
    let resp = reqwest::get(&url).await.context("fetch bt piece info")?;
    if !resp.status().is_success() {
        anyhow::bail!("GET {} returned {}", url, resp.status());
    }
    resp.json().await.context("parse bt piece info")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An HTTP server for one file of `size` bytes that sends `send` bytes
    /// of each GET and then trickles a byte every 20 ms. Returns its
    /// address and the number of connections still open.
    async fn trickle_server(
        size: u64,
        send: u64,
    ) -> (
        std::net::SocketAddr,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let open = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let o = open.clone();
        tokio::spawn(async move {
            loop {
                let (mut c, _) = listener.accept().await.unwrap();
                let o = o.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = c.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let sha = "a".repeat(64);
                    if req.starts_with("HEAD") {
                        let h = format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\n{SHA_HEADER_NAME}: {sha}\r\nConnection: close\r\n\r\n");
                        let _ = c.write_all(h.as_bytes()).await;
                        return;
                    }
                    let (status, len) = match req
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("range: bytes="))
                    {
                        Some(l) => {
                            let r = &l["range: bytes=".len()..];
                            let (a, b) = r.trim().split_once('-').unwrap();
                            let (a, b): (u64, u64) = (a.parse().unwrap(), b.parse().unwrap());
                            ("206 Partial Content", b - a + 1)
                        }
                        None => ("200 OK", size),
                    };
                    let h = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
                    );
                    if c.write_all(h.as_bytes()).await.is_err() {
                        return;
                    }
                    o.fetch_add(1, Ordering::SeqCst);
                    let mut sent = 0u64;
                    while sent < len {
                        let n = if sent < send {
                            (send - sent).min(len - sent)
                        } else {
                            1
                        };
                        if c.write_all(&vec![7u8; n as usize]).await.is_err()
                            || c.flush().await.is_err()
                        {
                            break;
                        }
                        sent += n;
                        if sent >= send {
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        }
                    }
                    o.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        (addr, open)
    }

    /// Wait until `open` reaches 0, up to 5 s.
    async fn all_closed(open: &std::sync::atomic::AtomicUsize) -> bool {
        for _ in 0..250 {
            if open.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        false
    }

    #[tokio::test]
    async fn a_dropped_parallel_download_stops_and_leaves_no_file() {
        // Found in an end-to-end test: a pull that timed out dropped the
        // download, but its spawned workers kept fetching 2 GB into a
        // partial file nothing removed.
        let (addr, open) = trickle_server(8 << 20, 64 << 10).await;
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("x.erofs");
        let url = format!("http://{addr}/erofs/x.erofs");
        let r = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            parallel_download(&url, &dst, 4),
        )
        .await;
        assert!(r.is_err(), "the download should still be running");
        assert!(all_closed(&open).await, "workers still downloading");
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(left.is_empty(), "left behind: {left:?}");
    }

    #[tokio::test]
    async fn a_dropped_small_download_leaves_no_file() {
        // Under 1 MB the download is one request; it wrote straight to the
        // final name, so a cancelled one passed for a complete image.
        let (addr, open) = trickle_server(500_000, 10_000).await;
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("x.erofs");
        let url = format!("http://{addr}/erofs/x.erofs");
        let r = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            parallel_download(&url, &dst, 4),
        )
        .await;
        assert!(r.is_err());
        assert!(all_closed(&open).await);
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(left.is_empty(), "left behind: {left:?}");
    }

    fn dir() -> std::path::PathBuf {
        std::path::PathBuf::from("/var/lib/containersnap/overlay/erofs")
    }

    #[test]
    fn safe_erofs_path_accepts_legitimate_names() {
        // Our sanitization replaces ':' and '/' with '_', so a real
        // chain like sha256:abc... becomes sha256_abc.erofs.
        assert!(safe_erofs_path(&dir(), "sha256_abc123def.erofs").is_some());
        assert!(safe_erofs_path(
            &dir(),
            "sha256_bcd09ff665454745a6d9c24e8a5165f9afdb9bf863287a94cc45b5cfa8601b3c.erofs"
        )
        .is_some());
    }

    #[test]
    fn safe_erofs_path_rejects_path_traversal() {
        // The bug: PathBuf::join with an absolute path RESETS the path.
        // Without validation, "../../../etc/passwd" or "/etc/passwd"
        // would let a remote client read arbitrary files via /erofs/*.
        assert!(safe_erofs_path(&dir(), "../etc/passwd").is_none());
        assert!(safe_erofs_path(&dir(), "../../../etc/passwd").is_none());
        assert!(safe_erofs_path(&dir(), "/etc/passwd").is_none());
        assert!(safe_erofs_path(&dir(), "/etc/passwd.erofs").is_none());
        assert!(safe_erofs_path(&dir(), "..").is_none());
        assert!(safe_erofs_path(&dir(), ".").is_none());
        assert!(safe_erofs_path(&dir(), "..\\windows.erofs").is_none());
        assert!(safe_erofs_path(&dir(), "foo/bar.erofs").is_none());
    }

    #[test]
    fn safe_erofs_path_rejects_non_erofs_extensions() {
        assert!(safe_erofs_path(&dir(), "sha256_abc.tar").is_none());
        assert!(safe_erofs_path(&dir(), "sha256_abc.erofs.bak").is_none());
        assert!(safe_erofs_path(&dir(), "sha256_abc").is_none());
        assert!(safe_erofs_path(&dir(), ".erofs").is_none()); // empty stem
    }

    #[test]
    fn safe_erofs_path_rejects_special_characters_in_stem() {
        assert!(safe_erofs_path(&dir(), "sha256-abc.erofs").is_none()); // hyphen
        assert!(safe_erofs_path(&dir(), "sha256 abc.erofs").is_none()); // space
        assert!(safe_erofs_path(&dir(), "sha256;abc.erofs").is_none()); // semicolon
        assert!(safe_erofs_path(&dir(), "sha256:abc.erofs").is_none()); // colon (sanitization should have replaced it)
        assert!(safe_erofs_path(&dir(), "sha256.abc.erofs").is_none()); // dot in stem
    }

    #[test]
    fn safe_imageinfo_path_maps_and_validates() {
        assert_eq!(
            safe_imageinfo_path(&dir(), "sha256_abc.json").unwrap(),
            dir().join("sha256_abc.imageinfo.json")
        );
        assert!(safe_imageinfo_path(&dir(), "../x.json").is_none());
        assert!(safe_imageinfo_path(&dir(), "sha256:abc.json").is_none());
        assert!(safe_imageinfo_path(&dir(), "sha256_abc.erofs").is_none());
        assert!(safe_imageinfo_path(&dir(), ".json").is_none());
    }

    #[test]
    fn safe_erofs_path_returns_join_when_valid() {
        let p = safe_erofs_path(&dir(), "sha256_abc.erofs").unwrap();
        assert_eq!(
            p,
            std::path::PathBuf::from("/var/lib/containersnap/overlay/erofs/sha256_abc.erofs")
        );
    }

    // ---- BitTorrent peer wire protocol tests ----

    #[test]
    fn test_full_bitfield_all_set() {
        // 8 pieces → 1 byte, all bits set.
        assert_eq!(full_bitfield(8), vec![0xFF]);
        // 9 pieces → 2 bytes: 0xFF 0x80.
        assert_eq!(full_bitfield(9), vec![0xFF, 0x80]);
        // 0 pieces → empty.
        assert_eq!(full_bitfield(0), Vec::<u8>::new());
    }

    #[test]
    fn test_parse_bitfield_round_trip() {
        for n in [1u32, 7, 8, 9, 16, 25] {
            let bits = full_bitfield(n);
            let parsed = parse_bitfield(&bits, n);
            assert_eq!(parsed.len(), n as usize);
            assert!(
                parsed.iter().all(|&b| b),
                "all bits should be set for n={}",
                n
            );
        }
    }

    #[tokio::test]
    async fn test_bt_handshake_round_trip() {
        let (mut client, mut server) = tokio::io::duplex(256);
        let info_hash = [0xABu8; 20];
        let peer_id = [0x01u8; 20];
        bt_send_handshake(&mut client, &info_hash, &peer_id)
            .await
            .unwrap();
        let (got_hash, got_pid) = bt_recv_handshake(&mut server).await.unwrap();
        assert_eq!(got_hash, info_hash);
        assert_eq!(got_pid, peer_id);
    }

    /// Regression: the handshake layout must follow BEP-0003 for whatever
    /// BT_PROTO is. Offsets were once hardcoded for a 13-byte identifier, so
    /// a longer one overlapped the reserved bytes while round trips still passed.
    #[tokio::test]
    async fn test_bt_handshake_wire_layout() {
        let (mut client, mut server) = tokio::io::duplex(256);
        let info_hash = [0xABu8; 20];
        let peer_id = [0x01u8; 20];
        bt_send_handshake(&mut client, &info_hash, &peer_id)
            .await
            .unwrap();
        drop(client);
        let mut wire = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut server, &mut wire)
            .await
            .unwrap();
        let p = BT_PROTO.len();
        assert_eq!(wire.len(), 49 + p);
        assert_eq!(wire[0] as usize, p);
        assert_eq!(&wire[1..1 + p], BT_PROTO);
        assert_eq!(&wire[1 + p..9 + p], &[0u8; 8]);
        assert_eq!(&wire[9 + p..29 + p], &info_hash);
        assert_eq!(&wire[29 + p..49 + p], &peer_id);
    }

    #[tokio::test]
    async fn test_bt_msg_round_trip() {
        let (mut writer, mut reader) = tokio::io::duplex(512);
        // keep-alive (zero-length frame, no id byte)
        writer.write_all(&0u32.to_be_bytes()).await.unwrap();
        let (id, payload) = bt_recv_msg(&mut reader).await.unwrap();
        assert_eq!(id, BT_KEEPALIVE);
        assert!(payload.is_empty());
        // regular message, no payload
        bt_send_msg(&mut writer, BT_UNCHOKE, &[]).await.unwrap();
        let (id, payload) = bt_recv_msg(&mut reader).await.unwrap();
        assert_eq!(id, BT_UNCHOKE);
        assert!(payload.is_empty());
        // message with payload
        let data = b"hello world";
        bt_send_msg(&mut writer, BT_PIECE_MSG, data).await.unwrap();
        let (id, payload) = bt_recv_msg(&mut reader).await.unwrap();
        assert_eq!(id, BT_PIECE_MSG);
        assert_eq!(payload, data);
    }

    #[test]
    fn test_piece_info_build_and_verify() {
        use std::io::Write;
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        // 3 full pieces + 1 partial (half a piece).
        let piece_size = BT_PIECE_SIZE as usize;
        let data: Vec<u8> = (0..piece_size * 3 + piece_size / 2)
            .map(|i| (i % 251) as u8)
            .collect();
        tmp.write_all(&data).unwrap();
        tmp.flush().unwrap();
        let pi = BtPieceInfo::build("sha256:test", tmp.path()).unwrap();
        assert_eq!(pi.piece_count, 4);
        assert_eq!(pi.file_size, data.len() as u64);
        for i in 0..4u32 {
            let start = i as usize * piece_size;
            let end = (start + piece_size).min(data.len());
            assert!(pi.verify_piece(i, &data[start..end]), "piece {} failed", i);
        }
        // Corrupted data must fail verification.
        let mut bad = data[..piece_size].to_vec();
        bad[0] ^= 0xFF;
        assert!(!pi.verify_piece(0, &bad));
    }

    #[tokio::test]
    async fn test_bt_seeder_downloader_loopback() {
        use std::io::Write;

        // A test payload standing in for an erofs image.
        let piece_size = BT_PIECE_SIZE as usize;
        let file_data: Vec<u8> = (0..piece_size * 3 + 100)
            .map(|i| (i * 7 % 256) as u8)
            .collect();
        let mut src = tempfile::NamedTempFile::new().unwrap();
        src.write_all(&file_data).unwrap();
        src.flush().unwrap();

        let piece_info = Arc::new(BtPieceInfo::build("sha256:loopback_test", src.path()).unwrap());

        // Seeder: listen on an OS-assigned port and serve one connection.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = listener.local_addr().unwrap();
        let seeder_pi = piece_info.clone();
        let src_path = src.path().to_path_buf();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let info_hash = seeder_pi.info_hash();
            let pid = BtPieceInfo::peer_id("127.0.0.1".parse().unwrap());
            let (mut reader, mut writer) = tokio::io::split(stream);
            let (their_hash, _) = bt_recv_handshake(&mut reader).await.unwrap();
            assert_eq!(their_hash, info_hash);
            bt_send_handshake(&mut writer, &info_hash, &pid)
                .await
                .unwrap();
            bt_send_msg(&mut writer, BT_UNCHOKE, &[]).await.unwrap();
            bt_send_msg(
                &mut writer,
                BT_BITFIELD,
                &full_bitfield(seeder_pi.piece_count),
            )
            .await
            .unwrap();
            writer.flush().await.unwrap();
            loop {
                let (msg_id, payload) = bt_recv_msg(&mut reader).await.unwrap();
                if msg_id == BT_NOT_INTERESTED || msg_id == BT_KEEPALIVE {
                    break;
                }
                if msg_id != BT_REQUEST {
                    continue;
                }
                if payload.len() < 12 {
                    break;
                }
                let piece_idx = u32::from_be_bytes(payload[0..4].try_into().unwrap());
                let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let length = u32::from_be_bytes(payload[8..12].try_into().unwrap());
                let offset = piece_idx as u64 * seeder_pi.piece_size as u64 + begin as u64;
                let data = {
                    use std::io::{Read, Seek, SeekFrom};
                    let mut f = std::fs::File::open(&src_path).unwrap();
                    f.seek(SeekFrom::Start(offset)).unwrap();
                    let mut buf = vec![0u8; length as usize];
                    f.read_exact(&mut buf).unwrap();
                    buf
                };
                let mut p = Vec::with_capacity(8 + data.len());
                p.extend_from_slice(&piece_idx.to_be_bytes());
                p.extend_from_slice(&begin.to_be_bytes());
                p.extend_from_slice(&data);
                bt_send_msg(&mut writer, BT_PIECE_MSG, &p).await.unwrap();
                writer.flush().await.unwrap();
            }
        });

        // Downloader side: pull the full range from the loopback seeder.
        let dst = tempfile::NamedTempFile::new().unwrap();
        let tmp = dst.path().with_extension("erofs.bt");
        {
            let f = tokio::fs::File::create(&tmp).await.unwrap();
            f.set_len(piece_info.file_size).await.unwrap();
        }
        let pi_arc = piece_info.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let seeder_sock = seeder_addr;
        let pi2 = pi_arc.clone();
        tokio::spawn(async move {
            bt_peer_download_range(
                seeder_sock,
                pi2,
                0..pi_arc.piece_count,
                tx,
                "127.0.0.1".parse().unwrap(),
            )
            .await
            .unwrap();
        });

        let mut completed = 0u32;
        while let Some((idx, data)) = rx.recv().await {
            let offset = idx as u64 * piece_info.piece_size as u64;
            let t = tmp.clone();
            tokio::task::spawn_blocking(move || {
                use std::io::{Seek, SeekFrom, Write};
                let mut f = std::fs::OpenOptions::new().write(true).open(&t).unwrap();
                f.seek(SeekFrom::Start(offset)).unwrap();
                f.write_all(&data).unwrap();
            })
            .await
            .unwrap();
            completed += 1;
        }
        assert_eq!(completed, piece_info.piece_count);

        // Downloaded file must byte-match the source.
        let got = tokio::fs::read(&tmp).await.unwrap();
        assert_eq!(got, file_data);
        let _ = std::fs::remove_file(&tmp);
    }

    // ---- Multi-peer bt_download coordinator tests ----
    //
    // These exercise the puller coordinator: piece-range splitting across N
    // peers, the mpsc write-back that assembles pieces from multiple sources
    // into one file, and incomplete-download cleanup when a peer dies. They
    // mirror production's uniform-port model (every node runs the same
    // --bt-port, distinct IPs) by binding seeders to distinct 127.0.0.x
    // loopback addresses sharing one port — hence Linux-only (127.0.0.0/8 is
    // all loopback on Linux; macOS needs explicit `ifconfig` aliases).

    /// Test-only BT seeder. Serves `src_path`'s pieces to any connecting peer.
    /// `fail_after`: if `Some(k)`, the seeder drops the connection after
    /// serving `k` piece requests, simulating a peer dying mid-transfer.
    #[cfg(target_os = "linux")]
    async fn serve_test_peer(
        stream: tokio::net::TcpStream,
        pi: Arc<BtPieceInfo>,
        src_path: std::path::PathBuf,
        fail_after: Option<usize>,
    ) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let info_hash = pi.info_hash();
        let seeder_id = BtPieceInfo::peer_id("127.0.0.1".parse().unwrap());
        let (mut reader, mut writer) = tokio::io::split(stream);
        let (their_hash, _) = bt_recv_handshake(&mut reader).await?;
        if their_hash != info_hash {
            anyhow::bail!("bt test seeder: info_hash mismatch");
        }
        bt_send_handshake(&mut writer, &info_hash, &seeder_id).await?;
        bt_send_msg(&mut writer, BT_UNCHOKE, &[]).await?;
        bt_send_msg(&mut writer, BT_BITFIELD, &full_bitfield(pi.piece_count)).await?;
        writer.flush().await?;

        let mut served = 0usize;
        loop {
            let (msg_id, payload) = bt_recv_msg(&mut reader).await?;
            if msg_id == BT_NOT_INTERESTED {
                break;
            }
            if msg_id != BT_REQUEST {
                continue;
            }
            if payload.len() < 12 {
                break;
            }
            if let Some(k) = fail_after {
                if served >= k {
                    // Simulate a peer dying: drop the connection.
                    return Ok(());
                }
            }
            let piece_idx = u32::from_be_bytes(payload[0..4].try_into().unwrap());
            let begin = u32::from_be_bytes(payload[4..8].try_into().unwrap());
            let length = u32::from_be_bytes(payload[8..12].try_into().unwrap());
            let offset = piece_idx as u64 * pi.piece_size as u64 + begin as u64;
            let data = {
                use std::io::{Read, Seek, SeekFrom};
                let mut f = std::fs::File::open(&src_path).unwrap();
                f.seek(SeekFrom::Start(offset)).unwrap();
                let mut buf = vec![0u8; length as usize];
                f.read_exact(&mut buf).unwrap();
                buf
            };
            let mut p = Vec::with_capacity(8 + data.len());
            p.extend_from_slice(&piece_idx.to_be_bytes());
            p.extend_from_slice(&begin.to_be_bytes());
            p.extend_from_slice(&data);
            bt_send_msg(&mut writer, BT_PIECE_MSG, &p).await?;
            writer.flush().await?;
            served += 1;
        }
        Ok(())
    }

    /// Spawn a seeder on `addr` (accepts connections in a loop). Returns once
    /// the listener is bound so the caller can safely connect.
    #[cfg(target_os = "linux")]
    async fn spawn_seeder_on(
        addr: std::net::SocketAddr,
        pi: Arc<BtPieceInfo>,
        src_path: std::path::PathBuf,
        fail_after: Option<usize>,
    ) {
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                let pi = pi.clone();
                let sp = src_path.clone();
                tokio::spawn(async move {
                    let _ = serve_test_peer(stream, pi, sp, fail_after).await;
                });
            }
        });
    }

    /// Pick a port that's free across the 127.0.0.x aliases we'll use.
    #[cfg(target_os = "linux")]
    async fn pick_shared_port() -> u16 {
        // Bind :0 on 127.0.0.1 to let the OS choose a free port, then drop
        // the probe. On single-tenant loopback the same port is free on the
        // sibling 127.0.0.x addresses we bind next.
        let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        port
    }

    #[cfg(target_os = "linux")]
    fn peer(ip: &str) -> crate::discovery::PeerInfo {
        crate::discovery::PeerInfo {
            addr: ip.parse().unwrap(),
            port: 0,
            load: 0,
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_bt_download_three_peers_assembles_file() {
        use std::io::Write;

        // 7 pieces (6 full + 1 partial) so 3-way splitting is non-trivial:
        // ceil(7/3)=3 → peer0: 0..3, peer1: 3..6, peer2: 6..7.
        let piece_size = BT_PIECE_SIZE as usize;
        let file_data: Vec<u8> = (0..piece_size * 6 + 4096)
            .map(|i| (i * 31 + 7) as u8)
            .collect();
        let mut src = tempfile::NamedTempFile::new().unwrap();
        src.write_all(&file_data).unwrap();
        src.flush().unwrap();
        let src_path = src.path().to_path_buf();

        let pi = BtPieceInfo::build("sha256:multipeer", &src_path).unwrap();
        assert_eq!(pi.piece_count, 7);

        let bt_port = pick_shared_port().await;
        let pi_arc = Arc::new(pi.clone());
        // Three seeders, each holding the full file, on distinct loopback IPs.
        for ip in ["127.0.0.2", "127.0.0.3", "127.0.0.4"] {
            let addr = std::net::SocketAddr::new(ip.parse().unwrap(), bt_port);
            spawn_seeder_on(addr, pi_arc.clone(), src_path.clone(), None).await;
        }

        let peers = [peer("127.0.0.2"), peer("127.0.0.3"), peer("127.0.0.4")];
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("out.erofs");
        let tmp = dst.with_extension("erofs.bt");

        let result = bt_download(&pi, &peers, bt_port, "127.0.0.1".parse().unwrap(), &dst)
            .await
            .expect("multi-peer bt_download should succeed");

        assert_eq!(result.size, file_data.len() as u64);
        // Final file is assembled and byte-exact.
        let got = tokio::fs::read(&dst).await.unwrap();
        assert_eq!(got, file_data);
        // Temp scratch file was renamed away, not left behind.
        assert!(
            !tmp.exists(),
            "temp .erofs.bt should not remain after success"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_bt_download_peer_death_errors_and_cleans_up() {
        use std::io::Write;

        let piece_size = BT_PIECE_SIZE as usize;
        let file_data: Vec<u8> = (0..piece_size * 6 + 4096)
            .map(|i| (i * 17 + 3) as u8)
            .collect();
        let mut src = tempfile::NamedTempFile::new().unwrap();
        src.write_all(&file_data).unwrap();
        src.flush().unwrap();
        let src_path = src.path().to_path_buf();

        let pi = BtPieceInfo::build("sha256:deadpeer", &src_path).unwrap();
        assert_eq!(pi.piece_count, 7);

        let bt_port = pick_shared_port().await;
        let pi_arc = Arc::new(pi.clone());
        // Middle peer dies after serving one request; its range (pieces 3..6)
        // never completes, so the whole download must fail.
        spawn_seeder_on(
            std::net::SocketAddr::new("127.0.0.2".parse().unwrap(), bt_port),
            pi_arc.clone(),
            src_path.clone(),
            None,
        )
        .await;
        spawn_seeder_on(
            std::net::SocketAddr::new("127.0.0.3".parse().unwrap(), bt_port),
            pi_arc.clone(),
            src_path.clone(),
            Some(1), // dies after 1 piece request
        )
        .await;
        spawn_seeder_on(
            std::net::SocketAddr::new("127.0.0.4".parse().unwrap(), bt_port),
            pi_arc.clone(),
            src_path.clone(),
            None,
        )
        .await;

        let peers = [peer("127.0.0.2"), peer("127.0.0.3"), peer("127.0.0.4")];
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("out.erofs");
        let tmp = dst.with_extension("erofs.bt");

        let result = bt_download(&pi, &peers, bt_port, "127.0.0.1".parse().unwrap(), &dst).await;

        assert!(result.is_err(), "download with a dead peer must fail");
        // Neither the partial scratch file nor a bogus final file survives.
        assert!(
            !tmp.exists(),
            "partial .erofs.bt must be cleaned up on failure"
        );
        assert!(!dst.exists(), "no final file should exist on failure");
    }
}
