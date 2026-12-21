//! The replication subset of the Postgres wire protocol, over any stream.
//!
//! Frames are decoded by hand: `postgres-protocol` cannot decode
//! `CopyBothResponse`. The server end is not trusted, so every
//! read is bounds-checked and frame sizes are capped.
//!
//! Without the `runtime` feature, reads have no idle timeout: the caller
//! bounds the connection.

use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use pgwal::Lsn;
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::Error;

/// Largest frame accepted. XLogData carries at most 128 kB of WAL.
const MAX_FRAME: usize = 16 << 20;

/// Microseconds from the Unix epoch to the Postgres epoch (2000-01-01).
const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

/// SQLSTATE `duplicate_object`.
const DUPLICATE_OBJECT: &str = "42710";

/// SQLSTATE `undefined_object`.
const UNDEFINED_OBJECT: &str = "42704";

/// SQLSTATE `undefined_file`, as of a removed segment or history file.
pub(crate) const UNDEFINED_FILE: &str = "58P01";

/// SQLSTATEs of a START_REPLICATION whose WAL is gone: an invalidated slot
/// (`object_not_in_prerequisite_state`), a removed segment.
const WAL_GONE: [&str; 2] = ["55000", UNDEFINED_FILE];

/// `WAIT false`: the WAL comes from the stream of the slot, not from the
/// `archive_command` of the server.
const BASE_BACKUP: &str = "BASE_BACKUP (LABEL 'pgwal', CHECKPOINT 'fast', WAIT false, \
                           MANIFEST 'yes', TABLESPACE_MAP true)";

// Authentication request codes of the `R` message.
const AUTH_OK: i32 = 0;
const AUTH_SASL: i32 = 10;
const AUTH_SASL_CONTINUE: i32 = 11;
const AUTH_SASL_FINAL: i32 = 12;

/// How to reach a server, as a role with `REPLICATION`.
#[derive(Clone)]
pub struct ConnConfig {
    pub user: String,
    /// For SCRAM-SHA-256. `None` when the server trusts `user`.
    pub password: Option<String>,
    /// The name `synchronous_standby_names` matches.
    pub application_name: String,
    /// Longest silence accepted from the server. An idle walsender sends a
    /// keepalive after half of its `wal_sender_timeout` (60 s by default), so
    /// this must be longer than that half.
    pub idle_timeout: Duration,
}

impl std::fmt::Debug for ConnConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnConfig")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("application_name", &self.application_name)
            .field("idle_timeout", &self.idle_timeout)
            .finish()
    }
}

/// One row of a result set, with `None` for NULL.
type Row = Vec<Option<String>>;

#[derive(Debug)]
pub struct SystemInfo {
    pub system_id: u64,
    pub timeline: u32,
    /// The flush position.
    pub xlogpos: Lsn,
}

/// `wal_end` is the flush position of the server in XLogData, and the end
/// of what it has sent in a keepalive.
#[derive(Debug, PartialEq, Eq)]
pub enum CopyMessage {
    XLogData {
        start: Lsn,
        wal_end: Lsn,
        data: Bytes,
    },
    /// Without a status in reply, the server ends the stream after `wal_sender_timeout`.
    Keepalive { wal_end: Lsn, reply_requested: bool },
}

#[derive(Debug)]
pub struct BackupStart {
    pub start: Lsn,
    pub timeline: u32,
    /// `(oid, location)` of each tablespace outside the data directory.
    pub tablespaces: Vec<(u32, String)>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BackupMessage {
    /// A tar file starts: `base.tar` for the data directory, `<oid>.tar` for
    /// a tablespace.
    Archive { name: String },
    /// The backup manifest starts.
    Manifest,
    /// The next bytes of the file that started last.
    Data(Bytes),
}

pub struct Conn<S> {
    stream: S,
    buf: BytesMut,
    /// Longest wait for the next bytes from the server.
    idle_timeout: Duration,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Conn<S> {
    /// Opens a physical replication connection. Without `password`, the
    /// backend must trust `user`. With it, the backend can ask for
    /// SCRAM-SHA-256.
    pub async fn connect(stream: S, cfg: &ConnConfig) -> Result<Self, Error> {
        Self::connect_with(stream, cfg, &[]).await
    }

    /// [`Conn::connect`] with `params` in the startup message, for a proxy
    /// in front of the server. Postgres refuses a name that it does not
    /// know.
    pub async fn connect_with(
        stream: S,
        cfg: &ConnConfig,
        params: &[(&str, &str)],
    ) -> Result<Self, Error> {
        let mut conn = Conn {
            stream,
            buf: BytesMut::with_capacity(256 * 1024),
            idle_timeout: cfg.idle_timeout,
        };
        let mut out = BytesMut::new();
        frontend::startup_message(
            [
                ("user", cfg.user.as_str()),
                ("replication", "true"),
                ("application_name", cfg.application_name.as_str()),
            ]
            .into_iter()
            .chain(params.iter().copied()),
            &mut out,
        )?;
        conn.stream.write_all(&out).await?;

        let mut scram = None;
        loop {
            let (tag, mut body) = conn.read_frame().await?;
            match tag {
                b'R' => match take_i32(&mut body)? {
                    AUTH_OK => {}
                    AUTH_SASL => {
                        let Some(password) = &cfg.password else {
                            return Err(protocol("backend asked for a password; none given"));
                        };
                        if !body[..]
                            .split(|b| *b == 0)
                            .any(|m| m == SCRAM_SHA_256.as_bytes())
                        {
                            return Err(protocol("backend does not offer SCRAM-SHA-256"));
                        }
                        let client =
                            ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());
                        let mut out = BytesMut::new();
                        frontend::sasl_initial_response(SCRAM_SHA_256, client.message(), &mut out)?;
                        conn.stream.write_all(&out).await?;
                        scram = Some(client);
                    }
                    AUTH_SASL_CONTINUE => {
                        let client = scram
                            .as_mut()
                            .ok_or_else(|| protocol("SASL continue before SASL start"))?;
                        client.update(&body)?;
                        let mut out = BytesMut::new();
                        frontend::sasl_response(client.message(), &mut out)?;
                        conn.stream.write_all(&out).await?;
                    }
                    AUTH_SASL_FINAL => scram
                        .as_mut()
                        .ok_or_else(|| protocol("SASL final before SASL start"))?
                        .finish(&body)?,
                    code => {
                        return Err(protocol(format!(
                            "backend asked for authentication method {code}; only trust and SCRAM-SHA-256 work"
                        )));
                    }
                },
                b'E' => return Err(db_error(body)),
                b'Z' => return Ok(conn),
                _ => {}
            }
        }
    }

    pub async fn identify_system(&mut self) -> Result<SystemInfo, Error> {
        const DURING: &str = "IDENTIFY_SYSTEM";
        let row = self.single_row(DURING).await?;
        Ok(SystemInfo {
            system_id: col(&row, 0, DURING)?
                .parse()
                .map_err(|_| protocol("IDENTIFY_SYSTEM: bad system id"))?,
            timeline: col(&row, 1, DURING)?
                .parse()
                .map_err(|_| protocol("IDENTIFY_SYSTEM: bad timeline"))?,
            xlogpos: col(&row, 2, DURING)?
                .parse()
                .map_err(|e| protocol(format!("{e}")))?,
        })
    }

    pub async fn wal_segment_size(&mut self) -> Result<u64, Error> {
        const DURING: &str = "SHOW wal_segment_size";
        let row = self.single_row(DURING).await?;
        parse_segment_size(col(&row, 0, DURING)?)
    }

    /// Creates the slot with its WAL reserved, unless it already exists.
    pub async fn ensure_physical_slot(&mut self, slot: &str) -> Result<(), Error> {
        check_slot(slot)?;
        let sql = format!("CREATE_REPLICATION_SLOT {slot} PHYSICAL RESERVE_WAL");
        match self.simple_query(&sql).await {
            Err(Error::Db { code, .. }) if code == DUPLICATE_OBJECT => Ok(()),
            other => other.map(drop),
        }
    }

    /// Drops the slot, if it exists.
    pub async fn drop_slot(&mut self, slot: &str) -> Result<(), Error> {
        check_slot(slot)?;
        match self
            .simple_query(&format!("DROP_REPLICATION_SLOT {slot}"))
            .await
        {
            Err(Error::Db { code, .. }) if code == UNDEFINED_OBJECT => Ok(()),
            other => other.map(drop),
        }
    }

    /// `None` if the slot is missing or holds no WAL.
    pub async fn slot_restart_lsn(&mut self, slot: &str) -> Result<Option<Lsn>, Error> {
        check_slot(slot)?;
        let row = self
            .single_row(&format!("READ_REPLICATION_SLOT {slot}"))
            .await?;
        row.get(1)
            .and_then(Option::as_deref)
            .map(|s| s.parse().map_err(|e| protocol(format!("{e}"))))
            .transpose()
    }

    /// The content of the history file of `timeline`.
    pub async fn timeline_history(&mut self, timeline: u32) -> Result<String, Error> {
        let sql = format!("TIMELINE_HISTORY {timeline}");
        let row = self.single_row(&sql).await?;
        Ok(col(&row, 1, &sql)?.to_owned())
    }

    /// The errors of missing WAL come back as [`Error::WalGone`].
    pub async fn start_replication(
        &mut self,
        slot: &str,
        start: Lsn,
        timeline: u32,
    ) -> Result<(), Error> {
        check_slot(slot)?;
        self.send_query(&format!(
            "START_REPLICATION SLOT {slot} PHYSICAL {start} TIMELINE {timeline}"
        ))
        .await?;
        self.result_sets("START_REPLICATION", b'W')
            .await
            .map(drop)
            .map_err(|e| wal_gone(e, start))
    }

    /// Reads up to ReadyForQuery, as after an error in the stream. The
    /// connection then takes another command.
    pub async fn ready(&mut self) -> Result<(), Error> {
        self.result_sets("ready", b'Z').await.map(drop)
    }

    /// The next message of the replication stream, or `None` once the server
    /// ends it.
    pub async fn next_message(&mut self) -> Result<Option<CopyMessage>, Error> {
        loop {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'd' => return parse_copy_data(body).map(Some),
                // The end of an old timeline is CopyDone. A walsender that
                // shuts down sends CommandComplete.
                b'c' | b'C' => return Ok(None),
                b'E' => return Err(db_error(body)),
                b'N' => {}
                other => return Err(unexpected(other, "replication")),
            }
        }
    }

    pub fn into_inner(self) -> S {
        self.stream
    }

    /// The read buffer holds a whole message: the next read does not wait.
    pub fn has_buffered_frame(&self) -> bool {
        matches!(frame_size(&self.buf), Ok(Some(size)) if self.buf.len() >= size)
    }

    /// Reports the written and flushed positions at `now`. The caller gives
    /// the time: `SystemTime::now()` panics on wasm32.
    pub async fn send_status(
        &mut self,
        written: Lsn,
        flushed: Lsn,
        now: SystemTime,
    ) -> Result<(), Error> {
        self.status(written, flushed, now, false).await
    }

    /// Sends a status that the server answers at once with a keepalive
    /// that holds its position.
    pub async fn ask_position(
        &mut self,
        written: Lsn,
        flushed: Lsn,
        now: SystemTime,
    ) -> Result<(), Error> {
        self.status(written, flushed, now, true).await
    }

    async fn status(
        &mut self,
        written: Lsn,
        flushed: Lsn,
        now: SystemTime,
        reply_requested: bool,
    ) -> Result<(), Error> {
        let now = now
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros() as i64 - PG_EPOCH_OFFSET_MICROS);
        self.stream
            .write_all(&status_update(written, flushed, now, reply_requested))
            .await?;
        Ok(())
    }

    pub async fn send_copy_done(&mut self) -> Result<(), Error> {
        let mut out = BytesMut::new();
        frontend::copy_done(&mut out);
        self.stream.write_all(&out).await?;
        Ok(())
    }

    /// Starts a base backup without WAL, after a fast checkpoint. Read the
    /// files with [`Conn::next_backup_message`], then the end with
    /// [`Conn::finish_base_backup`].
    pub async fn start_base_backup(&mut self) -> Result<BackupStart, Error> {
        self.send_query(BASE_BACKUP).await?;
        let sets = self.result_sets("BASE_BACKUP", b'H').await?;
        let [begin, spaces] = &sets[..] else {
            return Err(protocol(format!(
                "BASE_BACKUP: {} result sets before the copy, not 2",
                sets.len()
            )));
        };
        let (start, timeline) = position(begin)?;
        // The data directory is the row without an oid.
        let mut tablespaces = Vec::new();
        for row in spaces {
            let (Some(Some(oid)), Some(Some(location))) = (row.first(), row.get(1)) else {
                continue;
            };
            if location.contains('\n') {
                return Err(protocol("BASE_BACKUP: tablespace location with a newline"));
            }
            let oid = oid
                .parse()
                .map_err(|_| protocol("BASE_BACKUP: bad tablespace oid"))?;
            tablespaces.push((oid, location.clone()));
        }
        Ok(BackupStart {
            start,
            timeline,
            tablespaces,
        })
    }

    /// The next message of a base backup, or `None` at the end of the copy.
    pub async fn next_backup_message(&mut self) -> Result<Option<BackupMessage>, Error> {
        loop {
            let (tag, mut body) = self.read_frame().await?;
            match tag {
                b'd' => match take_u8(&mut body)? {
                    b'n' => return archive_name(&mut body).map(Some),
                    b'm' => return Ok(Some(BackupMessage::Manifest)),
                    b'd' => return Ok(Some(BackupMessage::Data(body.freeze()))),
                    b'p' => {}
                    other => return Err(unexpected(other, "BASE_BACKUP CopyData")),
                },
                b'c' => return Ok(None),
                b'E' => return Err(db_error(body)),
                b'N' => {}
                other => return Err(unexpected(other, "BASE_BACKUP copy")),
            }
        }
    }

    /// The end position and timeline of the backup.
    pub async fn finish_base_backup(&mut self) -> Result<(Lsn, u32), Error> {
        let sets = self.result_sets("BASE_BACKUP end", b'Z').await?;
        match &sets[..] {
            [end] => position(end),
            _ => Err(protocol(format!(
                "BASE_BACKUP: {} result sets after the copy, not 1",
                sets.len()
            ))),
        }
    }

    async fn single_row(&mut self, sql: &str) -> Result<Row, Error> {
        let mut rows = self.simple_query(sql).await?;
        if rows.len() != 1 {
            return Err(protocol(format!(
                "{sql}: expected one row, got {}",
                rows.len()
            )));
        }
        Ok(rows.remove(0))
    }

    async fn simple_query(&mut self, sql: &str) -> Result<Vec<Row>, Error> {
        self.send_query(sql).await?;
        Ok(self.result_sets(sql, b'Z').await?.concat())
    }

    /// Reads result sets up to the message `end`. An error ends at
    /// ReadyForQuery, after which the connection takes another command.
    async fn result_sets(&mut self, during: &str, end: u8) -> Result<Vec<Vec<Row>>, Error> {
        let mut sets: Vec<Vec<Row>> = Vec::new();
        let mut err = None;
        loop {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'T' => sets.push(Vec::new()),
                b'D' => sets
                    .last_mut()
                    .ok_or_else(|| protocol(format!("{during}: DataRow before RowDescription")))?
                    .push(data_row(body)?),
                b'E' => err = Some(db_error(body)),
                b'Z' if err.is_some() => return Err(err.expect("checked")),
                tag if tag == end => return Ok(sets),
                b'C' | b'N' | b'S' => {}
                other => return Err(unexpected(other, during)),
            }
        }
    }

    async fn send_query(&mut self, sql: &str) -> Result<(), Error> {
        let mut out = BytesMut::new();
        frontend::query(sql, &mut out)?;
        self.stream.write_all(&out).await?;
        Ok(())
    }

    async fn read_frame(&mut self) -> Result<(u8, BytesMut), Error> {
        loop {
            if let Some(size) = frame_size(&self.buf)? {
                if self.buf.len() >= size {
                    let mut frame = self.buf.split_to(size);
                    let tag = frame[0];
                    frame.advance(5);
                    return Ok((tag, frame));
                }
                self.buf.reserve(size - self.buf.len());
            }
            #[cfg(feature = "runtime")]
            let read =
                tokio::time::timeout(self.idle_timeout, self.stream.read_buf(&mut self.buf)).await;
            #[cfg(not(feature = "runtime"))]
            let read = Ok::<_, ()>(self.stream.read_buf(&mut self.buf).await);
            match read {
                Ok(Ok(0)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "server closed the connection",
                    )
                    .into());
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("no message from the server for {:?}", self.idle_timeout),
                    )
                    .into());
                }
            }
        }
    }
}

/// Parses `SHOW wal_segment_size` output, such as `16MB`.
fn parse_segment_size(value: &str) -> Result<u64, Error> {
    let bad = || Error::Protocol(format!("bad wal_segment_size {value:?}"));
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (n, unit) = value.split_at(digits);
    let n: u64 = n.parse().map_err(|_| bad())?;
    let size = match unit {
        "" | "B" => n,
        "kB" => n << 10,
        "MB" => n << 20,
        "GB" => n << 30,
        _ => return Err(bad()),
    };
    if !size.is_power_of_two() || !(1 << 20..=1 << 30).contains(&size) {
        return Err(bad());
    }
    Ok(size)
}

/// `e`, or [`Error::WalGone`] from `requested` when the server says it no
/// longer has that WAL. The error comes before the copy for an invalidated
/// slot, and inside it for a removed segment.
pub fn wal_gone(e: Error, requested: Lsn) -> Error {
    match e {
        Error::Db { code, message } if WAL_GONE.contains(&code.as_str()) => {
            Error::WalGone { requested, message }
        }
        e => e,
    }
}

/// Postgres' own rule for slot names. A name goes into a command as it is.
pub(crate) fn check_slot(name: &str) -> Result<(), Error> {
    let valid = (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if !valid {
        return Err(Error::Config(format!(
            "invalid replication slot name {name:?}"
        )));
    }
    Ok(())
}

/// Column `i` of `row`, which must not be NULL.
fn col<'a>(row: &'a Row, i: usize, during: &str) -> Result<&'a str, Error> {
    row.get(i)
        .and_then(Option::as_deref)
        .ok_or_else(|| protocol(format!("{during}: no column {i}")))
}

/// The size of the frame, tag included, once its length field is buffered.
fn frame_size(buf: &[u8]) -> Result<Option<usize>, Error> {
    let Some(len) = buf.get(1..5) else {
        return Ok(None);
    };
    let len = u32::from_be_bytes(len.try_into().expect("slice of 4")) as usize;
    if !(4..=MAX_FRAME).contains(&len) {
        return Err(protocol(format!("frame length {len} out of bounds")));
    }
    Ok(Some(1 + len))
}

fn parse_copy_data(mut body: BytesMut) -> Result<CopyMessage, Error> {
    match take_u8(&mut body)? {
        b'w' => {
            let start = Lsn(take_u64(&mut body)?);
            let wal_end = Lsn(take_u64(&mut body)?);
            take_u64(&mut body)?; // send time
            Ok(CopyMessage::XLogData {
                start,
                wal_end,
                data: body.freeze(),
            })
        }
        b'k' => {
            let wal_end = Lsn(take_u64(&mut body)?);
            take_u64(&mut body)?; // send time
            Ok(CopyMessage::Keepalive {
                wal_end,
                reply_requested: take_u8(&mut body)? == 1,
            })
        }
        other => Err(unexpected(other, "CopyData")),
    }
}

/// A standby status update. The apply position is 0: this client never replays.
fn status_update(written: Lsn, flushed: Lsn, now_micros: i64, reply_requested: bool) -> BytesMut {
    let mut out = BytesMut::with_capacity(39);
    out.put_u8(b'd');
    out.put_u32(4 + 1 + 8 * 4 + 1);
    out.put_u8(b'r');
    out.put_u64(written.0);
    out.put_u64(flushed.0);
    out.put_u64(0);
    out.put_i64(now_micros);
    out.put_u8(reply_requested.into());
    out
}

fn data_row(mut body: BytesMut) -> Result<Row, Error> {
    let cols = take_i16(&mut body)?;
    (0..cols)
        .map(|_| {
            let len = take_i32(&mut body)?;
            if len < 0 {
                return Ok(None);
            }
            need(&body, len as usize)?;
            let value = body.split_to(len as usize);
            String::from_utf8(value.to_vec())
                .map(Some)
                .map_err(|_| protocol("DataRow: value is not UTF-8"))
        })
        .collect()
}

/// The detail of the server follows the message, in brackets.
fn db_error(mut body: BytesMut) -> Error {
    let (mut code, mut message) = (String::new(), String::new());
    let mut detail = None;
    while let Ok(field) = take_u8(&mut body)
        && field != 0
    {
        let Some(end) = body.iter().position(|&b| b == 0) else {
            break;
        };
        let value = String::from_utf8_lossy(&body.split_to(end)).into_owned();
        body.advance(1);
        match field {
            b'C' => code = value,
            b'M' => message = value,
            b'D' => detail = Some(value),
            _ => {}
        }
    }
    if let Some(detail) = detail {
        message = format!("{message} ({detail})");
    }
    Error::Db { code, message }
}

/// The `(LSN, timeline)` row that BASE_BACKUP sends at its start and end.
fn position(rows: &[Row]) -> Result<(Lsn, u32), Error> {
    let [row] = rows else {
        return Err(protocol("BASE_BACKUP: expected one position row"));
    };
    let (Some(Some(lsn)), Some(Some(timeline))) = (row.first(), row.get(1)) else {
        return Err(protocol("BASE_BACKUP: missing position column"));
    };
    Ok((
        lsn.parse().map_err(|e| protocol(format!("{e}")))?,
        timeline
            .parse()
            .map_err(|_| protocol("BASE_BACKUP: bad timeline"))?,
    ))
}

/// The name of a new archive goes into object keys: only `base.tar` and
/// `<oid>.tar` pass.
fn archive_name(body: &mut BytesMut) -> Result<BackupMessage, Error> {
    let end = body
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| protocol("BASE_BACKUP: unterminated archive name"))?;
    let name = String::from_utf8_lossy(&body.split_to(end)).into_owned();
    let oid = name.strip_suffix(".tar").unwrap_or_default();
    let tablespace = !oid.is_empty() && oid.bytes().all(|b| b.is_ascii_digit());
    if name != "base.tar" && !tablespace {
        return Err(protocol(format!("BASE_BACKUP: archive name {name:?}")));
    }
    Ok(BackupMessage::Archive { name })
}

fn need(body: &BytesMut, n: usize) -> Result<(), Error> {
    if body.len() < n {
        return Err(protocol("truncated message"));
    }
    Ok(())
}

fn take_u8(body: &mut BytesMut) -> Result<u8, Error> {
    need(body, 1)?;
    Ok(body.get_u8())
}

fn take_i16(body: &mut BytesMut) -> Result<i16, Error> {
    need(body, 2)?;
    Ok(body.get_i16())
}

fn take_i32(body: &mut BytesMut) -> Result<i32, Error> {
    need(body, 4)?;
    Ok(body.get_i32())
}

fn take_u64(body: &mut BytesMut) -> Result<u64, Error> {
    need(body, 8)?;
    Ok(body.get_u64())
}

fn protocol(msg: impl Into<String>) -> Error {
    Error::Protocol(msg.into())
}

fn unexpected(tag: u8, during: &str) -> Error {
    protocol(format!(
        "unexpected message {:?} during {during}",
        tag as char
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_names() {
        assert!(check_slot("pgwal_receiver").is_ok());
        assert!(check_slot("").is_err());
        assert!(check_slot("PgWal").is_err());
        assert!(check_slot("x; DROP").is_err());
    }

    #[test]
    fn segment_sizes() {
        assert_eq!(parse_segment_size("16MB").unwrap(), 16 << 20);
        assert_eq!(parse_segment_size("1GB").unwrap(), 1 << 30);
        assert!(parse_segment_size("24MB").is_err());
        assert!(parse_segment_size("16XB").is_err());
    }

    #[test]
    fn parses_xlogdata_and_keepalive() {
        let mut w = BytesMut::new();
        w.put_u8(b'w');
        w.put_u64(0x1_0000_0028);
        w.put_u64(0x1_0000_0100);
        w.put_u64(0);
        w.put_slice(b"wal");
        assert_eq!(
            parse_copy_data(w).unwrap(),
            CopyMessage::XLogData {
                start: Lsn(0x1_0000_0028),
                wal_end: Lsn(0x1_0000_0100),
                data: Bytes::from_static(b"wal"),
            }
        );

        let mut k = BytesMut::new();
        k.put_u8(b'k');
        k.put_u64(0x40);
        k.put_u64(0);
        k.put_u8(1);
        assert_eq!(
            parse_copy_data(k).unwrap(),
            CopyMessage::Keepalive {
                wal_end: Lsn(0x40),
                reply_requested: true
            }
        );
    }

    #[test]
    fn rejects_truncated_and_oversized_input() {
        let mut short = BytesMut::new();
        short.put_u8(b'w');
        short.put_u32(7);
        assert!(parse_copy_data(short).is_err());

        let mut huge = BytesMut::new();
        huge.put_u8(b'd');
        huge.put_u32(u32::MAX);
        assert!(frame_size(&huge).is_err());
    }

    #[test]
    fn archive_names_are_checked() {
        let name = |n: &[u8]| archive_name(&mut BytesMut::from(n));
        assert_eq!(
            name(b"16385.tar\0/srv/ts\0").unwrap(),
            BackupMessage::Archive {
                name: "16385.tar".into()
            }
        );
        assert!(name(b"base.tar\0\0").is_ok());
        for bad in [
            &b"../x.tar\0\0"[..],
            b".tar\0\0",
            b"base.tar.gz\0\0",
            b"base.tar",
        ] {
            assert!(name(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn status_update_matches_its_length_field() {
        let out = status_update(Lsn(2), Lsn(1), 0, true);
        let len = u32::from_be_bytes(out[1..5].try_into().unwrap()) as usize;
        assert_eq!(out.len(), 1 + len);
        assert_eq!(out[5], b'r');
        assert_eq!(out[out.len() - 1], 1, "reply requested");
    }
}
