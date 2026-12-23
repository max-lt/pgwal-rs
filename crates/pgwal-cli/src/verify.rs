//! `pgwal verify`: page checksums and pg_amcheck on a stopped copy.

use std::collections::BTreeSet;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use clap::Args;
use pgwal::{ClusterState, ControlFile, Lsn, parse_segment_file_name};
use tracing::info;

use crate::pg::{Bin, check_interrupted, path, watch_signals};
use crate::restore;
use crate::server::{
    PORT, PgArgs, Role, canonical, check_version, controldata_field, private_dir, start_server,
};

#[derive(Args, Debug)]
pub struct VerifyArgs {
    /// The copy to check. Postgres must not run on it.
    #[arg(long)]
    pgdata: PathBuf,
    #[command(flatten)]
    pg: PgArgs,
}

pub fn run_verify(args: VerifyArgs) -> Result<()> {
    watch_signals();
    let pgdata = canonical(&args.pgdata)?;
    let pg = Bin(args.pg.pg_bin);
    check_version(&pg, &pgdata)?;
    verify(&pg, &pgdata, &args.pg.user)
}

/// What `pg_amcheck` reports on a copy: each entry is one object and its
/// message, as the tool prints them.
pub type Findings = BTreeSet<String>;

/// The state of the copy that a scratch server checks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Point {
    /// Where the copy is first consistent, at this LSN: before the WAL that
    /// follows in its `pg_wal`.
    Consistent(Lsn),
    /// After the replay of the WAL in its `pg_wal`.
    Replayed,
}

/// Checks a stopped copy: its page checksums when it has them, then
/// `pg_amcheck` on the heap and the B-tree indexes of every database.
pub fn verify(pg: &Bin, pgdata: &Path, user: &str) -> Result<()> {
    restore::refuse_running(pgdata)?;
    let state = ControlFile::read(pgdata)?.state;
    if state == ClusterState::Running {
        bail!(
            "{} did not stop cleanly: pgwal verify checks a copy after a clean stop, \
             such as the output of pgwal rebase",
            pgdata.display()
        );
    }
    let t = Instant::now();
    let checksums = check_checksums(pg, pgdata)?;
    let found = findings(pg, pgdata, user, Point::Replayed)?;
    if !found.is_empty() {
        bail!("pg_amcheck found corruption in the copy:\n{}", list(&found));
    }
    info!(
        checksums,
        seconds = t.elapsed().as_secs_f64(),
        "copy verified"
    );
    Ok(())
}

/// Checks the page checksums of a stopped copy. Returns `false` for a copy
/// that has none.
pub fn check_checksums(pg: &Bin, pgdata: &Path) -> Result<bool> {
    let data = pg.run("pg_controldata", &[path(pgdata)])?;
    let checksums = controldata_field(&data, "Data page checksum version")
        .is_some_and(|version| version != "0");
    if checksums {
        let checked = pg.run("pg_checksums", &["--check", "-D", path(pgdata)]);
        check_interrupted()?;
        checked.context("the page checksums of the copy are wrong")?;
    }
    Ok(checksums)
}

/// What `pg_amcheck` reports on `pgdata` at `point`. The check runs on a
/// scratch copy, because a server on the copy itself would end its recovery
/// and write WAL of its own.
pub fn findings(pg: &Bin, pgdata: &Path, user: &str, point: Point) -> Result<Findings> {
    let name = pgdata.file_name().context("a data directory has a name")?;
    let scratch = pgdata.with_file_name(format!(
        ".{}.verify-{}",
        name.to_string_lossy(),
        std::process::id()
    ));
    let socket = private_dir("verify")?;
    let result = amcheck(pg, pgdata, &scratch, &socket, user, point);
    let _ = std::fs::remove_dir_all(&scratch);
    let _ = std::fs::remove_dir_all(&socket);
    result
}

/// The findings as the text of a message.
pub fn list(findings: &Findings) -> String {
    findings
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Runs `pg_amcheck` on a scratch copy of `pgdata`, served on `socket`.
fn amcheck(
    pg: &Bin,
    pgdata: &Path,
    scratch: &Path,
    socket: &Path,
    user: &str,
    point: Point,
) -> Result<Findings> {
    // Another user must not get the copy through a directory made first.
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(scratch)
        .with_context(|| format!("creating {}", scratch.display()))?;
    copy_dir(pgdata, scratch)?;
    for signal in ["standby.signal", "recovery.signal"] {
        let _ = std::fs::remove_file(scratch.join(signal));
    }
    if let Point::Consistent(at) = point {
        let seg_size = ControlFile::read(scratch)?.seg_size;
        end_wal_at(&scratch.join("pg_wal"), at, seg_size)?;
    }
    let server = start_server(pg, scratch, socket, user, Role::Scratch)?;
    let outcome = pg.outcome(
        "pg_amcheck",
        &[
            "-h",
            path(socket),
            "-p",
            PORT,
            "-U",
            user,
            "--all",
            "--install-missing",
            "--heapallindexed",
        ],
    );
    server.stop()?;
    check_interrupted()?;
    // 0: no finding. 2: findings on stdout. Other codes: the tool failed.
    match outcome? {
        (Some(0), _, _) => Ok(Findings::new()),
        (Some(2), stdout, _) if !stdout.trim().is_empty() => Ok(parse_findings(&stdout)),
        (_, stdout, stderr) => bail!("pg_amcheck failed: {stdout}{stderr}"),
    }
}

/// Ends the WAL in `pg_wal` at `at`, the end of a record: a server replays
/// up to there. A recovery target does not do it: Postgres refuses to start
/// when no record follows the target.
fn end_wal_at(pg_wal: &Path, at: Lsn, seg_size: u64) -> Result<()> {
    let last = at.segment_no(seg_size);
    for entry in std::fs::read_dir(pg_wal)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some((_, segno)) = name
            .to_str()
            .and_then(|name| parse_segment_file_name(name, seg_size))
        else {
            continue;
        };
        if segno > last {
            std::fs::remove_file(entry.path())?;
        } else if segno == last {
            // The file grows back as zeros, which no record starts with.
            let file = std::fs::OpenOptions::new().write(true).open(entry.path())?;
            file.set_len(at.0 % seg_size)?;
            file.set_len(seg_size)?;
        }
    }
    Ok(())
}

/// The findings in the output of `pg_amcheck`: a line that names an object,
/// then the indented lines of its message.
fn parse_findings(stdout: &str) -> Findings {
    let mut findings: Vec<String> = Vec::new();
    for line in stdout.lines().filter(|line| !line.trim().is_empty()) {
        match findings.last_mut() {
            Some(last) if line.starts_with(' ') => {
                last.push('\n');
                last.push_str(line);
            }
            _ => findings.push(line.to_owned()),
        }
    }
    findings.into_iter().collect()
}

/// Copies a directory tree, with the targets of its links: a scratch
/// server must not write into the tablespaces or the WAL directory of the
/// copy. `fs::copy` clones each file where the file system can, as APFS,
/// btrfs and XFS do.
fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    std::fs::set_permissions(to, std::fs::metadata(from)?.permissions())?;
    for entry in std::fs::read_dir(from)? {
        check_interrupted()?;
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finding_is_an_object_line_and_its_message() {
        let stdout = "heap table \"postgres.public.t\", block 0, offset 1:\n    \
                      line pointer to page offset 32752 is not maximally aligned\n\
                      btree index \"postgres.public.t_i\":\n    \
                      ERROR:  heap tuple (0,1) lacks matching index tuple\n    \
                      HINT:  Retrying verification might provide a more specific error.\n";
        let found = parse_findings(stdout);
        let lines: Vec<usize> = found.iter().map(|f| f.lines().count()).collect();
        assert_eq!(lines, [3, 2], "{found:?}");
        assert!(found.iter().all(|f| !f.starts_with(' ')), "{found:?}");
        assert!(parse_findings("\n").is_empty());
    }

    #[test]
    fn the_wal_ends_at_the_point_and_later_segments_go() {
        const SEG: u64 = 1 << 20;
        let dir = tempfile::tempdir().unwrap();
        let segment = |segno| dir.path().join(pgwal::segment_file_name(1, segno, SEG));
        for segno in 1..=3 {
            std::fs::write(segment(segno), vec![7u8; SEG as usize]).unwrap();
        }
        std::fs::write(dir.path().join("00000002.history"), b"1\t0/200100\t\n").unwrap();

        end_wal_at(dir.path(), Lsn(2 * SEG + 0x100), SEG).unwrap();
        assert!(std::fs::read(segment(1)).unwrap().iter().all(|b| *b == 7));
        let cut = std::fs::read(segment(2)).unwrap();
        assert_eq!(cut.len() as u64, SEG);
        assert!(cut[..0x100].iter().all(|b| *b == 7));
        assert!(cut[0x100..].iter().all(|b| *b == 0));
        assert!(!segment(3).exists());
        assert!(dir.path().join("00000002.history").exists());
    }
}
