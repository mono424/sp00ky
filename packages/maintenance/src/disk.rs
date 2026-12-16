//! The scratch disk backups and restores write to, and what to say when it
//! runs out.
//!
//! Both write their files to the system temp directory. In Sp00ky Cloud that
//! is the scheduler container's own layer, on the same disk as the host's
//! images and the scheduler's replica. On whitepawn (2026-12-15) old images
//! had filled that disk, and two nightly backups died after an 11-minute
//! export with nothing but "No space left on device".

use std::path::{Path, PathBuf};

/// The directory backups and restores write their scratch files to.
pub fn scratch_dir() -> PathBuf {
    std::env::temp_dir()
}

/// Bytes an unprivileged writer may still use on the filesystem holding
/// `path`, or `None` where that cannot be read.
pub fn free_bytes(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        // SAFETY: statvfs only writes into the struct we hand it, and
        // `c_path` is a valid NUL-terminated string for the whole call.
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
            return None;
        }
        // The field widths differ between Linux and macOS.
        #[allow(clippy::unnecessary_cast)]
        Some((st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Whether `err` comes from a full disk anywhere in its chain.
pub fn is_disk_full(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::StorageFull {
                return true;
            }
            #[cfg(unix)]
            if io.raw_os_error() == Some(libc::ENOSPC) {
                return true;
            }
        }
        // Errors that crossed a library boundary as text, like an embedded
        // SurrealDB's storage engine reporting a failed write.
        cause.to_string().contains("No space left on device")
    })
}

/// `err`, with a sentence naming the full disk and what is free on it now,
/// when a full disk is what it is.
pub fn explain(err: anyhow::Error, dir: &Path) -> anyhow::Error {
    if !is_disk_full(&err) {
        return err;
    }
    let free = free_bytes(dir)
        .map(gb)
        .unwrap_or_else(|| "an unknown amount".into());
    err.context(format!(
        "The disk holding {} ran out of space ({free} free now)",
        dir.display()
    ))
}

/// Refuse to go on when the disk holding `dir` has less than `needed` bytes
/// free. Where free space cannot be read, go on: the work itself will say
/// whether the disk was big enough.
pub fn ensure_free(dir: &Path, needed: u64, what: &str) -> anyhow::Result<()> {
    match free_bytes(dir) {
        Some(free) if free < needed => anyhow::bail!(
            "Not enough disk space for {what}: it needs about {}, and the disk holding {} has {} free",
            gb(needed),
            dir.display(),
            gb(free)
        ),
        _ => Ok(()),
    }
}

/// `bytes` for a message, in decimal gigabytes like `df -H`.
pub fn gb(bytes: u64) -> String {
    format!("{:.1} GB", bytes as f64 / 1e9)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_disk_is_recognised_through_context() {
        #[cfg(unix)]
        let io = std::io::Error::from_raw_os_error(libc::ENOSPC);
        #[cfg(not(unix))]
        let io = std::io::Error::from(std::io::ErrorKind::StorageFull);
        let err = anyhow::Error::new(io).context("Failed to write the export");
        assert!(is_disk_full(&err));

        let explained = format!("{:#}", explain(err, Path::new("/tmp")));
        assert!(
            explained.starts_with("The disk holding /tmp ran out of space"),
            "{explained}"
        );
        assert!(
            explained.contains("Failed to write the export"),
            "{explained}"
        );
    }

    #[test]
    fn other_errors_pass_through_unchanged() {
        let err = anyhow::anyhow!("error decoding response body").context("Failed to export");
        assert!(!is_disk_full(&err));
        assert_eq!(
            format!("{:#}", explain(err, Path::new("/tmp"))),
            "Failed to export: error decoding response body"
        );
    }

    #[test]
    fn a_full_disk_reported_as_text_counts() {
        let err = anyhow::anyhow!("IO error: No space left on device (os error 28)");
        assert!(is_disk_full(&err));
    }

    #[cfg(unix)]
    #[test]
    fn free_space_is_read_and_checked() {
        let free = free_bytes(&scratch_dir()).expect("statvfs on the temp dir");
        assert!(free > 0);
        ensure_free(&scratch_dir(), 1, "a test").unwrap();
        let err = ensure_free(&scratch_dir(), u64::MAX, "a test")
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("Not enough disk space for a test"), "{err}");
    }
}
