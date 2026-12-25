//! Cross-platform Tokio per-shard group-commit Write-Ahead Log ([`TokioWal`]),
//! atomic [`TokioSnapshotStore`], [`TokioOffsetStore`], [`TokioReminderStore`],
//! and [`LocalWalBundle`] backed by [`actor_core::local_wal`].
//!
//! Disk I/O executes on Tokio's blocking thread pool (`tokio::task::spawn_blocking`)
//! so each shard's `LocalSet` event loop never stalls, and file operations work
//! cleanly on Linux, macOS, and Windows.

use core::{future::Future, pin::Pin};
use std::{
    fs::{File, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub use actor_core::local_wal::{
    LocalWalBackend, LocalWalFuture, SyncPolicy, WalConfig, WalMetrics, WalRecoveryStats,
};
use actor_core::{
    JournalError,
    local_wal::{
        LocalOffsetStore, LocalReminderStore, LocalSnapshotStore, LocalWal,
        LocalWalBundle as CoreLocalWalBundle, TypedSnapshotStore as CoreTypedSnapshotStore,
        TypedWalJournal as CoreTypedWalJournal,
    },
};

/// Tokio `spawn_blocking` [`LocalWalBackend`] driving [`TokioWal`],
/// [`TokioSnapshotStore`], [`TokioOffsetStore`], and [`TokioReminderStore`].
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioWalBackend;

impl LocalWalBackend for TokioWalBackend {
    type File = Arc<Mutex<File>>;

    fn spawn_local(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
        tokio::task::spawn_local(fut);
    }

    fn create_dir_all<'a>(&'a self, dir: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let dir = dir.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                std::fs::create_dir_all(&dir).map_err(io_err_to_journal)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn list_dir_names<'a>(
        &'a self,
        dir: &'a Path,
    ) -> LocalWalFuture<'a, Result<Vec<String>, JournalError>> {
        let dir = dir.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut names = Vec::new();
                for entry in std::fs::read_dir(&dir).map_err(io_err_to_journal)? {
                    let entry = entry.map_err(io_err_to_journal)?;
                    if let Some(name) = entry.file_name().to_str() {
                        names.push(String::from(name));
                    }
                }
                Ok(names)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn open_rw<'a>(
        &'a self,
        path: &'a Path,
        create: bool,
        truncate: bool,
    ) -> LocalWalFuture<'a, Result<Self::File, JournalError>> {
        let path = path.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(create)
                    .truncate(truncate)
                    .open(&path)
                    .map_err(io_err_to_journal)?;
                Ok(Arc::new(Mutex::new(f)))
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn open_ro<'a>(&'a self, path: &'a Path) -> LocalWalFuture<'a, Result<Self::File, JournalError>> {
        let path = path.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let f = File::open(&path).map_err(io_err_to_journal)?;
                Ok(Arc::new(Mutex::new(f)))
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn file_size<'a>(&'a self, file: &'a Self::File) -> LocalWalFuture<'a, Result<u64, JournalError>> {
        let file = Arc::clone(file);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let guard = file.lock().unwrap_or_else(|e| e.into_inner());
                Ok(guard.metadata().map_err(io_err_to_journal)?.len())
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn read_exact_at<'a>(
        &'a self,
        file: &'a Self::File,
        offset: u64,
        len: usize,
    ) -> LocalWalFuture<'a, Result<Vec<u8>, JournalError>> {
        let file = Arc::clone(file);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut guard = file.lock().unwrap_or_else(|e| e.into_inner());
                read_exact_at_blocking(&mut guard, offset, len)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn write_all_at<'a>(
        &'a self,
        file: &'a Self::File,
        offset: u64,
        buf: Vec<u8>,
    ) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let file = Arc::clone(file);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut guard = file.lock().unwrap_or_else(|e| e.into_inner());
                write_all_at_blocking(&mut guard, &buf, offset)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn sync_data<'a>(&'a self, file: &'a Self::File) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let file = Arc::clone(file);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let guard = file.lock().unwrap_or_else(|e| e.into_inner());
                guard.sync_data().map_err(io_err_to_journal)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn truncate<'a>(
        &'a self,
        file: &'a Self::File,
        len: u64,
    ) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let file = Arc::clone(file);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let guard = file.lock().unwrap_or_else(|e| e.into_inner());
                guard.set_len(len).map_err(io_err_to_journal)
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn close_file<'a>(&'a self, file: Self::File) -> LocalWalFuture<'a, Result<(), JournalError>> {
        Box::pin(async move {
            let _ = tokio::task::spawn_blocking(move || drop(file)).await;
            Ok(())
        })
    }

    fn sync_dir<'a>(&'a self, dir: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let dir = dir.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || sync_dir_blocking(&dir).map_err(io_err_to_journal))
                .await
                .map_err(|_| JournalError::Closed)?
        })
    }

    fn remove_file<'a>(&'a self, path: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let path = path.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || std::fs::remove_file(&path).map_err(io_err_to_journal))
                .await
                .map_err(|_| JournalError::Closed)?
        })
    }

    fn read_optional_file<'a>(
        &'a self,
        path: &'a Path,
    ) -> LocalWalFuture<'a, Result<Option<Vec<u8>>, JournalError>> {
        let path = path.to_path_buf();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || match std::fs::read(&path) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                Err(err) => Err(io_err_to_journal(err)),
            })
            .await
            .map_err(|_| JournalError::Closed)?
        })
    }

    fn atomic_write_file<'a>(
        &'a self,
        dir: &'a Path,
        tmp_path: &'a Path,
        final_path: &'a Path,
        bytes: Vec<u8>,
        sync_dir: bool,
    ) -> LocalWalFuture<'a, Result<(), JournalError>> {
        let dir = dir.to_path_buf();
        let tmp_path = tmp_path.to_path_buf();
        let final_path = final_path.to_path_buf();
        Box::pin(atomic_write_file(dir, tmp_path, final_path, bytes, sync_dir))
    }
}

/// Per-shard Tokio group-commit Write-Ahead Log.
pub type TokioWal = LocalWal<TokioWalBackend>;

/// Typed [`actor_core::EventJournal<E>`] view over a shared per-shard [`TokioWal`].
pub type TypedWalJournal<E, C> = CoreTypedWalJournal<TokioWalBackend, E, C>;

/// Atomic shard-local snapshot store backed by Tokio blocking file I/O.
pub type TokioSnapshotStore = LocalSnapshotStore<TokioWalBackend>;

/// Typed [`actor_core::SnapshotStore<S>`] view over a [`TokioSnapshotStore`].
pub type TypedSnapshotStore<S, C> = CoreTypedSnapshotStore<TokioWalBackend, S, C>;

/// Atomic shard-local [`actor_core::ProjectionOffsetStore`] backed by Tokio blocking file I/O.
pub type TokioOffsetStore = LocalOffsetStore<TokioWalBackend>;

/// Atomic shard-local [`actor_core::ReminderStore`] backed by Tokio blocking file I/O.
pub type TokioReminderStore = LocalReminderStore<TokioWalBackend>;

/// Per-shard `!Send` persistence bundle pairing a shard's [`TokioWal`] with its
/// atomic [`TokioSnapshotStore`].
pub type LocalWalBundle = CoreLocalWalBundle<TokioWalBackend>;

fn write_all_at_blocking(file: &mut File, buf: &[u8], offset: u64) -> Result<(), JournalError> {
    if buf.is_empty() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(buf, offset).map_err(io_err_to_journal)
    }
    #[cfg(not(unix))]
    {
        use std::io::{Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset))
            .map_err(io_err_to_journal)?;
        file.write_all(buf).map_err(io_err_to_journal)
    }
}

fn read_exact_at_blocking(
    file: &mut File,
    offset: u64,
    total_len: usize,
) -> Result<Vec<u8>, JournalError> {
    let mut out = vec![0u8; total_len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut out, offset).map_err(|err| {
            if err.kind() == ErrorKind::UnexpectedEof {
                JournalError::CorruptData(format!(
                    "unexpected EOF reading {total_len} bytes at offset {offset}"
                ))
            } else {
                io_err_to_journal(err)
            }
        })?;
    }
    #[cfg(not(unix))]
    {
        use std::io::{Read, Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset))
            .map_err(io_err_to_journal)?;
        file.read_exact(&mut out).map_err(|err| {
            if err.kind() == ErrorKind::UnexpectedEof {
                JournalError::CorruptData(format!(
                    "unexpected EOF reading {total_len} bytes at offset {offset}"
                ))
            } else {
                io_err_to_journal(err)
            }
        })?;
    }
    Ok(out)
}

#[cfg_attr(not(feature = "cluster"), allow(dead_code))]
pub(crate) async fn atomic_write_file(
    dir_path: PathBuf,
    tmp_path: PathBuf,
    final_path: PathBuf,
    bytes: Vec<u8>,
    sync_dir: bool,
) -> Result<(), JournalError> {
    tokio::task::spawn_blocking(move || {
        let mut tmp_file = File::create(&tmp_path).map_err(io_err_to_journal)?;
        if let Err(err) = tmp_file.write_all(&bytes) {
            drop(tmp_file);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        if let Err(err) = tmp_file.sync_data() {
            drop(tmp_file);
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        drop(tmp_file);

        if let Err(err) = std::fs::rename(&tmp_path, &final_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(io_err_to_journal(err));
        }
        if sync_dir {
            sync_dir_blocking(&dir_path).map_err(io_err_to_journal)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| JournalError::Closed)?
}

fn sync_dir_blocking(dir_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir_path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir_path;
    }
    Ok(())
}

fn io_err_to_journal(err: io::Error) -> JournalError {
    JournalError::Io(err.to_string())
}
