//! modelgate 的私有状态目录（默认 `~/.modelgate`，可用 `MODELGATE_HOME` 改）及其文件读写。

use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

const HOME_ENV: &str = "MODELGATE_HOME";

pub fn root() -> Result<PathBuf, String> {
    let path = match std::env::var_os(HOME_ENV).filter(|value| !value.is_empty()) {
        Some(path) => PathBuf::from(path),
        None => std::env::home_dir()
            .ok_or("Cannot resolve the home directory; set MODELGATE_HOME.")?
            .join(".modelgate"),
    };
    // 已存在的目录只检查不改权限：MODELGATE_HOME 可能指向用户自己的目录。
    if path.exists() {
        let metadata = fs::symlink_metadata(&path)
            .map_err(|error| format!("Cannot open {}: {error}", path.display()))?;
        if !metadata.is_dir() || metadata.uid() != unsafe { libc::geteuid() } {
            return Err(format!(
                "{} must be a directory owned by the current user.",
                path.display()
            ));
        }
    } else {
        private_dir(&path).map_err(|error| format!("Cannot open {}: {error}", path.display()))?;
    }
    path.canonicalize()
        .map_err(|error| format!("Cannot open {}: {error}", path.display()))
}

/// 创建或检查一个只属于当前用户、权限 0700、不是符号链接的目录。
pub fn private_dir(path: &Path) -> std::io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(std::io::Error::other("not a private directory"));
            }
            if metadata.uid() != unsafe { libc::geteuid() } {
                return Err(std::io::Error::other("owned by another user"));
            }
            if metadata.mode() & 0o077 != 0 {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(path)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        }
        Err(error) => Err(error),
    }
}

/// 读取私有文件；不存在返回 `None`，符号链接、权限过宽或超过 `limit` 字节都算错误。
pub fn read_private(path: &Path, limit: u64) -> std::io::Result<Option<Vec<u8>>> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.mode() & 0o077 != 0
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err(std::io::Error::other("unsafe private file"));
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(std::io::Error::other("private file too large"));
    }
    Ok(Some(bytes))
}

/// 先写同目录临时文件再原子改名，读者不会看到写了一半的内容。
pub fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let directory = path
        .parent()
        .ok_or_else(|| std::io::Error::other("no parent"))?;
    let temporary = directory.join(format!(".tmp-{}", uuid::Uuid::new_v4().simple()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

/// 跨进程独占锁，文件句柄释放即解锁。
pub struct Lock(#[allow(dead_code)] File);

pub fn lock(path: &Path) -> std::io::Result<Lock> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    use std::os::fd::AsRawFd;
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(Lock(file));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
