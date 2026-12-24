//! Portable, length-delimited-by-manifest bundle transfer primitives.
//!
//! The wire format is the files' raw contents concatenated in manifest order. The
//! manifest must be exchanged separately and trusted only after validation.

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAX_FILES: usize = 100_000;
const MAX_FILE_SIZE: u64 = 1 << 30;
const MAX_TOTAL_SIZE: u64 = 4 << 30;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    /// Relative POSIX path of the program's entry file.
    pub entry: String,
    pub files: Vec<FileRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileRecord {
    /// Relative POSIX path, with `/` separators on every platform.
    pub path: String,
    pub size: u64,
    /// Lowercase hexadecimal SHA-256 digest.
    pub sha256: String,
    pub executable: bool,
}

/// Inventory and hash a regular file or directory without following symlinks.
pub fn pack(path: &Path, entry: Option<&str>) -> Result<Manifest> {
    let meta = fs::symlink_metadata(path).with_context(|| format!("inspect {}", path.display()))?;
    let mut paths = Vec::new();
    if meta.file_type().is_symlink() {
        bail!("bundle root may not be a symlink");
    } else if meta.is_file() {
        let name = path
            .file_name()
            .ok_or_else(|| anyhow!("file has no name"))?;
        paths.push((
            name.to_str().context("non-UTF-8 file name")?.to_owned(),
            path.to_path_buf(),
        ));
    } else if meta.is_dir() {
        collect_files(path, path, &mut paths)?;
    } else {
        bail!("bundle root must be a regular file or directory");
    }
    paths.sort_by(|a, b| a.0.cmp(&b.0));
    if paths.is_empty() {
        bail!("bundle contains no regular files");
    }
    if paths.len() > MAX_FILES {
        bail!("bundle has too many files");
    }

    let mut files = Vec::with_capacity(paths.len());
    let mut total = 0u64;
    for (rel, full) in paths {
        validate_rel_path(&rel)?;
        let md = fs::symlink_metadata(&full)?;
        if !md.is_file() || md.file_type().is_symlink() {
            bail!("unsupported file: {}", full.display());
        }
        let size = md.len();
        check_size(size, &mut total)?;
        let mut f = fs::File::open(&full)?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 65536];
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        files.push(FileRecord {
            path: rel,
            size,
            sha256: hex(&hasher.finalize()),
            executable: is_executable(&md),
        });
    }
    let entry = match entry {
        Some(e) => {
            validate_rel_path(e)?;
            e.to_owned()
        }
        None if meta.is_file() => files[0].path.clone(),
        None => bail!("directories require an explicit entry point"),
    };
    if !files.iter().any(|f| f.path == entry) {
        bail!("entry does not name a bundled file");
    }
    Ok(Manifest { entry, files })
}

/// Write file bytes in manifest order, without a wrapper or extra framing.
pub async fn send<W: AsyncWrite + Unpin>(
    writer: &mut W,
    path: &Path,
    manifest: &Manifest,
) -> Result<()> {
    validate_manifest(manifest)?;
    for record in &manifest.files {
        let full = if path.is_file() {
            path.to_path_buf()
        } else {
            path.join(path_from_rel(&record.path)?)
        };
        let md =
            fs::symlink_metadata(&full).with_context(|| format!("inspect {}", full.display()))?;
        if !md.is_file() || md.file_type().is_symlink() {
            bail!("unsupported file: {}", full.display());
        }
        let mut file = tokio::fs::File::open(&full).await?;
        let mut left = record.size;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 65536];
        while left != 0 {
            let want = usize::try_from(left.min(buf.len() as u64)).unwrap();
            let n = file.read(&mut buf[..want]).await?;
            if n == 0 {
                bail!("file changed or truncated: {}", full.display());
            }
            writer.write_all(&buf[..n]).await?;
            hasher.update(&buf[..n]);
            left -= n as u64;
        }
        let mut extra = [0u8; 1];
        if file.read(&mut extra).await? != 0 {
            bail!("file changed while sending: {}", full.display());
        }
        if hex(&hasher.finalize()) != record.sha256 {
            bail!("file hash changed: {}", full.display());
        }
    }
    writer.flush().await?;
    Ok(())
}

/// Read, verify, and stage a bundle in a fresh temporary directory.
#[cfg(test)]
pub async fn receive<R: AsyncRead + Unpin>(
    reader: &mut R,
    manifest: &Manifest,
) -> Result<tempfile::TempDir> {
    receive_with_progress(reader, manifest, |_| {}).await
}

/// Receive a bundle while reporting cumulative bytes verified from the stream.
pub async fn receive_with_progress<R: AsyncRead + Unpin>(
    reader: &mut R,
    manifest: &Manifest,
    mut progress: impl FnMut(u64),
) -> Result<tempfile::TempDir> {
    validate_manifest(manifest)?;
    let dir = tempfile::tempdir().context("create staging directory")?;
    let mut received = 0u64;
    for record in &manifest.files {
        let rel = path_from_rel(&record.path)?;
        let dest = dir.path().join(rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest)
            .with_context(|| format!("create {}", dest.display()))?;
        let mut left = record.size;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 65536];
        while left != 0 {
            let want = usize::try_from(left.min(buf.len() as u64)).unwrap();
            let n = reader
                .read(&mut buf[..want])
                .await
                .context("read bundle data")?;
            if n == 0 {
                bail!("bundle ended within {}", record.path);
            }
            file.write_all(&buf[..n])?;
            hasher.update(&buf[..n]);
            left -= n as u64;
            received += n as u64;
            progress(received);
        }
        file.flush()?;
        if hex(&hasher.finalize()) != record.sha256 {
            bail!("hash mismatch for {}", record.path);
        }
        set_executable(&dest, record.executable || record.path == manifest.entry)?;
    }
    Ok(dir)
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<()> {
    let mut entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let full = e.path();
        let md = fs::symlink_metadata(&full)?;
        if md.file_type().is_symlink() {
            bail!("symlinks are not supported: {}", full.display());
        }
        if md.is_dir() {
            collect_files(root, &full, out)?;
        } else if md.is_file() {
            let p = full
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| anyhow!("non-UTF-8 path is not portable"))?;
            out.push((p.replace(std::path::MAIN_SEPARATOR, "/"), full));
        } else {
            bail!("special files are not supported: {}", full.display());
        }
        if out.len() > MAX_FILES {
            bail!("bundle has too many files");
        }
    }
    Ok(())
}

fn validate_rel_path(s: &str) -> Result<()> {
    if s.is_empty() || s.contains('\\') || s.contains(':') || s.contains('\0') {
        bail!("unsafe bundle path: {s:?}");
    }
    let p = Path::new(s);
    if p.is_absolute()
        || p.components().any(|c| !matches!(c, Component::Normal(_)))
        || p.to_str().is_none()
    {
        bail!("unsafe bundle path: {s:?}");
    }
    if s.split('/').any(|c| c.is_empty() || c == "." || c == "..") {
        bail!("unsafe bundle path: {s:?}");
    }
    Ok(())
}

fn path_from_rel(s: &str) -> Result<PathBuf> {
    validate_rel_path(s)?;
    Ok(s.split('/').collect())
}

fn validate_manifest(m: &Manifest) -> Result<()> {
    if m.files.is_empty() || m.files.len() > MAX_FILES {
        bail!("invalid file count");
    }
    validate_rel_path(&m.entry)?;
    let mut seen = HashSet::new();
    let mut total = 0;
    for f in &m.files {
        validate_rel_path(&f.path)?;
        if !seen.insert(f.path.as_str()) {
            bail!("duplicate bundle path: {}", f.path);
        }
        if f.sha256.len() != 64
            || !f
                .sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            bail!("invalid SHA-256 for {}", f.path);
        }
        check_size(f.size, &mut total)?;
    }
    if !seen.contains(m.entry.as_str()) {
        bail!("entry does not name a bundled file");
    }
    Ok(())
}

fn check_size(size: u64, total: &mut u64) -> Result<()> {
    if size > MAX_FILE_SIZE {
        bail!("file exceeds size limit");
    }
    *total = total
        .checked_add(size)
        .ok_or_else(|| anyhow!("bundle size overflow"))?;
    if *total > MAX_TOTAL_SIZE {
        bail!("bundle exceeds total size limit");
    }
    Ok(())
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(unix)]
fn is_executable(md: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    md.permissions().mode() & 0o111 != 0
}
#[cfg(not(unix))]
fn is_executable(_: &fs::Metadata) -> bool {
    false
}
#[cfg(unix)]
fn set_executable(path: &Path, executable: bool) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut p = fs::metadata(path)?.permissions();
    let mode = p.mode();
    p.set_mode(if executable {
        mode | 0o111
    } else {
        mode & !0o111
    });
    fs::set_permissions(path, p)?;
    Ok(())
}
#[cfg(not(unix))]
fn set_executable(_: &Path, _: bool) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip_directory_and_preserve_exec() -> Result<()> {
        let src = tempfile::tempdir()?;
        fs::create_dir_all(src.path().join("nested"))?;
        fs::write(src.path().join("nested/a"), b"alpha")?;
        fs::write(src.path().join("run"), b"#!/bin/sh\n")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(src.path().join("run"), fs::Permissions::from_mode(0o755))?;
        }
        let m = pack(src.path(), Some("run"))?;
        let mut wire = Vec::new();
        send(&mut wire, src.path(), &m).await?;
        let staged = receive(&mut wire.as_slice(), &m).await?;
        assert_eq!(fs::read(staged.path().join("nested/a"))?, b"alpha");
        assert_eq!(fs::read(staged.path().join("run"))?, b"#!/bin/sh\n");
        #[cfg(unix)]
        assert!(is_executable(&fs::metadata(staged.path().join("run"))?));
        Ok(())
    }

    #[tokio::test]
    async fn rejects_traversal_and_bad_hash() -> Result<()> {
        let mut m = Manifest {
            entry: "../x".into(),
            files: vec![],
        };
        assert!(validate_manifest(&m).is_err());
        m = Manifest {
            entry: "x".into(),
            files: vec![FileRecord {
                path: "x".into(),
                size: 1,
                sha256: "0".repeat(64),
                executable: false,
            }],
        };
        assert!(receive(&mut b"z".as_slice(), &m).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn single_file_works() -> Result<()> {
        let root = tempfile::tempdir()?;
        let f = root.path().join("one");
        fs::write(&f, b"x")?;
        let m = pack(&f, None)?;
        let mut bytes = Vec::new();
        send(&mut bytes, &f, &m).await?;
        assert_eq!(bytes, b"x");
        let out = receive(&mut bytes.as_slice(), &m).await?;
        assert_eq!(fs::read(out.path().join("one"))?, b"x");
        Ok(())
    }
}
