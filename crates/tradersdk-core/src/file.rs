//! Writing files so that a reader never sees half of one.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Replace the contents of a file in one step.
///
/// The bytes go to a new file next to `path`, reach the disk, and only then take
/// the name. A crash or a full disk leaves the old file as it was, and writers
/// that run at the same time do not mix: the file holds the bytes of one of them.
/// A symbolic link stays a link, and the permissions of the old file are kept.
pub async fn write_atomic(path: impl Into<PathBuf>, bytes: impl Into<Vec<u8>>) -> io::Result<()> {
    let (path, bytes) = (path.into(), bytes.into());
    tokio::task::spawn_blocking(move || write_atomic_sync(&path, &bytes))
        .await
        .map_err(io::Error::other)?
}

/// [`write_atomic`] for code that does not run in tokio. It waits for the disk.
pub fn write_atomic_sync(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let target = match fs::canonicalize(path) {
        Ok(target) => target,
        Err(error) if error.kind() == io::ErrorKind::NotFound => path.to_path_buf(),
        Err(error) => return Err(error),
    };
    let name = target
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "the path has no file name"))?;
    let temporary = target.with_file_name(format!(
        ".{}.{}.tmp",
        name.to_string_lossy(),
        uuid::Uuid::new_v4().simple()
    ));
    let result = write_new(&temporary, &target, bytes).and_then(|()| {
        fs::rename(&temporary, &target)?;
        sync_directory(&target);
        Ok(())
    });
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn write_new(temporary: &Path, target: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(temporary)?;
    if let Ok(old) = fs::metadata(target) {
        file.set_permissions(old.permissions())?;
    }
    file.write_all(bytes)?;
    file.sync_all()
}

/// Make the new name survive a power loss. Not every system can do it, and the
/// file is whole either way.
fn sync_directory(target: &Path) {
    let parent = match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    if let Ok(directory) = File::open(parent) {
        let _ = directory.sync_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directory() -> PathBuf {
        let path = std::env::temp_dir().join(format!("tradersdk-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        path
    }

    fn names(directory: &Path) -> Vec<String> {
        fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn parallel_writers_leave_one_whole_file() {
        let directory = directory();
        let path = directory.join("data.json");
        let writers: Vec<_> = (0..32_usize)
            .map(|n| {
                tokio::spawn(write_atomic(
                    path.clone(),
                    vec![b'a' + n as u8; 1 + n * 997],
                ))
            })
            .collect();
        for writer in writers {
            writer.await.unwrap().unwrap();
        }
        let bytes = fs::read(&path).unwrap();
        let n = usize::from(bytes[0] - b'a');
        assert_eq!(bytes, vec![bytes[0]; 1 + n * 997]);
        assert_eq!(names(&directory), ["data.json"]);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn a_failed_write_leaves_nothing_behind() {
        let directory = directory();
        // A directory cannot be replaced by a file, so the last step fails.
        let path = directory.join("taken");
        fs::create_dir(&path).unwrap();
        fs::write(path.join("inside"), "old").unwrap();
        assert!(write_atomic(path.clone(), "new").await.is_err());
        assert_eq!(names(&directory), ["taken"]);
        assert_eq!(fs::read_to_string(path.join("inside")).unwrap(), "old");
        fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn permissions_and_links_stay() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let directory = directory();
        let (path, link) = (directory.join("data.json"), directory.join("link.json"));
        fs::write(&path, "old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&path, &link).unwrap();

        write_atomic(link.clone(), "new").await.unwrap();

        assert_eq!(fs::read_to_string(&path).unwrap(), "new");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
        fs::remove_dir_all(directory).unwrap();
    }
}
