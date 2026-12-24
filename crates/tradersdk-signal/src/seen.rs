//! The file that keeps the processed messages over a restart.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tradersdk_core::file::write_atomic_sync;

use crate::cache::MessageCache;

const HEADER: &str = "tradersdk-signal seen v1";

/// One line per message: the time it was seen and its hash. New lines are added at
/// the end; now and then the file is written anew without the entries the cache
/// has dropped.
pub(crate) struct SeenFile {
    path: PathBuf,
    file: File,
    lines: usize,
    /// The last write failed and may have left a part of a line.
    broken: bool,
}

impl SeenFile {
    /// Read the file into `cache`. A missing file is created.
    pub fn open(path: &Path, cache: &mut MessageCache, now_us: i64) -> io::Result<Self> {
        match fs::read(path) {
            Ok(bytes) => read(&String::from_utf8_lossy(&bytes), cache)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
            }
            Err(error) => return Err(error),
        }
        cache.remove_expired(now_us);
        let file = rewrite(path, cache)?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            lines: cache.size(),
            broken: false,
        })
    }

    /// Write down a message that was just added to `cache`.
    ///
    /// The line is with the system when this returns, so it survives the end of the
    /// process. It is not forced to the disk: a power cut can lose the last lines.
    pub fn append(&mut self, cache: &MessageCache, seen_us: i64, hash: &str) -> io::Result<()> {
        let result = if self.broken || self.lines >= 2 * cache.size() + 1000 {
            rewrite(&self.path, cache).map(|file| {
                self.file = file;
                self.lines = cache.size();
            })
        } else {
            self.lines += 1;
            self.file.write_all(line(seen_us, hash).as_bytes())
        };
        self.broken = result.is_err();
        result
    }
}

fn line(seen_us: i64, hash: &str) -> String {
    format!("{seen_us} {hash}\n")
}

fn read(text: &str, cache: &mut MessageCache) -> io::Result<()> {
    let mut lines = text.lines();
    match lines.next() {
        None | Some(HEADER) => {}
        Some(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the file exists and was not written by tradersdk-signal",
            ))
        }
    }
    for line in lines {
        // A line cut by a crash is left out.
        let Some((seen_us, hash)) = line.split_once(' ') else {
            continue;
        };
        let is_hash = hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit());
        if let (Ok(seen_us), true) = (seen_us.parse(), is_hash) {
            cache.add_hash(hash.to_string(), seen_us);
        }
    }
    Ok(())
}

/// Replace the file by the contents of `cache` and open it for new lines.
fn rewrite(path: &Path, cache: &MessageCache) -> io::Result<File> {
    let mut text = format!("{HEADER}\n");
    for (seen_us, hash) in cache.records() {
        text.push_str(&line(seen_us, hash));
    }
    write_atomic_sync(path, text.as_bytes())?;
    OpenOptions::new().append(true).open(path)
}
