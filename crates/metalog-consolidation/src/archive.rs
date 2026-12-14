use std::{path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use metalog_storage::Registry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{ConsolidationPayload, TaskResult};

// Bound local scratch use and stay within S3's single-PutObject limit.
pub const MAX_INPUT_BYTES: u64 = 8 * 1024 * 1024 * 1024;
pub const MAX_ARCHIVE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    #[error("invalid consolidation task: {0}")]
    Invalid(String),
    #[error(transparent)]
    Storage(#[from] metalog_storage::StorageError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("archive operation exceeded {0:?}")]
    Timeout(Duration),
    #[error("clp-s failed: {0}")]
    Compression(String),
}

impl ConsolidationPayload {
    pub fn validate(&self) -> Result<(), ArchiveError> {
        if self.ir_paths.is_empty()
            || self.ir_paths.len() > 10_000
            || !(self.ir_buckets.len() == 1 || self.ir_buckets.len() == self.ir_paths.len())
            || self.file_ids.len() != self.ir_paths.len()
            || self.ir_paths.iter().any(String::is_empty)
            || self.ir_buckets.iter().any(String::is_empty)
            || self.ir_backend.is_empty()
            || self.archive_backend.is_empty()
            || self.archive_bucket.is_empty()
            || self.archive_path.is_empty()
        {
            return Err(ArchiveError::Invalid(
                "expected matching nonempty paths, buckets and file IDs, and explicit storage \
                 identities"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn bucket(&self, index: usize) -> &str {
        &self.ir_buckets[if self.ir_buckets.len() == 1 { 0 } else { index }]
    }

    /// A distinct object per attempt prevents a stale worker overwriting a winner.
    pub fn attempt_path(&self, task_id: i64) -> String {
        format!("{}.task-{task_id}.clp", self.archive_path)
    }
}

/// The longest file name component a local filesystem accepts (Linux `NAME_MAX`).
const NAME_MAX: usize = 255;

/// Names each input is staged under, relative to the scratch input directory.
///
/// clp-s records the staged name as the input's archive member (`$_filename`), so this is the
/// file's identity inside the archive. An input is staged at `<bucket>/<key>`, which query engines
/// rebuild from the file's metadata row. A location that is not a safe relative path (an empty,
/// `.` or `..` component, a backslash or NUL, or a component longer than `NAME_MAX`), or one that
/// another input needs as a directory, keeps the flat `<ordinal>_<basename>` name that earlier
/// releases used for every input. In practice only native S3 keys take that fallback; the other
/// backends require canonical keys.
fn staging_names(inputs: &[(usize, &str, &str)]) -> Result<Vec<String>, ArchiveError> {
    let nested: Vec<Option<String>> = inputs
        .iter()
        .map(|&(_, bucket, key)| nested_name(bucket, key))
        .collect();
    let directories: std::collections::HashSet<&str> = nested
        .iter()
        .flatten()
        .flat_map(|name| name.match_indices('/').map(|(end, _)| &name[..end]))
        .collect();
    inputs
        .iter()
        .zip(&nested)
        .map(|(&(index, _, key), nested)| match nested {
            Some(name) if !directories.contains(name.as_str()) => Ok(name.clone()),
            _ => {
                let name = flat_name(index, key)?;
                if directories.contains(name.as_str()) {
                    return Err(ArchiveError::Invalid(format!(
                        "staged input {name} would replace a bucket directory"
                    )));
                }
                Ok(name)
            }
        })
        .collect()
}

fn nested_name(bucket: &str, key: &str) -> Option<String> {
    let usable = |part: &str| {
        !part.is_empty()
            && part.len() <= NAME_MAX
            && !matches!(part, "." | "..")
            && !part.contains(['/', '\\', '\0'])
    };
    (usable(bucket) && key.split('/').all(usable)).then(|| format!("{bucket}/{key}"))
}

fn flat_name(index: usize, key: &str) -> Result<String, ArchiveError> {
    let basename = key
        .rsplit('/')
        .next()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| ArchiveError::Invalid("missing input filename".into()))?;
    // S3 keys can have components longer than a filesystem's NAME_MAX.
    // Keep the suffix/extension and use the ordinal for uniqueness.
    let mut start = basename.len().saturating_sub(240);
    while !basename.is_char_boundary(start) {
        start += 1;
    }
    Ok(format!("{index:04}_{}", &basename[start..]))
}

pub struct ArchiveCreator {
    storage: Arc<Registry>,
    binary: PathBuf,
    timeout: Duration,
}

impl ArchiveCreator {
    pub fn new(storage: Arc<Registry>, binary: impl Into<PathBuf>, timeout: Duration) -> Self {
        Self {
            storage,
            binary: binary.into(),
            timeout,
        }
    }

    pub async fn create(
        &self,
        task_id: i64,
        input: &ConsolidationPayload,
    ) -> Result<TaskResult, ArchiveError> {
        tokio::time::timeout(self.timeout, self.create_inner(task_id, input))
            .await
            .map_err(|_| ArchiveError::Timeout(self.timeout))?
    }

    async fn create_inner(
        &self,
        task_id: i64,
        input: &ConsolidationPayload,
    ) -> Result<TaskResult, ArchiveError> {
        input.validate()?;
        let source = self.storage.get(&input.ir_backend).ok_or_else(|| {
            ArchiveError::Invalid(format!("unknown input backend {}", input.ir_backend))
        })?;
        let destination = self.storage.get(&input.archive_backend).ok_or_else(|| {
            ArchiveError::Invalid(format!("unknown archive backend {}", input.archive_backend))
        })?;
        let archive_path = input.attempt_path(task_id);
        self.storage.validate_location(
            &input.archive_backend,
            &input.archive_bucket,
            &archive_path,
        )?;
        let temp = tempfile::Builder::new()
            .prefix("metalog-archive-")
            .tempdir()?;
        let input_dir = temp.path().join("input");
        let output_dir = temp.path().join("output");
        tokio::fs::create_dir(&input_dir).await?;
        tokio::fs::create_dir(&output_dir).await?;
        let mut seen = std::collections::HashSet::new();
        let mut inputs = Vec::new();
        for (index, path) in input.ir_paths.iter().enumerate() {
            let bucket = input.bucket(index);
            if !seen.insert((bucket, path.as_str())) {
                continue;
            }
            self.storage
                .validate_location(&input.ir_backend, bucket, path)?;
            inputs.push((index, bucket, path.as_str()));
        }
        let names = staging_names(&inputs)?;
        let mut total = 0;
        for (&(_, bucket, path), name) in inputs.iter().zip(&names) {
            let staged = input_dir.join(name);
            if let Some(parent) = staged.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let reader = source.get(bucket, path).await?;
            let mut reader = reader.take(MAX_INPUT_BYTES - total + 1);
            let mut output = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staged)
                .await?;
            total += tokio::io::copy(&mut reader, &mut output).await?;
            if total > MAX_INPUT_BYTES {
                return Err(ArchiveError::Invalid(
                    "input group exceeds 8 GiB scratch limit; reduce policy max_files".into(),
                ));
            }
            output.flush().await?;
        }

        let mut command = tokio::process::Command::new(&self.binary);
        command
            .args(["c", "--single-file-archive", "--remove-path-prefix"])
            .arg(&input_dir)
            .args(["--remove-leading-slash", "--normalize-paths"])
            .arg(&output_dir)
            .arg(&input_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn()?;
        let mut stderr = child.stderr.take().expect("stderr is piped");
        // Drain diagnostics without allowing a noisy subprocess to consume memory.
        let read_stderr = async {
            let mut diagnostic = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let n = stderr.read(&mut buffer).await?;
                if n == 0 {
                    break;
                }
                let keep = n.min(65536usize.saturating_sub(diagnostic.len()));
                diagnostic.extend_from_slice(&buffer[..keep]);
            }
            Ok::<_, std::io::Error>(diagnostic)
        };
        let (status, diagnostic) = tokio::try_join!(child.wait(), read_stderr)?;
        if !status.success() {
            return Err(ArchiveError::Compression(format!(
                "{status}: {}",
                String::from_utf8_lossy(&diagnostic)
            )));
        }
        let mut entries = tokio::fs::read_dir(&output_dir).await?;
        let archive = entries
            .next_entry()
            .await?
            .ok_or_else(|| ArchiveError::Compression("no archive produced".into()))?;
        if !archive.file_type().await?.is_file() || entries.next_entry().await?.is_some() {
            return Err(ArchiveError::Compression(
                "expected exactly one archive file".into(),
            ));
        }
        let size = archive.metadata().await?.len();
        if size == 0 || size > MAX_ARCHIVE_BYTES {
            return Err(ArchiveError::Compression(
                "archive must be nonempty and at most 5 GiB".into(),
            ));
        }
        destination
            .put_file(&input.archive_bucket, &archive_path, &archive.path())
            .await?;
        Ok(TaskResult {
            archive_path,
            archive_size_bytes: size as i64,
            error: String::new(),
            created_at: metalog_timeutil::epoch_nanos(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(inputs: &[(usize, &str, &str)]) -> Vec<String> {
        staging_names(inputs).unwrap()
    }

    #[test]
    fn inputs_are_staged_at_bucket_and_key() {
        let long = format!("{}.jsonl", "日本語".repeat(27) + &"x".repeat(5));
        assert_eq!(long.len(), NAME_MAX - 1);
        assert_eq!(
            names(&[
                (0, "input-one", "logs/host-a/app.log"),
                (1, "input-two", "logs/host-a/app.log"),
                (2, "input-one", &long),
            ]),
            [
                "input-one/logs/host-a/app.log".to_owned(),
                "input-two/logs/host-a/app.log".to_owned(),
                format!("input-one/{long}"),
            ]
        );
    }

    #[test]
    fn unsafe_locations_keep_the_flat_name() {
        let long = "y".repeat(NAME_MAX + 1);
        assert_eq!(
            names(&[
                (0, "bucket", "/abs/app.log"),
                (1, "bucket", "a//app.log"),
                (2, "bucket", "a/./app.log"),
                (3, "bucket", "../app.log"),
                (4, "bucket", "a\\b.log"),
                (5, "", "app.log"),
                (6, "bucket", &format!("dir/{long}")),
            ]),
            [
                "0000_app.log".to_owned(),
                "0001_app.log".to_owned(),
                "0002_app.log".to_owned(),
                "0003_app.log".to_owned(),
                "0004_a\\b.log".to_owned(),
                "0005_app.log".to_owned(),
                format!("0006_{}", &long[long.len() - 240..]),
            ]
        );
    }

    #[test]
    fn a_key_another_input_uses_as_a_directory_keeps_the_flat_name() {
        assert_eq!(
            names(&[(0, "bucket", "logs/app"), (1, "bucket", "logs/app/part-1")]),
            ["0000_app", "bucket/logs/app/part-1"]
        );
    }

    #[test]
    fn a_flat_name_cannot_replace_a_bucket_directory() {
        let error = staging_names(&[(0, "bucket", "a//0001_x"), (1, "0000_0001_x", "y")]);
        assert!(matches!(error, Err(ArchiveError::Invalid(_))), "{error:?}");
    }

    #[test]
    fn a_key_without_a_basename_is_rejected() {
        let error = staging_names(&[(0, "bucket", "logs/")]);
        assert!(matches!(error, Err(ArchiveError::Invalid(_))), "{error:?}");
    }
}
