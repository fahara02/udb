//! `udb file …`: upload, download and list files through the broker's storage
//! service, with the saved sign-in or a token.
//!
//! An upload is the service's own flow: register, `PUT` the bytes to the signed
//! link, finalize. A download streams the bytes through the broker into a
//! temporary file that takes the chosen name only when its size and checksum
//! are right. The name the server holds never decides where anything is written.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use tonic::Request;
use tonic::transport::Channel;
use udb::proto::udb::core::storage::entity::v1 as entity_pb;
use udb::proto::udb::core::storage::services::v1 as storage_pb;
use udb::proto::udb::core::storage::services::v1::storage_service_client::StorageServiceClient;

use super::authz_cli::with_metadata;
use super::broker_connect::{auth_target, connect};
use super::saved_login;
use super::vault_cli::{Words, first_set, refused, run_to_exit};

pub(super) const USAGE: &str = "\
udb file upload <path> [--name <filename>] [--content-type <type>] [--file-type <type>] [--owner <user id>]
udb file download <file id> --out <path> [--force]
udb file list [--prefix <filename start>] [--owner <user id>]
Every command takes --tenant <id> and --project <id>; `udb login` or UDB_TENANT_ID
and UDB_PROJECT_ID set them once.";

/// The bytes asked for in one download message; below the message size limit.
const DOWNLOAD_CHUNK_BYTES: i32 = 1 << 20;

/// How a recorded checksum says which function made it.
const CHECKSUM_PREFIX: &str = "sha256:";

struct Files {
    client: StorageServiceClient<Channel>,
    tenant: String,
    project: String,
}

impl Files {
    async fn open(tenant: &str, project: &str) -> Result<Self, String> {
        saved_login::activate().await?;
        let saved = saved_login::active();
        let tenant = first_set(
            tenant,
            "UDB_TENANT_ID",
            saved.map(|login| login.tenant_id.as_str()),
        );
        if tenant.is_empty() {
            return Err(
                "no tenant: run `udb login`, or give --tenant <id> (UDB_TENANT_ID)".to_string(),
            );
        }
        let project = first_set(
            project,
            "UDB_PROJECT_ID",
            saved.map(|login| login.project_id.as_str()),
        );
        let channel = connect(&auth_target()).await?;
        Ok(Self {
            client: StorageServiceClient::new(channel),
            tenant,
            project,
        })
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = with_metadata(message);
        for (header, value) in [
            ("x-tenant-id", &self.tenant),
            ("x-udb-project-id", &self.project),
        ] {
            if !value.is_empty()
                && let Ok(value) = value.parse()
            {
                request.metadata_mut().insert(header, value);
            }
        }
        request
    }

    async fn upload(&mut self, path: &Path, words: &Words) -> Result<String, String> {
        let shown = path.display();
        let metadata = std::fs::metadata(path).map_err(|err| format!("{shown}: {err}"))?;
        if !metadata.is_file() {
            return Err(format!("{shown} is not a file"));
        }
        let filename = match words.get("--name") {
            "" => path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| {
                    format!("{shown} has a name that is not text; give one with --name")
                })?
                .to_string(),
            name => name.to_string(),
        };
        let (size, digest) = digest_file(path)?;
        let size_bytes = i64::try_from(size).map_err(|_| format!("{shown} is too large"))?;
        let content_type = words.get("--content-type").to_string();

        let request = self.request(storage_pb::RegisterUploadRequest {
            tenant_id: self.tenant.clone(),
            project_id: self.project.clone(),
            filename,
            content_type: content_type.clone(),
            file_type: words.get("--file-type").to_string(),
            size_bytes,
            owner_user_id: words.get("--owner").to_string(),
            ..Default::default()
        });
        let registered = self
            .client
            .register_upload(request)
            .await
            .map_err(refused)?
            .into_inner();
        let file_id = registered.file_id;
        // The record stays PENDING when anything below fails; say which one.
        let pending = |problem: String| {
            format!("{problem}\nThe upload is not finished; the file record {file_id} is PENDING.")
        };
        if registered.upload_url.is_empty() {
            return Err(pending(format!(
                "the broker gave no upload link: {}",
                registered
                    .error
                    .map(|error| error.message)
                    .unwrap_or_else(|| "no reason given".to_string())
            )));
        }
        put_file(&registered.upload_url, path, size, &content_type)
            .await
            .map_err(pending)?;
        if digest_file(path)? != (size, digest.clone()) {
            return Err(pending(format!(
                "{shown} changed while it was being uploaded"
            )));
        }

        let checksum = format!("{CHECKSUM_PREFIX}{digest}");
        let request = self.request(storage_pb::FinalizeUploadRequest {
            tenant_id: self.tenant.clone(),
            file_id: file_id.clone(),
            size_bytes,
            checksum: Some(checksum.clone()),
            ..Default::default()
        });
        let finalized = self
            .client
            .finalize_upload(request)
            .await
            .map_err(|status| pending(refused(status)))?
            .into_inner();
        let file = finalized.file.ok_or_else(|| {
            pending(
                finalized
                    .error
                    .map(|error| error.message)
                    .unwrap_or_else(|| "the broker returned no file".to_string()),
            )
        })?;
        if file.size_bytes != size_bytes || file.checksum != checksum {
            return Err(format!(
                "the broker records {} byte(s) and checksum '{}' for file {file_id}, but {shown} \
                 has {size_bytes} byte(s) and '{checksum}'",
                file.size_bytes,
                printable(&file.checksum)
            ));
        }
        Ok(format!("Uploaded {file_id}: {size} byte(s), {checksum}"))
    }

    async fn download(&mut self, file_id: &str, out: &Path, force: bool) -> Result<String, String> {
        // Refused before anything is read from the broker.
        check_target(out, force)?;
        let request = self.request(storage_pb::GetFileRequest {
            tenant_id: self.tenant.clone(),
            file_id: file_id.to_string(),
        });
        let answer = self
            .client
            .get_file(request)
            .await
            .map_err(refused)?
            .into_inner();
        let file = answer.file.ok_or_else(|| {
            answer
                .error
                .map(|error| error.message)
                .unwrap_or_else(|| format!("no file {file_id}"))
        })?;

        let mut name = out.as_os_str().to_os_string();
        name.push(format!(".{}.udb-part", uuid::Uuid::new_v4()));
        let partial = PathBuf::from(name);
        let result = match self.receive(file_id, &partial).await {
            Ok((size, digest)) => verify(&file, size, &digest)
                .and_then(|note| place(&partial, out, force).map(|()| (size, note))),
            Err(err) => Err(err),
        };
        // Gone already when it was renamed into place.
        let _ = std::fs::remove_file(&partial);
        let (size, note) = result?;
        Ok(format!(
            "Written {} byte(s) to {}. {note}",
            size,
            out.display()
        ))
    }

    /// Stream a file into `partial`; its size and SHA-256.
    async fn receive(&mut self, file_id: &str, partial: &Path) -> Result<(u64, String), String> {
        let request = self.request(storage_pb::DownloadFileRequest {
            tenant_id: self.tenant.clone(),
            file_id: file_id.to_string(),
            chunk_size_bytes: Some(DOWNLOAD_CHUNK_BYTES),
        });
        let mut stream = self
            .client
            .download_file(request)
            .await
            .map_err(refused)?
            .into_inner();
        let failed = |err: std::io::Error| format!("{}: {err}", partial.display());
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(partial)
            .map_err(failed)?;
        let (mut size, mut hasher) = (0u64, Sha256::new());
        while let Some(chunk) = stream.message().await.map_err(refused)? {
            file.write_all(&chunk.data).map_err(failed)?;
            hasher.update(&chunk.data);
            size += chunk.data.len() as u64;
        }
        file.sync_all().map_err(failed)?;
        Ok((size, format!("{:x}", hasher.finalize())))
    }

    async fn list(&mut self, prefix: &str, owner: &str) -> Result<String, String> {
        let (mut lines, mut page_token) = (Vec::new(), String::new());
        loop {
            let request = self.request(storage_pb::ListFilesRequest {
                tenant_id: self.tenant.clone(),
                filename_prefix: prefix.to_string(),
                owner_user_id: owner.to_string(),
                page_size: 200,
                page_token,
                ..Default::default()
            });
            let page = self
                .client
                .list_files(request)
                .await
                .map_err(refused)?
                .into_inner();
            if let Some(error) = page.error {
                return Err(error.message);
            }
            for file in page.files {
                let status = entity_pb::FileStatus::try_from(file.status)
                    .map(|status| status.as_str_name())
                    .unwrap_or("unknown");
                lines.push(format!(
                    "{}\t{}\t{}\t{}",
                    printable(&file.file_id),
                    file.size_bytes,
                    status.trim_start_matches("FILE_STATUS_"),
                    printable(&file.filename)
                ));
            }
            page_token = page.next_page_token;
            if page_token.is_empty() {
                break;
            }
        }
        if lines.is_empty() {
            return Ok("No files.".to_string());
        }
        Ok(lines.join("\n"))
    }
}

/// A server's text for a terminal: control characters are shown, not obeyed.
fn printable(text: &str) -> String {
    text.chars()
        .flat_map(|c| {
            if c.is_control() {
                c.escape_default().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect()
}

/// The size and SHA-256 (hex) of a file.
fn digest_file(path: &Path) -> Result<(u64, String), String> {
    let failed = |err: std::io::Error| format!("{}: {err}", path.display());
    let mut file = std::fs::File::open(path).map_err(failed)?;
    let (mut size, mut hasher) = (0u64, Sha256::new());
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(failed)?;
        if read == 0 {
            return Ok((size, format!("{:x}", hasher.finalize())));
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
}

/// `PUT` the file to the signed link. The link holds access rights, so it is
/// never printed.
#[cfg(feature = "http-client")]
async fn put_file(url: &str, path: &Path, size: u64, content_type: &str) -> Result<(), String> {
    let file = std::fs::File::open(path).map_err(|err| format!("{}: {err}", path.display()))?;
    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|err| format!("http client: {err}"))?;
    let mut request = client
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, size)
        .body(reqwest::Body::from(tokio::fs::File::from_std(file)));
    if !content_type.is_empty() {
        request = request.header(reqwest::header::CONTENT_TYPE, content_type);
    }
    let response = request.send().await.map_err(|err| {
        format!(
            "the bytes could not be sent to the object store: {}",
            err.without_url()
        )
    })?;
    if !response.status().is_success() {
        return Err(format!("the object store answered {}", response.status()));
    }
    Ok(())
}

#[cfg(not(feature = "http-client"))]
async fn put_file(_: &str, _: &Path, _: u64, _: &str) -> Result<(), String> {
    Err("this udb build has no HTTP client, so it cannot upload".to_string())
}

/// Whether the download may take the name `out`.
fn check_target(out: &Path, force: bool) -> Result<(), String> {
    match std::fs::symlink_metadata(out) {
        Ok(found) if found.is_dir() => Err(format!("{} is a folder", out.display())),
        Ok(_) if !force => Err(format!(
            "{} exists; give --force to replace it",
            out.display()
        )),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("{}: {err}", out.display())),
    }
}

/// Compare what arrived with what the broker records; what was checked.
fn verify(file: &entity_pb::File, size: u64, digest: &str) -> Result<String, String> {
    if u64::try_from(file.size_bytes) != Ok(size) {
        return Err(format!(
            "{size} byte(s) arrived, but the file is recorded with {}; nothing was written",
            file.size_bytes
        ));
    }
    match file.checksum.strip_prefix(CHECKSUM_PREFIX) {
        Some(recorded) if recorded.eq_ignore_ascii_case(digest) => {
            Ok("Size and SHA-256 are as recorded.".to_string())
        }
        Some(_) => Err(
            "the bytes that arrived do not have the recorded SHA-256; nothing was written"
                .to_string(),
        ),
        None if file.checksum.is_empty() => {
            Ok("Only the size was checked: no checksum is recorded for this file.".to_string())
        }
        None => Ok(format!(
            "Only the size was checked: the recorded checksum '{}' does not start with \
             '{CHECKSUM_PREFIX}'.",
            printable(&file.checksum)
        )),
    }
}

/// Give the finished file its name. Without `force` a file that appeared in the
/// meantime is not replaced.
fn place(partial: &Path, out: &Path, force: bool) -> Result<(), String> {
    let placed = if force {
        std::fs::rename(partial, out)
    } else {
        match std::fs::hard_link(partial, out) {
            Err(err) if err.kind() != std::io::ErrorKind::AlreadyExists => {
                // A file system without hard links: copy into a name taken now.
                copy_new(partial, out)
            }
            linked => linked,
        }
    };
    placed.map_err(|err| format!("{}: {err}", out.display()))
}

/// Copy to a name that must be free; half a copy is removed again.
fn copy_new(partial: &Path, out: &Path) -> std::io::Result<()> {
    let mut source = std::fs::File::open(partial)?;
    let mut target = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(out)?;
    let copied = std::io::copy(&mut source, &mut target).and_then(|_| target.sync_all());
    if copied.is_err() {
        drop(target);
        let _ = std::fs::remove_file(out);
    }
    copied
}

pub(crate) fn run_file_command(args: &[String]) -> i32 {
    let words = match Words::parse(
        args,
        &[
            "--tenant",
            "--project",
            "--name",
            "--content-type",
            "--file-type",
            "--owner",
            "--out",
            "--prefix",
        ],
        &["--force"],
    ) {
        Ok(words) => words,
        Err(err) => {
            eprintln!("udb file: {err}\n\n{USAGE}");
            return 2;
        }
    };
    let parts: Vec<&str> = words.words.iter().map(String::as_str).collect();
    let complete = match parts.as_slice() {
        ["upload", _] | ["list"] => true,
        ["download", _] => !words.get("--out").is_empty(),
        _ => false,
    };
    if !complete {
        eprintln!("{USAGE}");
        return 2;
    }
    run_to_exit("udb file", run(&parts, &words))
}

async fn run(parts: &[&str], words: &Words) -> Result<String, String> {
    let mut files = Files::open(words.get("--tenant"), words.get("--project")).await?;
    match parts {
        ["upload", path] => files.upload(Path::new(path), words).await,
        ["download", file_id] => {
            files
                .download(file_id, Path::new(words.get("--out")), words.has("--force"))
                .await
        }
        _ => {
            files
                .list(words.get("--prefix"), words.get("--owner"))
                .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("udb-file-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("folder");
        dir
    }

    #[test]
    fn a_download_is_checked_against_the_record() {
        let recorded = |size_bytes: i64, checksum: &str| entity_pb::File {
            size_bytes,
            checksum: checksum.to_string(),
            ..Default::default()
        };
        assert!(verify(&recorded(3, "sha256:AB"), 3, "ab").is_ok());
        assert!(verify(&recorded(3, "sha256:ab"), 3, "cd").is_err());
        assert!(verify(&recorded(4, ""), 3, "ab").is_err());
        let unchecked = verify(&recorded(3, ""), 3, "ab").expect("size only");
        assert!(unchecked.starts_with("Only the size"), "{unchecked}");
    }

    #[test]
    fn a_download_never_replaces_a_file_without_force() {
        let dir = folder();
        let (partial, out) = (dir.join("part"), dir.join("out"));
        std::fs::write(&partial, b"new").expect("write");
        std::fs::write(&out, b"old").expect("write");
        assert!(check_target(&out, false).is_err());
        assert!(place(&partial, &out, false).is_err());
        assert_eq!(std::fs::read(&out).expect("read"), b"old");
        assert!(check_target(&out, true).is_ok());
        place(&partial, &out, true).expect("replace");
        assert_eq!(std::fs::read(&out).expect("read"), b"new");
        assert!(check_target(&dir, true).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_copy_takes_only_a_free_name() {
        let dir = folder();
        let (partial, out) = (dir.join("part"), dir.join("out"));
        std::fs::write(&partial, b"new").expect("write");
        copy_new(&partial, &out).expect("copy");
        assert_eq!(std::fs::read(&out).expect("read"), b"new");
        assert!(copy_new(&partial, &out).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn digest_and_printable_text() {
        let dir = folder();
        let path = dir.join("abc");
        std::fs::write(&path, b"abc").expect("write");
        let (size, digest) = digest_file(&path).expect("digest");
        assert_eq!(size, 3);
        assert_eq!(
            digest,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(printable("a\u{1b}[2Jb"), "a\\u{1b}[2Jb");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
