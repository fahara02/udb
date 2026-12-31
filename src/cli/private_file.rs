//! Files that hold a secret: created owner-only, never overwritten, and refused
//! on read when anyone else can open them. Unix uses mode 0600; Windows drops
//! the inherited access list and grants the current user alone.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Create `path` empty, readable and writable by the owner only. Refuses an
/// existing path (a symlink included).
pub(crate) fn create_new(path: &Path) -> Result<File, String> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(path)
        .map_err(|err| format!("create private file {}: {err}", path.display()))?;
    #[cfg(windows)]
    {
        // Restricted before anything is written into it.
        if let Err(err) = windows_acl::restrict(path) {
            drop(file);
            let _ = fs::remove_file(path);
            return Err(err);
        }
    }
    Ok(file)
}

/// Write `bytes` to `path` in one step: a same-directory temporary file is
/// hard-linked into place, so an existing file is never overwritten and a
/// partly written secret is never visible.
pub(crate) fn publish(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".{}.tmp", uuid::Uuid::new_v4()));
    let tmp = PathBuf::from(name);
    let result = (|| -> Result<(), String> {
        let mut file = create_new(&tmp)?;
        file.write_all(bytes)
            .map_err(|_| "cannot write private output")?;
        file.sync_all().map_err(|_| "cannot sync private output")?;
        drop(file);
        fs::hard_link(&tmp, path)
            .map_err(|_| "private output already exists or could not be published")?;
        #[cfg(unix)]
        {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(|_| "cannot sync private output directory")?;
        }
        Ok(())
    })();
    let _ = fs::remove_file(&tmp);
    result
}

/// Write `bytes` to `path` in one step, replacing the file that is there: a reader
/// sees the old content or the new, never a part.
pub(crate) fn replace(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".{}.tmp", uuid::Uuid::new_v4()));
    let tmp = PathBuf::from(name);
    let result = (|| {
        let mut file = create_new(&tmp)?;
        file.write_all(bytes)
            .and_then(|()| file.sync_all())
            .map_err(|err| format!("cannot write {}: {err}", tmp.display()))?;
        drop(file);
        fs::rename(&tmp, path).map_err(|err| format!("cannot write {}: {err}", path.display()))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Refuse anything but a regular file that only its owner can read.
pub(crate) fn check(path: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(path).map_err(|_| "protected file is unavailable")?;
    if !meta.file_type().is_file() {
        return Err("protected file must be a regular file without a symlink".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err("protected file must have owner-only permissions".into());
        }
    }
    #[cfg(windows)]
    windows_acl::check(path)?;
    Ok(())
}

/// Whether the DACL of an SDDL string allows nobody but `sid`, the system and
/// the local administrators. A missing or null DACL allows everyone.
#[cfg_attr(not(windows), allow(dead_code))]
fn sddl_is_owner_only(sddl: &str, sid: &str) -> bool {
    let Some(start) = sddl.find("D:") else {
        return false;
    };
    let mut rest = &sddl[start + 2..];
    if rest.starts_with("NO_ACCESS_CONTROL") {
        return false;
    }
    // Flags such as `PAI` precede the first entry.
    rest = rest.trim_start_matches(|c: char| c.is_ascii_uppercase());
    while let Some(entry) = rest.strip_prefix('(') {
        let Some(end) = entry.find(')') else {
            return false;
        };
        let fields: Vec<&str> = entry[..end].split(';').collect();
        if fields.len() < 6 {
            return false;
        }
        // Deny entries only narrow access.
        if fields[0] != "D" {
            let trustee = fields[5];
            let administrator = trustee == "LA" && sid.ends_with("-500");
            if !(trustee == sid || trustee == "SY" || trustee == "BA" || administrator) {
                return false;
            }
        }
        rest = &entry[end + 1..];
    }
    true
}

#[cfg(windows)]
mod windows_acl {
    use std::path::{Path, PathBuf};
    use std::process::Command;

    /// A tool of the Windows installation, not whatever PATH names first.
    fn system_tool(name: &str) -> PathBuf {
        PathBuf::from(std::env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into()))
            .join("System32")
            .join(name)
    }

    fn current_sid() -> Result<String, String> {
        let output = Command::new(system_tool("whoami.exe"))
            .args(["/user", "/fo", "csv", "/nh"])
            .output()
            .map_err(|err| format!("run whoami: {err}"))?;
        String::from_utf8_lossy(&output.stdout)
            .split('"')
            .find(|part| part.starts_with("S-1-"))
            .map(str::to_string)
            .ok_or_else(|| "whoami returned no user SID".to_string())
    }

    /// `canonicalize` yields `\\?\C:\...`, which `icacls` does not accept.
    fn plain(path: &Path) -> PathBuf {
        let text = path.to_string_lossy();
        match text.strip_prefix(r"\\?\") {
            Some(rest) if rest.as_bytes().get(1) == Some(&b':') => PathBuf::from(rest),
            _ => path.to_path_buf(),
        }
    }

    fn icacls(args: &[&std::ffi::OsStr]) -> Result<(), String> {
        let output = Command::new(system_tool("icacls.exe"))
            .args(args)
            .output()
            .map_err(|err| format!("run icacls: {err}"))?;
        if output.status.success() {
            Ok(())
        } else {
            Err(format!(
                "icacls failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ))
        }
    }

    pub(super) fn restrict(path: &Path) -> Result<(), String> {
        let grant = format!("*{}:F", current_sid()?);
        let path = plain(path);
        icacls(&[
            path.as_os_str(),
            "/inheritance:r".as_ref(),
            "/grant:r".as_ref(),
            grant.as_ref(),
        ])
    }

    pub(super) fn check(path: &Path) -> Result<(), String> {
        let saved = std::env::temp_dir().join(format!("udb-acl-{}.txt", uuid::Uuid::new_v4()));
        let path = plain(path);
        let result = icacls(&[path.as_os_str(), "/save".as_ref(), saved.as_os_str()])
            .and_then(|()| std::fs::read(&saved).map_err(|err| format!("read the ACL: {err}")));
        let _ = std::fs::remove_file(&saved);
        // `/save` writes UTF-16LE: the file name, then its SDDL.
        let units: Vec<u16> = result?
            .chunks_exact(2)
            .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
            .collect();
        let text = String::from_utf16_lossy(&units);
        let sddl = text
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with("D:"))
            .unwrap_or_default();
        if super::sddl_is_owner_only(sddl, &current_sid()?) {
            Ok(())
        } else {
            Err("protected file must be readable by its owner only (icacls /inheritance:r)".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{check, publish, sddl_is_owner_only};

    #[test]
    fn only_the_owner_the_system_and_administrators_may_be_allowed() {
        let me = "S-1-5-21-1-2-3-1001";
        for sddl in [
            "D:PAI(A;;FA;;;S-1-5-21-1-2-3-1001)",
            "D:(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;S-1-5-21-1-2-3-1001)",
            "D:PAI(D;;FA;;;WD)(A;;FA;;;S-1-5-21-1-2-3-1001)S:AI",
        ] {
            assert!(sddl_is_owner_only(sddl, me), "{sddl}");
        }
        for sddl in [
            "D:AI(A;;FA;;;S-1-5-21-1-2-3-1001)(A;ID;FR;;;BU)",
            "D:(A;;FR;;;WD)",
            "D:(A;;FA;;;S-1-5-21-1-2-3-1002)",
            "D:(A;;FA;;;LA)",
            "D:NO_ACCESS_CONTROL",
            "",
        ] {
            assert!(!sddl_is_owner_only(sddl, me), "{sddl}");
        }
        assert!(sddl_is_owner_only("D:(A;;FA;;;LA)", "S-1-5-21-1-2-3-500"));
    }

    #[test]
    fn a_published_secret_is_owner_only_and_never_overwritten() {
        let dir = std::env::temp_dir().join(format!("udb-private-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        let path = dir.join("secret");
        publish(&path, b"first").expect("publish");
        check(&path).expect("owner only");
        assert!(publish(&path, b"second").is_err());
        assert_eq!(std::fs::read(&path).expect("read"), b"first");
        assert_eq!(std::fs::read_dir(&dir).expect("list").count(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
