//! Opt-in, post-command repair. Never infer paths from shell command text.
#[cfg(all(test, target_os = "linux"))]
mod tests;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileSharedPermissions {
    roots: Vec<PathBuf>,
    group_gid: u32,
    #[serde(default)]
    exclude: Vec<PathBuf>,
}

#[derive(Clone, Debug)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) struct SharedPermissions {
    roots: Vec<PathBuf>,
    group_gid: u32,
    exclude: Vec<PathBuf>,
}

fn absolute_clean(base: &Path, path: &Path) -> anyhow::Result<PathBuf> {
    if path.as_os_str().is_empty() {
        bail!("shared_permissions paths must not be empty");
    }
    let mut result = PathBuf::new();
    for part in base.join(path).components() {
        match part {
            Component::ParentDir => {
                result.pop();
            }
            Component::CurDir => {}
            _ => result.push(part),
        }
    }
    Ok(result)
}

impl SharedPermissions {
    pub(crate) fn validate(
        raw: FileSharedPermissions,
        base: &Path,
        workspace: &Path,
        private: Vec<PathBuf>,
    ) -> anyhow::Result<Self> {
        if !cfg!(target_os = "linux") {
            bail!("shared_permissions requires Linux and /proc/self/fd");
        }
        if raw.roots.is_empty() {
            bail!("shared_permissions requires nonempty roots");
        }
        #[cfg(target_os = "linux")]
        linux::validate_group(raw.group_gid)?;
        let roots = raw
            .roots
            .iter()
            .map(|p| absolute_clean(base, p))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut exclude = raw
            .exclude
            .iter()
            .map(|p| absolute_clean(base, p))
            .collect::<anyhow::Result<Vec<_>>>()?;
        if exclude
            .iter()
            .any(|p| !roots.iter().any(|root| p.starts_with(root)))
        {
            bail!("shared_permissions exclusions must be within a configured root");
        }
        for path in private {
            exclude.push(absolute_clean(base, &path)?);
        }
        for (index, root) in roots.iter().enumerate() {
            if root == workspace || !root.starts_with(workspace) {
                bail!("shared_permissions roots must be strictly inside workspace");
            }
            if roots[..index]
                .iter()
                .any(|p| root.starts_with(p) || p.starts_with(root))
            {
                bail!("shared_permissions roots must not overlap");
            }
            if exclude.iter().any(|p| root.starts_with(p)) {
                bail!("shared_permissions root is inside an excluded/private path");
            }
            // Missing build roots are allowed. Existing components must not be
            // symlinks, including ancestors; runtime traversal enforces this too.
            let mut current = PathBuf::new();
            for part in root.components() {
                current.push(part);
                match std::fs::symlink_metadata(&current) {
                    Ok(meta) if meta.is_dir() && !meta.file_type().is_symlink() => {}
                    Ok(_) => bail!(
                        "shared_permissions root components must be directories, never symlinks"
                    ),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                    Err(e) => return Err(e).context("shared_permissions root validation failed"),
                }
            }
        }
        Ok(Self {
            roots,
            group_gid: raw.group_gid,
            exclude,
        })
    }

    pub(crate) fn repair(&self) -> Result<(), String> {
        #[cfg(target_os = "linux")]
        {
            linux::repair(self)
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err("shared_permissions requires Linux".into())
        }
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::ffi::{CString, OsStr};
    use std::fs::File;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    pub(super) fn validate_group(gid: u32) -> anyhow::Result<()> {
        let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        if count < 0 {
            return Err(io::Error::last_os_error()).context("getgroups failed");
        }
        let mut groups = vec![0; count as usize];
        if unsafe { libc::getgroups(count, groups.as_mut_ptr()) } < 0 {
            return Err(io::Error::last_os_error()).context("getgroups failed");
        }
        if gid != unsafe { libc::getegid() } && !groups.contains(&gid) {
            bail!("shared_permissions.group_gid must be a service group");
        }
        Ok(())
    }

    // O_PATH pins even mode-000 files without opening devices or blocking on
    // FIFOs. NOFOLLOW applies to every component, starting at the real root.
    fn open_at(parent: &File, name: &OsStr) -> io::Result<File> {
        let name = CString::new(name.as_bytes())?;
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(fd) })
    }

    fn open_root(path: &Path) -> io::Result<Option<File>> {
        let mut file = File::open("/")?;
        for part in path.components() {
            if let Component::Normal(name) = part {
                file = match open_at(&file, name) {
                    Ok(file) => file,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(e) => return Err(e),
                };
                if !file.metadata()?.is_dir() {
                    return Err(io::Error::other(
                        "root component is no longer a directory (or is a symlink)",
                    ));
                }
            }
        }
        Ok(Some(file))
    }

    // With an extended access ACL, chmod changes the mask, not group::.
    // Restore both so the owning shared group actually gains access. Keep all
    // named entries and default ACLs. Linux ACL xattrs use LE version + entries.
    fn repair_group_acl(path: &CString, required: u16) -> io::Result<()> {
        let size = unsafe {
            libc::getxattr(
                path.as_ptr(),
                c"system.posix_acl_access".as_ptr(),
                std::ptr::null_mut(),
                0,
            )
        };
        if size < 0 {
            let error = io::Error::last_os_error();
            return if matches!(error.raw_os_error(), Some(libc::ENODATA | libc::EOPNOTSUPP)) {
                Ok(())
            } else {
                Err(error)
            };
        }
        if size > 65_536 {
            return Err(io::Error::other("POSIX access ACL is too large"));
        }
        let mut acl = vec![0u8; size as usize];
        let read = unsafe {
            libc::getxattr(
                path.as_ptr(),
                c"system.posix_acl_access".as_ptr(),
                acl.as_mut_ptr().cast(),
                acl.len(),
            )
        };
        if read < 0 {
            return Err(io::Error::last_os_error());
        }
        acl.truncate(read as usize);
        if acl.len() < 4 || acl[..4] != 2u32.to_le_bytes() || !(acl.len() - 4).is_multiple_of(8) {
            return Err(io::Error::other("invalid POSIX access ACL"));
        }
        let mut changed = false;
        for entry in acl[4..].as_chunks_mut::<8>().0 {
            let tag = u16::from_le_bytes([entry[0], entry[1]]);
            if tag == 0x04 || tag == 0x10 {
                let old = u16::from_le_bytes([entry[2], entry[3]]);
                let new = old | required;
                entry[2..4].copy_from_slice(&new.to_le_bytes());
                changed |= new != old;
            }
        }
        if changed
            && unsafe {
                libc::setxattr(
                    path.as_ptr(),
                    c"system.posix_acl_access".as_ptr(),
                    acl.as_ptr().cast(),
                    acl.len(),
                    0,
                )
            } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    struct Repair<'a> {
        policy: &'a SharedPermissions,
        uid: u32,
        failures: usize,
        details: Vec<String>,
    }

    impl Repair<'_> {
        fn failure(&mut self, path: &Path, error: impl std::fmt::Display) {
            self.failures += 1;
            if self.details.len() < 8 {
                self.details.push(format!("{}: {error}", path.display()));
            }
        }

        fn visit(&mut self, file: File, path: &Path, device: u64, depth: usize) -> io::Result<()> {
            if self.policy.exclude.iter().any(|p| path.starts_with(p)) {
                return Ok(());
            }
            let meta = file.metadata()?;
            if meta.dev() != device || !(meta.is_file() || meta.is_dir()) {
                return Ok(());
            }
            if depth > 256 {
                return Err(io::Error::other("directory depth limit exceeded"));
            }
            let descriptor_path = format!("/proc/self/fd/{}", file.as_raw_fd());
            // Skip hard-linked regular files: another name may be in a private
            // or unconfigured tree. Never chown or remove existing ACLs.
            if meta.uid() == self.uid
                && meta.gid() == self.policy.group_gid
                && (meta.is_dir() || meta.nlink() == 1)
            {
                let mode = meta.mode() & 0o7777;
                let repaired = mode | if meta.is_dir() { 0o2070 } else { 0o060 };
                if repaired != mode {
                    let current = file.metadata()?;
                    if current.dev() != meta.dev()
                        || current.ino() != meta.ino()
                        || current.uid() != self.uid
                        || current.gid() != self.policy.group_gid
                        || (current.is_file() && current.nlink() != 1)
                    {
                        return Err(io::Error::other("file identity or ownership changed"));
                    }
                    // fchmod does not accept O_PATH. The proc descriptor link
                    // addresses the pinned inode, never the mutable entry name.
                    let repaired =
                        (current.mode() & 0o7777) | if current.is_dir() { 0o2070 } else { 0o060 };
                    let proc_path = CString::new(descriptor_path.as_bytes())?;
                    if unsafe { libc::chmod(proc_path.as_ptr(), repaired as libc::mode_t) } != 0 {
                        self.failure(path, io::Error::last_os_error());
                    }
                }
                let proc_path = CString::new(descriptor_path.as_bytes())?;
                if let Err(error) = repair_group_acl(&proc_path, if meta.is_dir() { 7 } else { 6 })
                {
                    self.failure(path, error);
                }
            }
            if meta.is_dir() {
                for entry in std::fs::read_dir(&descriptor_path)? {
                    let entry = entry?;
                    let child_path = path.join(entry.file_name());
                    if self
                        .policy
                        .exclude
                        .iter()
                        .any(|p| child_path.starts_with(p))
                    {
                        continue;
                    }
                    let result = open_at(&file, &entry.file_name())
                        .and_then(|child| self.visit(child, &child_path, device, depth + 1));
                    if let Err(e) = result {
                        // Concurrent deletion is ordinary during builds.
                        if e.kind() != io::ErrorKind::NotFound {
                            self.failure(&child_path, e);
                        }
                    }
                }
            }
            Ok(())
        }
    }

    pub(super) fn repair(policy: &SharedPermissions) -> Result<(), String> {
        let mut repair = Repair {
            policy,
            uid: unsafe { libc::geteuid() },
            failures: 0,
            details: Vec::new(),
        };
        for root in &policy.roots {
            let result = open_root(root).and_then(|file| match file {
                Some(file) => {
                    let dev = file.metadata()?.dev();
                    repair.visit(file, root, dev, 0)
                }
                None => Ok(()),
            });
            if let Err(e) = result {
                repair.failure(root, e);
            }
        }
        if repair.failures == 0 {
            Ok(())
        } else {
            Err(format!(
                "shared permission repair: {} failure(s): {}",
                repair.failures,
                repair.details.join("; ")
            ))
        }
    }

    #[test]
    fn different_service_uid_never_changes_files() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        std::fs::write(&path, "data").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        let policy = SharedPermissions {
            roots: vec![],
            group_gid: unsafe { libc::getegid() },
            exclude: vec![],
        };
        let file = File::open(&path).unwrap();
        let device = file.metadata().unwrap().dev();
        Repair {
            policy: &policy,
            uid: unsafe { libc::geteuid() }.wrapping_add(1),
            failures: 0,
            details: vec![],
        }
        .visit(file, &path, device, 0)
        .unwrap();
        assert_eq!(std::fs::metadata(path).unwrap().mode() & 0o777, 0o640);
    }
}
