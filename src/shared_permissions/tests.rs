use super::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

fn policy(workspace: &Path, root: &str, exclude: &[&str]) -> SharedPermissions {
    SharedPermissions::validate(
        FileSharedPermissions {
            roots: vec![workspace.join(root)],
            group_gid: unsafe { libc::getegid() },
            exclude: exclude.iter().map(|p| workspace.join(p)).collect(),
        },
        workspace,
        workspace,
        vec![],
    )
    .unwrap()
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().mode() & 0o7777
}
fn chmod(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn rust_copy_new_and_existing_destinations_and_unrelated_bits() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("target");
    std::fs::create_dir(&root).unwrap();
    let source = temp.path().join("bindings");
    std::fs::write(&source, "bindings").unwrap();
    chmod(&source, 0o640);
    let new = root.join("new");
    let existing = root.join("existing");
    std::fs::write(&existing, "old").unwrap();
    chmod(&existing, 0o660);
    for dest in [&new, &existing] {
        std::fs::copy(&source, dest).unwrap();
        assert_eq!(mode(dest), 0o640);
    }
    let executable = root.join("exec");
    std::fs::write(&executable, "script").unwrap();
    chmod(&executable, 0o751);
    let unreadable = root.join("unreadable");
    std::fs::write(&unreadable, "data").unwrap();
    chmod(&unreadable, 0);
    chmod(&root, 0o2750);
    let policy = policy(temp.path(), "target", &[]);
    for _ in 0..2 {
        policy.repair().unwrap();
        assert_eq!(mode(&new), 0o660);
        assert_eq!(mode(&existing), 0o660);
        assert_eq!(mode(&executable), 0o771);
        assert_eq!(mode(&unreadable), 0o060);
        assert_eq!(mode(&root), 0o2770);
        assert_eq!(mode(&source), 0o640);
    }
}

#[test]
fn excluded_symlink_hardlink_special_and_wrong_group_entries_are_untouched() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("target");
    let private = root.join("private");
    std::fs::create_dir_all(&private).unwrap();
    let secret = private.join("secret");
    std::fs::write(&secret, "secret").unwrap();
    chmod(&secret, 0o600);
    std::fs::hard_link(&secret, root.join("hardlink")).unwrap();
    symlink(&secret, root.join("link")).unwrap();
    symlink(&private, root.join("dir-link")).unwrap();
    symlink(temp.path().join("missing"), root.join("broken")).unwrap();
    let fifo = root.join("fifo");
    let name = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let policy = policy(temp.path(), "target", &["target/private"]);
    policy.repair().unwrap();
    assert_eq!(mode(&secret), 0o600);
    assert_eq!(mode(&fifo), 0o600);
    let data = root.join("data");
    std::fs::write(&data, "data").unwrap();
    chmod(&data, 0o640);
    let mut wrong_group = policy.clone();
    wrong_group.group_gid = unsafe { libc::getegid() }.wrapping_add(1);
    wrong_group.repair().unwrap();
    assert_eq!(mode(&data), 0o640);
}

#[test]
fn missing_roots_are_allowed_but_replaced_roots_never_follow_symlinks() {
    let temp = tempfile::tempdir().unwrap();
    let policy = policy(temp.path(), "target", &[]);
    policy.repair().unwrap();
    let outside = tempfile::tempdir().unwrap();
    symlink(outside.path(), temp.path().join("target")).unwrap();
    assert!(policy.repair().unwrap_err().contains("symlink"));
}

#[test]
fn validates_scope_exclusions_and_private_state() {
    let temp = tempfile::tempdir().unwrap();
    let raw = |roots: &[&str], exclude: &[&str]| FileSharedPermissions {
        roots: roots.iter().map(|p| temp.path().join(p)).collect(),
        group_gid: unsafe { libc::getegid() },
        exclude: exclude.iter().map(|p| temp.path().join(p)).collect(),
    };
    for input in [
        raw(&[], &[]),
        raw(&["."], &[]),
        raw(&["../outside"], &[]),
        raw(&["target", "target/nested"], &[]),
        raw(&["target"], &["target"]),
        raw(&["outputs/subdir"], &[]),
    ] {
        assert!(
            SharedPermissions::validate(
                input,
                temp.path(),
                temp.path(),
                vec![temp.path().join("outputs")]
            )
            .is_err()
        );
    }
}

#[test]
fn extended_acl_repairs_owning_group_without_removing_named_or_default_entries() {
    use std::process::Command;
    if Command::new("setfacl").arg("--version").output().is_err() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("target");
    std::fs::create_dir(&root).unwrap();
    let file = root.join("data");
    std::fs::write(&file, "data").unwrap();
    chmod(&file, 0o640);
    let named_acl = format!("u:{}:r--,g::r--,m::rw-", unsafe { libc::geteuid() });
    assert!(
        Command::new("setfacl")
            .args(["-m", &named_acl])
            .arg(&file)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("setfacl")
            .args(["-d", "-m", "u::rwx,g::rwx,o::---"])
            .arg(&root)
            .status()
            .unwrap()
            .success()
    );
    let acl = |path: &Path| {
        String::from_utf8(
            Command::new("getfacl")
                .args(["-cpn", "--"])
                .arg(path)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
    };
    let before = acl(&root);
    assert_eq!(mode(&file), 0o660); // Mask already permits write; group:: does not.
    policy(temp.path(), "target", &[]).repair().unwrap();
    assert!(acl(&file).contains("group::rw-"));
    assert!(acl(&file).contains(&format!("user:{}:r--", unsafe { libc::geteuid() })));
    assert_eq!(mode(&file), 0o660);
    assert_eq!(
        before
            .lines()
            .filter(|l| l.starts_with("default:"))
            .collect::<Vec<_>>(),
        acl(&root)
            .lines()
            .filter(|l| l.starts_with("default:"))
            .collect::<Vec<_>>()
    );
}
