use super::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

fn configured(workspace: &TempDir) -> chatgpt_exec_mcp::Config {
    let _ = test_config(workspace);
    let path = workspace.path().join("config.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    json["shared_permissions"] = serde_json::json!({
        "roots": ["target"], "group_gid": unsafe { libc::getegid() }, "exclude": ["target/private"]
    });
    std::fs::write(&path, json.to_string()).unwrap();
    chatgpt_exec_mcp::Config::load(&path).unwrap()
}

fn mode(workspace: &TempDir, path: &str) -> u32 {
    std::fs::metadata(workspace.path().join(path))
        .unwrap()
        .mode()
        & 0o7777
}

async fn terminal(manager: &ProcessManager, mut response: ExecResponse) -> ExecResponse {
    for _ in 0..20 {
        if response.session_id.is_none() {
            return response;
        }
        response = manager
            .write_stdin(write_args(response.session_id.as_ref().unwrap(), ""))
            .await
            .unwrap();
    }
    panic!("session never finalized");
}

#[tokio::test]
async fn permission_repair_precedes_terminal_success_and_failure_for_both_backends() {
    for tty in [false, true] {
        for code in [0, 7] {
            let workspace = TempDir::new().unwrap();
            let manager = ProcessManager::new(configured(&workspace)).unwrap();
            let mut args = exec_args(&format!(
                "/bin/mkdir -p target/private; printf data > target/copied; printf secret > target/private/secret; printf exe > target/exe; /bin/chmod 640 target/copied; /bin/chmod 751 target/exe; /bin/chmod 600 target/private/secret; exit {code}"
            ));
            args.tty = tty;
            let response = terminal(&manager, manager.exec_command(args).await.unwrap()).await;
            assert_eq!(response.exit_code, Some(code));
            assert!(response.permission_repair_error.is_none());
            assert_eq!(mode(&workspace, "target/copied"), 0o660);
            assert_eq!(mode(&workspace, "target/exe"), 0o771);
            assert_eq!(mode(&workspace, "target/private/secret"), 0o600);
            manager.shutdown_all().await;
        }
    }
}

#[tokio::test]
async fn repair_runs_without_polling_but_waits_for_long_running_command_exit() {
    for tty in [false, true] {
        let workspace = TempDir::new().unwrap();
        let manager = ProcessManager::new(configured(&workspace)).unwrap();
        let mut args = exec_args(
            "/bin/mkdir target; printf copied > target/copied; /bin/chmod 640 target/copied; echo ready; while [[ ! -e finish ]]; do /bin/sleep .02; done",
        );
        args.tty = tty;
        let response = manager.exec_command(args).await.unwrap();
        let id = response.session_id.unwrap();
        assert_eq!(mode(&workspace, "target/copied"), 0o640);
        // Abandon a pending client wait, then let the command exit without any
        // more MCP calls. Finalization must still run.
        {
            let client = manager.wait_for_exit(wait_args(&id, 15));
            tokio::pin!(client);
            poll_pending(client.as_mut()).await;
        }
        std::fs::write(workspace.path().join("finish"), "finish").unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while mode(&workspace, "target/copied") != 0o660 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        // Repair is once-only; later client operations must not run it again.
        std::fs::set_permissions(
            workspace.path().join("target/copied"),
            std::fs::Permissions::from_mode(0o640),
        )
        .unwrap();
        manager.shutdown_all().await;
        assert_eq!(mode(&workspace, "target/copied"), 0o640);
    }
}

#[tokio::test]
async fn interrupt_and_shutdown_repair_for_both_backends() {
    for tty in [false, true] {
        for shutdown in [false, true] {
            let workspace = TempDir::new().unwrap();
            let manager = ProcessManager::new(configured(&workspace)).unwrap();
            let mut args = exec_args(
                "/bin/mkdir target; printf copied > target/copied; /bin/chmod 640 target/copied; echo ready; /bin/sleep 60",
            );
            args.tty = tty;
            let response = manager.exec_command(args).await.unwrap();
            let id = response.session_id.unwrap();
            if shutdown {
                manager.shutdown_all().await;
            } else {
                let response = terminal(
                    &manager,
                    manager.write_stdin(write_args(&id, "\u{3}")).await.unwrap(),
                )
                .await;
                assert!(response.exit_code.is_some_and(|code| code != 0));
                if !tty {
                    assert_eq!(response.exit_code, Some(130));
                }
                assert!(response.permission_repair_error.is_none());
            }
            assert_eq!(mode(&workspace, "target/copied"), 0o660);
            manager.shutdown_all().await;
        }
    }
}

#[tokio::test]
async fn repair_failure_is_reported_without_changing_command_exit_status() {
    let workspace = TempDir::new().unwrap();
    let manager = ProcessManager::new(configured(&workspace)).unwrap();
    // Root was absent at startup; replace it with a symlink before finalization.
    let response = terminal(
        &manager,
        manager
            .exec_command(exec_args("/bin/ln -s /tmp target; exit 9"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(response.exit_code, Some(9));
    assert!(
        response
            .permission_repair_error
            .unwrap()
            .contains("symlink")
    );
    manager.shutdown_all().await;
}
