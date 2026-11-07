# Configuration version 1

Start from the [minimal example](../examples/minimal.json) and run
`chatgpt-exec-mcp --config config.json`. Configuration and environment changes
require a restart.

## Required fields and paths

| Field | Value |
| --- | --- |
| `version` | `1` |
| `workspace` | Existing directory used as the default working directory. |
| `shell` | Executable shell file. Commands run without login profiles. |
| `output_store_dir` | Writable directory for command logs; created if missing. |
| `child_env` | Object containing `inherit` and `rules` arrays; both may be empty. |

Paths in the configuration are relative to the config file's directory.
`workspace` sets the default working directory; it does not restrict filesystem
access. Use an external sandbox when access restrictions are needed.

Optional `instructions_file` points to a UTF-8 file whose contents are appended
to the server's instructions. Use only the documented fields, and omit unused
optional fields rather than setting them to null.

## Image viewing

The optional `view_image` boolean defaults to `false`. Add `"view_image": true`
to the top-level configuration and restart to expose the `view_image` tool.
When disabled, the tool is absent from `tools/list` and cannot be called.

Call `view_image(path="screenshots/result.png")` to view a local image. Relative
paths resolve against `workspace`; absolute paths and symlinks are accepted with
the server process's filesystem permissions, just like shell commands.

PNG, JPEG, GIF, and WebP files up to 10 MiB (10485760 bytes, before Base64 encoding)
are supported. The MIME type is detected from the file signature, not its
extension. Files must be regular files. Missing files, unsupported signatures,
and files above the size limit return tool errors.

The tool passes the original bytes through without decoding, resizing, or
conversion, using the standard MCP `image` content block with Base64 `data` and
`mimeType`. Image display requires a client that supports MCP image content.
Image bytes are not retained in the diagnostic activity feed.

## Optional limits

Durations are integer seconds. Omitted fields use these defaults.
All running processes share the same session limit and idle timeout.

| Field | Default | Allowed inclusive range |
| --- | ---: | ---: |
| `max_sessions` | 6 | 1–2048 |
| `session_idle_timeout` | 3600 | 1–31536000 |
| `reaper_interval` | 30 | 1–86400 |
| `output_cap_bytes` | 1048576 | 1–1073741824 |
| `output_store_retention` | 604800 | 1–31536000 |
| `output_store_max_bytes` | 4294967296 | 1–1125899906842624 |

`output_cap_bytes` limits each displayed response. Logs exposed through
`output_ref` are retained for `output_store_retention` seconds while inactive;
unreferenced logs are removed when their session ends.
`output_store_max_bytes` limits total stored output, including active captures.
When full, capture stops and reports incomplete output; unexpired logs are kept.

## Shared artifact permissions (Linux)

Optional `shared_permissions` enables asynchronous, once-only permission repair
after each command exits and output drains (including failure and interruption).
It runs even if the client abandons its wait or never polls. A terminal response
is published only after repair finishes; a short wait may return a session ID
while repair is pending. The command exit code is preserved. Failures appear in
`permission_repair_error` and the service log, separately from output capture errors.
Without this setting core never repairs permissions.

```json
{
  "shared_permissions": {
    "roots": ["/workspace/project/target"],
    "group_gid": 1002,
    "exclude": ["/workspace/project/target/private"]
  }
}
```

Paths resolve relative to the config file. Roots must be nonempty, nonoverlapping
directories strictly inside `workspace`; missing build directories are allowed.
Existing root components must not be symlinks. `group_gid` must be a primary or
supplementary service group. `exclude` defaults to an empty list and its paths
must be inside configured roots. The output store
and agent pool DB parent directory are always excluded, and cannot be roots.
Configure only shared project/build paths; keep credentials and private state
outside them or explicitly exclude their paths. No shell text is parsed to
discover targets, and the whole workspace cannot be a root.

Repair adds `g+rw` to regular files and `g+rwx,setgid` to directories owned by the
service UID and configured GID. It preserves executable and unrelated mode bits,
ownership, named ACL entries and default ACLs; access ACL group and mask entries
are widened when necessary. Other owners/groups are untouched. Descriptor-based
Linux traversal requires `/proc/self/fd`, never follows symlinks or crosses into
another filesystem, and skips regular files with multiple hard links. Traversal
and chmod failures are reported, with bounded error detail.

Explicit `0600`/`0700` and copied source modes are repaired within these roots too.
This is a completion hook: arbitrary children can remove group permissions during
execution, and a long-lived shell is not repaired until it exits. Repair scans the
configured roots for every session, so keep them small. Existing files owned by a
different user still need an administrative repair or their owner's intervention.

## Child environment

Use `inherit` to pass parent variables to children and `rules` to supply values
conditionally. Include `HOME`, `PATH`, or other variables your commands need.

```json
{
  "inherit": ["HOME", "PATH", "LANG"],
  "rules": [{
    "tool": "exec_command",
    "workdir_under": "/path/to/project",
    "set_from_env": {"BUILD_REGISTRY_TOKEN": "MCP_PRIVATE_REGISTRY_TOKEN"}
  }]
}
```

Rules use `tool: "exec_command"` and apply to processes started in
`workdir_under` or its subdirectories. The directory must exist. Symlinks
are resolved before matching; a later `cd` does not change which values apply.
`set_from_env` maps child variable names to parent variable names.

All inherited and rule-source values must be present and nonempty at startup,
even for rules that have not matched a command. Variable names must follow
`[A-Za-z_][A-Za-z0-9_]*`. Inherited, source, and destination names must not overlap;
inherited and destination names must be unique. Names starting with
`CHATGPT_EXEC_` are reserved. Rule mappings must not be empty.

## Agent pool and account scope

The optional `agent_pool` object enables [agent messaging](agent-pools.md).
It requires `database_path` and `principal`.

```json
{
  "agent_pool": {
    "database_path": "/private/state/chatgpt-exec-mcp/agent-pool.sqlite3",
    "principal": "chatgpt-owner",
    "membership_ttl_seconds": 86400,
    "agent_name_dictionary": ["Caesar", "Augustus", "Tiberius", "Caligula"],
    "agent_name_allocation": "first_available"
  }
}
```

Keep the database outside release directories so updates and rollbacks preserve
memberships and pending messages. Its parent directory and database must be
owner-only (`0700` and `0600`); missing directories are created automatically.
The database file must not be a symlink.

`principal` identifies the owning account: use 1–128 bytes without control
characters or surrounding whitespace. It does not provide authentication.
Run each instance behind a private, authenticated tunnel for one account;
use a separate instance for each account and do not share its connector.

`membership_ttl_seconds` defaults to 86400 (one day) and accepts 180–604800.
Tool activity renews membership. Inactive memberships and their pending messages
are removed after this interval.

`agent_name_dictionary` is an ordered, nonempty list of unique names. Names must
contain 1–128 characters, without control characters or surrounding whitespace;
`global` and `admin` are reserved. When omitted, core uses a built-in dictionary.
Set this field explicitly if a deployment requires specific names.

`agent_name_allocation` controls name assignment on a chat's first `pool_send`:

- `first_available` (default): use the first unused name in dictionary order.
- `round_robin`: start after the last assigned name in the same account/pool,
  wrapping around and skipping occupied names. Rotation resets on core restart.

Existing memberships keep their names under either policy. When all names are
in use, new memberships are rejected until a member expires or leaves with
`pool_send(pool=..., action="leave")`.

Under either policy, rejoining with the same account, pool, and `openai/session`
prefers the previously assigned name when free, then falls back to the configured
policy. Restoring the previous name does not advance round-robin rotation.
Name preferences are bounded and kept only until core restart; see
[Membership](agent-pools.md#membership).

## Unix Streamable HTTP

Add `--listen-unix /absolute/path/mcp.sock` to serve HTTP. The socket's parent
directory must already exist; run the forwarding tunnel as the same Unix user
as core to access the socket.

Connect an MCP `2026-07-28` compatible client or tunnel to `/mcp`.
Use `/readyz` to check local readiness.

## Debug WebUI

With Unix Streamable HTTP enabled, `--webui-listen 127.0.0.1:19162` enables the
optional debug WebUI. The address must be loopback. The WebUI port serves only
the human administration surface; `/mcp` remains on the private Unix socket.
Activity history is temporary and bounded; older events are evicted, and clearing
history or restarting core removes the retained events. The WebUI snapshot API
can export the events still available for inspection.

The Admin inbox provides an ACK button for each message. ACKed messages stay
visible, including after a browser reload, until history is cleared or core
restarts. On startup, core removes ACKed admin messages and keeps unacknowledged
messages, subject to the existing limit of 1,000 stored admin messages per account.
