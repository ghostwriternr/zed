use std::{
    cell::RefCell,
    io,
    path::{Path, PathBuf},
    rc::Rc,
};

use anyhow::{Result, anyhow};
use collections::HashMap;
use futures::{
    AsyncBufReadExt, AsyncReadExt, AsyncWriteExt,
    io::{AsyncBufRead, BufReader},
};
use gpui::{AnyWindowHandle, App, AppContext as _, AsyncApp, Entity, Global, Task, WeakEntity};
use itertools::Itertools as _;
use net::async_net::{UnixListener, UnixStream};
use serde::{Deserialize, Serialize};
use task::{HideStrategy, RevealStrategy, RevealTarget, SpawnInTerminal, TaskId};
use tempfile::TempDir;
use uuid::Uuid;

use crate::terminal_panel::TerminalPanel;

const MAX_REQUEST_BYTES: usize = 64 * 1024;

pub fn init(cx: &mut App) {
    TerminalLauncher::init_global(cx);
}

pub fn global(cx: &App) -> Option<Entity<TerminalLauncher>> {
    TerminalLauncher::global(cx)
}

pub fn new_workspace_token() -> String {
    Uuid::new_v4().to_string()
}

pub fn register_workspace(
    token: String,
    window: AnyWindowHandle,
    terminal_panel: Entity<TerminalPanel>,
    cx: &mut App,
) {
    if let Some(launcher) = global(cx) {
        launcher.update(cx, |launcher, _| {
            launcher.register_workspace(token, window, terminal_panel)
        });
    }
}

pub fn unregister_workspace(token: &str, cx: &mut App) {
    if let Some(launcher) = global(cx) {
        launcher.update(cx, |launcher, _| launcher.unregister_workspace(token));
    }
}

pub struct TerminalLauncher {
    socket_path: PathBuf,
    registry: Rc<RefCell<TerminalLauncherRegistry>>,
    _socket_dir: TempDir,
    _server_task: Task<()>,
}

struct GlobalTerminalLauncher(Entity<TerminalLauncher>);

impl Global for GlobalTerminalLauncher {}

impl TerminalLauncher {
    fn init_global(cx: &mut App) {
        if cx.try_global::<GlobalTerminalLauncher>().is_some() {
            return;
        }

        match Self::bind(TerminalLauncherRegistry::default(), cx) {
            Ok(launcher) => {
                let launcher = cx.new(|_| launcher);
                cx.set_global(GlobalTerminalLauncher(launcher));
            }
            Err(error) => {
                log::debug!("failed to bind terminal launcher socket: {error}");
            }
        }
    }

    pub fn global(cx: &App) -> Option<Entity<Self>> {
        cx.try_global::<GlobalTerminalLauncher>()
            .map(|global| global.0.clone())
    }

    pub fn bind(registry: TerminalLauncherRegistry, cx: &mut App) -> Result<Self> {
        let socket_dir = tempfile::Builder::new()
            .prefix("zed-terminal-launcher")
            .tempdir()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(socket_dir.path(), std::fs::Permissions::from_mode(0o700))?;
        }
        let socket_path = socket_dir.path().join("terminal.sock");
        let listener = UnixListener::bind(&socket_path)?;
        let registry = Rc::new(RefCell::new(registry));
        let server_task = cx.spawn({
            let registry = registry.clone();
            async move |cx| {
                while let Ok((stream, _)) = listener.accept().await {
                    Self::serve_connection(stream, registry.clone(), cx);
                }
            }
        });

        Ok(Self {
            socket_path,
            registry,
            _socket_dir: socket_dir,
            _server_task: server_task,
        })
    }

    pub fn register_workspace(
        &mut self,
        token: String,
        window: AnyWindowHandle,
        terminal_panel: Entity<TerminalPanel>,
    ) {
        self.registry
            .borrow_mut()
            .register_workspace(token, window, terminal_panel);
    }

    pub fn unregister_workspace(&mut self, token: &str) {
        self.registry.borrow_mut().unregister_workspace(token);
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    fn serve_connection(
        stream: UnixStream,
        registry: Rc<RefCell<TerminalLauncherRegistry>>,
        cx: &mut AsyncApp,
    ) {
        let (read, mut write) = stream.split();
        cx.spawn(async move |cx| {
            let mut reader = BufReader::new(read);
            loop {
                let line = match read_bounded_line(&mut reader).await {
                    Ok(Some(line)) => line,
                    Ok(None) => break,
                    Err(error) => {
                        log::debug!("failed to read terminal launcher request: {error}");
                        break;
                    }
                };

                let response = cx.update(|cx| registry.borrow().handle_json_line(&line, cx));
                let response = match response.await {
                    Ok(response) => response,
                    Err(error) => {
                        format!("{}\n", serde_json::json!({ "error": error.to_string() }))
                    }
                };
                if let Err(error) = write.write_all(response.as_bytes()).await {
                    log::debug!("failed to write terminal launcher response: {error}");
                    break;
                }
            }
        })
        .detach();
    }
}

async fn read_bounded_line<R>(reader: &mut R) -> io::Result<Option<String>>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            break;
        }

        let take_len = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position + 1);
        if line.len().saturating_add(take_len) > MAX_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "terminal launcher request exceeds maximum size",
            ));
        }
        line.extend_from_slice(&available[..take_len]);
        reader.consume_unpin(take_len);
        if line.ends_with(b"\n") {
            break;
        }
    }

    String::from_utf8(line).map(Some).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("terminal launcher request was not valid UTF-8: {error}"),
        )
    })
}

#[derive(Default)]
pub struct TerminalLauncherRegistry {
    workspaces: HashMap<String, (AnyWindowHandle, WeakEntity<TerminalPanel>)>,
}

impl TerminalLauncherRegistry {
    pub fn register_workspace(
        &mut self,
        token: String,
        window: AnyWindowHandle,
        terminal_panel: Entity<TerminalPanel>,
    ) {
        self.workspaces
            .insert(token, (window, terminal_panel.downgrade()));
    }

    pub fn unregister_workspace(&mut self, token: &str) {
        self.workspaces.remove(token);
    }

    pub fn handle_json_line(&self, line: &str, cx: &mut App) -> Task<Result<String>> {
        let request = match parse_request(line) {
            Ok(request) => request,
            Err(error) => return Task::ready(Err(error)),
        };
        let request_id = request.id;
        let response = self.handle_request(request, cx);
        cx.spawn(async move |_| {
            let response = response.await?;
            let mut line = serde_json::to_string(&success_response(request_id, response))?;
            line.push('\n');
            Ok(line)
        })
    }

    pub fn handle_request(
        &self,
        request: TerminalLaunchRequestEnvelope,
        cx: &mut App,
    ) -> Task<Result<TerminalLauncherResponse>> {
        let Some((window_handle, terminal_panel)) =
            self.workspaces.get(&request.workspace_token).cloned()
        else {
            return Task::ready(Err(anyhow!("unknown terminal launcher workspace")));
        };

        match request.method {
            TerminalLaunchMethod::Create(request) => {
                let task = cx.update_window(window_handle, |_, window, cx| {
                    terminal_panel.update(cx, |terminal_panel, cx| {
                        terminal_panel.spawn_terminal_launch_request(request, window, cx)
                    })
                });

                match task {
                    Ok(Ok(task)) => cx.spawn(async move |_| {
                        let terminal = task.await?;
                        Ok(TerminalLauncherResponse::Created {
                            terminal_id: terminal.entity_id().as_u64(),
                        })
                    }),
                    Ok(Err(error)) | Err(error) => Task::ready(Err(error)),
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalLauncherResponse {
    Created { terminal_id: u64 },
}

#[derive(Serialize)]
pub struct TerminalLauncherSuccessResponse {
    id: u64,
    result: TerminalLauncherResponseResult,
}

#[derive(Serialize)]
#[serde(untagged)]
enum TerminalLauncherResponseResult {
    Created {
        #[serde(rename = "terminalId")]
        terminal_id: u64,
    },
}

pub fn success_response(
    id: u64,
    response: TerminalLauncherResponse,
) -> TerminalLauncherSuccessResponse {
    let result = match response {
        TerminalLauncherResponse::Created { terminal_id } => {
            TerminalLauncherResponseResult::Created { terminal_id }
        }
    };

    TerminalLauncherSuccessResponse { id, result }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TerminalLaunchRequestEnvelope {
    pub id: u64,
    #[serde(rename = "workspace")]
    pub workspace_token: String,
    #[serde(flatten)]
    pub method: TerminalLaunchMethod,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "method", content = "params")]
pub enum TerminalLaunchMethod {
    #[serde(rename = "terminal.create")]
    Create(TerminalLaunchRequest),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TerminalLaunchRequest {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    pub label: Option<String>,
    #[serde(default, rename = "closeOnExit")]
    pub close_on_exit: bool,
}

pub fn parse_request(input: &str) -> Result<TerminalLaunchRequestEnvelope> {
    serde_json::from_str(input)
        .map_err(|error| anyhow!("invalid terminal launcher request: {error}"))
}

pub fn request_to_task(request: TerminalLaunchRequest) -> SpawnInTerminal {
    let label = request.label.unwrap_or_else(|| request.command.clone());
    let command_label = std::iter::once(request.command.clone())
        .chain(request.args.iter().cloned())
        .join(" ");

    SpawnInTerminal {
        id: TaskId(format!("terminal-launcher:{label}")),
        full_label: label.clone(),
        label,
        command: Some(request.command),
        args: request.args,
        command_label,
        cwd: request.cwd,
        env: request.env,
        use_new_terminal: true,
        allow_concurrent_runs: true,
        reveal: RevealStrategy::Always,
        reveal_target: RevealTarget::Dock,
        hide: if request.close_on_exit {
            HideStrategy::Always
        } else {
            HideStrategy::Never
        },
        ..SpawnInTerminal::default()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use gpui::TestAppContext;
    use pretty_assertions::assert_eq;
    use project::FakeFs;
    use workspace::MultiWorkspace;

    use crate::terminal_panel::TerminalPanel;

    #[test]
    fn parses_create_request() {
        let request = parse_request(
            r#"{
                "id": 7,
                "workspace": "workspace-a",
                "method": "terminal.create",
                "params": {
                    "command": "echo",
                    "args": ["hello"],
                    "cwd": "/tmp/project",
                    "env": {"PI_SESSION": "zed"},
                    "label": "Pi live terminal"
                }
            }"#,
        )
        .expect("terminal.create request should parse");

        let mut env = HashMap::default();
        env.insert("PI_SESSION".to_string(), "zed".to_string());
        assert_eq!(request.id, 7);
        assert_eq!(request.workspace_token, "workspace-a");
        assert_eq!(
            request.method,
            TerminalLaunchMethod::Create(TerminalLaunchRequest {
                command: "echo".to_string(),
                args: vec!["hello".to_string()],
                cwd: Some(PathBuf::from("/tmp/project")),
                env,
                label: Some("Pi live terminal".to_string()),
                close_on_exit: false,
            })
        );
    }

    #[test]
    fn rejects_invalid_request() {
        let error = parse_request(
            r#"{"id": 7, "workspace": "workspace-a", "method": "terminal.delete", "params": {}}"#,
        )
        .expect_err("unknown methods should be rejected");

        assert!(
            error
                .to_string()
                .contains("invalid terminal launcher request"),
            "unexpected error: {error}"
        );
    }

    #[gpui::test]
    async fn bounded_line_reader_rejects_oversized_requests(_cx: &mut TestAppContext) {
        let payload = vec![b'a'; MAX_REQUEST_BYTES + 1];
        let mut reader = BufReader::new(futures::io::Cursor::new(payload));

        let error = read_bounded_line(&mut reader)
            .await
            .expect_err("oversized requests should be rejected");

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn serializes_create_response() {
        let response = success_response(7, TerminalLauncherResponse::Created { terminal_id: 42 });

        assert_eq!(
            serde_json::to_string(&response).expect("response should serialize"),
            r#"{"id":7,"result":{"terminalId":42}}"#
        );
    }

    #[test]
    fn launch_request_targets_terminal_panel() {
        let mut env = HashMap::default();
        env.insert("PI_SESSION".to_string(), "zed".to_string());
        let request = TerminalLaunchRequest {
            command: "echo hello".to_string(),
            args: vec!["from-pi".to_string()],
            cwd: Some(PathBuf::from("/tmp/project")),
            env: env.clone(),
            label: Some("Pi live terminal".to_string()),
            close_on_exit: false,
        };

        let task = request_to_task(request);

        assert_eq!(
            task.id,
            TaskId("terminal-launcher:Pi live terminal".to_string())
        );
        assert_eq!(task.full_label, "Pi live terminal");
        assert_eq!(task.label, "Pi live terminal");
        assert_eq!(task.command, Some("echo hello".to_string()));
        assert_eq!(task.args, vec!["from-pi".to_string()]);
        assert_eq!(task.cwd, Some(PathBuf::from("/tmp/project")));
        assert_eq!(task.env, env);
        assert!(task.use_new_terminal);
        assert!(task.allow_concurrent_runs);
        assert_eq!(task.reveal_target, RevealTarget::Dock);
        assert_eq!(task.reveal, RevealStrategy::Always);
        assert_eq!(task.hide, HideStrategy::Never);
    }

    #[test]
    fn launch_request_can_close_terminal_when_task_exits() {
        let request = parse_request(
            r#"{
                "id": 7,
                "workspace": "workspace-a",
                "method": "terminal.create",
                "params": {
                    "command": "tmux",
                    "args": ["attach-session", "-t", "pi-live-123"],
                    "label": "Pi live terminal",
                    "closeOnExit": true
                }
            }"#,
        )
        .expect("terminal.create request should parse");
        let TerminalLaunchMethod::Create(request) = request.method;

        let task = request_to_task(request);

        assert_eq!(task.hide, HideStrategy::Always);
    }

    async fn init_workspace_with_panel(
        cx: &mut TestAppContext,
    ) -> (gpui::WindowHandle<MultiWorkspace>, Entity<TerminalPanel>) {
        let fs = FakeFs::new(cx.executor());
        let project = project::Project::test(fs, [], cx).await;
        let window_handle =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));

        let terminal_panel = window_handle
            .update(cx, |multi_workspace, window, cx| {
                multi_workspace.workspace().update(cx, |workspace, cx| {
                    let panel = cx.new(|cx| TerminalPanel::new(workspace, window, cx));
                    workspace.add_panel(panel.clone(), window, cx);
                    panel
                })
            })
            .expect("Failed to initialize workspace with terminal panel");

        (window_handle, terminal_panel)
    }

    fn init_test(cx: &mut TestAppContext) {
        cx.update(|cx| {
            let store = settings::SettingsStore::test(cx);
            cx.set_global(store);
            theme_settings::init(theme::LoadThemes::JustBase, cx);
            editor::init(cx);
            crate::init(cx);
        });
    }

    #[gpui::test]
    async fn registry_unregisters_workspace_token(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel,
        );
        registry.unregister_workspace("workspace-a");

        let request = parse_request(
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.create","params":{"command":"echo"}}"#,
        )
        .expect("terminal.create request should parse");
        let error = cx
            .update(|cx| registry.handle_request(request, cx))
            .await
            .expect_err("unregistered workspaces should be rejected");

        assert!(
            error
                .to_string()
                .contains("unknown terminal launcher workspace"),
            "unexpected error: {error}"
        );
    }

    #[gpui::test]
    async fn registry_routes_create_by_workspace_token(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let panel_items_before =
            terminal_panel.read_with(cx, |panel, cx| panel.active_pane.read(cx).items_len());
        let request = parse_request(
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.create","params":{"command":"echo","args":["hello"],"label":"Pi live terminal"}}"#,
        )
        .expect("terminal.create request should parse");

        let response = cx
            .update(|cx| registry.handle_request(request, cx))
            .await
            .expect("terminal launcher request should be routed");
        cx.run_until_parked();

        assert!(
            matches!(response, TerminalLauncherResponse::Created { .. }),
            "unexpected response: {response:?}"
        );
        let panel_items_after =
            terminal_panel.read_with(cx, |panel, cx| panel.active_pane.read(cx).items_len());
        assert_eq!(panel_items_after, panel_items_before + 1);
    }

    #[gpui::test]
    async fn socket_handles_create_line(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel,
        );
        let server = cx
            .update(|cx| TerminalLauncher::bind(registry, cx))
            .expect("terminal launcher socket should bind");
        let socket_path = server.socket_path().to_path_buf();

        let response = cx
            .update(|cx| {
                cx.spawn(async move |_| {
                    let mut stream = UnixStream::connect(socket_path).await?;
                    stream
                        .write_all(
                            br#"{"id":7,"workspace":"workspace-a","method":"terminal.create","params":{"command":"echo","args":["hello"],"label":"Pi live terminal"}}
"#,
                        )
                        .await?;
                    let mut response = String::new();
                    BufReader::new(stream).read_line(&mut response).await?;
                    anyhow::Ok(response)
                })
            })
            .await
            .expect("socket should return a response line");

        let response: serde_json::Value =
            serde_json::from_str(response.trim_end()).expect("response should be valid JSON");
        assert_eq!(response["id"], 7);
        assert!(response["result"]["terminalId"].as_u64().is_some());
    }

    #[gpui::test]
    async fn init_starts_global_socket_server(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let socket_path = cx.update(|cx| {
            TerminalLauncher::global(cx)
                .expect("terminal launcher should be global")
                .read(cx)
                .socket_path()
                .to_path_buf()
        });

        assert!(socket_path.exists());
        let socket_dir = socket_path.parent().expect("socket should have parent dir");
        assert!(
            socket_dir
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("zed-terminal-launcher")),
            "socket directory should use the terminal launcher tempfile prefix: {socket_dir:?}"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(socket_dir)
                    .expect("socket directory should exist")
                    .permissions()
                    .mode()
                    & 0o777,
                0o700,
            );
        }
    }
}
