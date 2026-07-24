use std::{
    cell::RefCell,
    io,
    path::{Path, PathBuf},
    rc::Rc,
};

use anyhow::{Context as _, Result, anyhow, bail};
use collections::HashMap;
use futures::{
    AsyncBufReadExt, AsyncReadExt, AsyncWriteExt,
    io::{AsyncBufRead, BufReader},
};
use gpui::{AnyWindowHandle, App, AppContext as _, AsyncApp, Entity, Global, Task, WeakEntity};
use net::async_net::{UnixListener, UnixStream};
use serde::{Deserialize, Serialize};
use task::{HideStrategy, RevealStrategy, SpawnInTerminal, TaskId};
use tempfile::TempDir;
use uuid::Uuid;
use zed_actions::RevealTarget;

use crate::terminal_panel::TerminalPanel;

pub const TERMINAL_CONTROL_SOCKET_ENV: &str = "ZED_TERMINAL_CONTROL_SOCKET";
pub const TERMINAL_CONTROL_WORKSPACE_ENV: &str = "ZED_TERMINAL_CONTROL_WORKSPACE";
const MAX_REQUEST_BYTES: usize = 64 * 1024;
const MAX_ERROR_BYTES: usize = 4 * 1024;

pub fn init(cx: &mut App) {
    TerminalLauncher::init_global(cx);
}

pub fn global(cx: &App) -> Option<Entity<TerminalLauncher>> {
    TerminalLauncher::global(cx)
}

pub fn new_workspace_token() -> String {
    Uuid::new_v4().to_string()
}

pub fn control_context(token: String, cx: &App) -> Option<TerminalControlContext> {
    let launcher = global(cx)?;
    let socket_path = launcher.read(cx).socket_path().to_path_buf();
    Some(TerminalControlContext {
        socket_path,
        workspace_token: token,
    })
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
                loop {
                    match listener.accept().await {
                        Ok((stream, _)) => {
                            Self::serve_connection(stream, registry.clone(), cx);
                        }
                        Err(error) => {
                            log::error!("terminal launcher accept loop failed: {error}");
                            break;
                        }
                    }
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
                        let response = error_response_line(&error.to_string());
                        if let Err(write_error) = write.write_all(response.as_bytes()).await {
                            log::debug!(
                                "failed to write terminal launcher error response: {write_error}"
                            );
                        }
                        break;
                    }
                };

                let response = cx.update(|cx| registry.borrow().handle_json_line(&line, cx));
                let response = match response.await {
                    Ok(response) => response,
                    Err(error) => error_response_line(&error.to_string()),
                };
                if let Err(error) = write.write_all(response.as_bytes()).await {
                    log::debug!("failed to write terminal launcher response: {error}");
                    break;
                }
            }
        })
        .detach();
    }

    #[cfg(test)]
    pub(crate) fn contains_workspace(&self, token: &str) -> bool {
        self.registry.borrow().contains(token)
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

    #[cfg(test)]
    pub fn contains(&self, token: &str) -> bool {
        self.workspaces.contains_key(token)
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
        request: TerminalLaunchRequest,
        cx: &mut App,
    ) -> Task<Result<TerminalLauncherResponse>> {
        let Some((window_handle, terminal_panel)) =
            self.workspaces.get(&request.workspace_token).cloned()
        else {
            return Task::ready(Err(anyhow!("unknown terminal launcher workspace")));
        };

        match request.method {
            TerminalLaunchMethod::Ensure(_) => {
                let task = cx.update_window(window_handle, |_, window, cx| {
                    terminal_panel.update(cx, |terminal_panel, cx| {
                        terminal_panel.ensure_terminal_launch_request(request, window, cx)
                    })
                });

                match task {
                    Ok(Ok(task)) => cx.spawn(async move |_| {
                        let (terminal, created) = task.await?;
                        Ok(TerminalLauncherResponse::Ensured {
                            terminal_id: terminal.entity_id().as_u64(),
                            created,
                        })
                    }),
                    Ok(Err(error)) | Err(error) => Task::ready(Err(error)),
                }
            }
            TerminalLaunchMethod::Close(_) => {
                let closed = cx.update_window(window_handle, |_, window, cx| {
                    terminal_panel.update(cx, |terminal_panel, cx| {
                        terminal_panel.close_terminal_launch_request(request, window, cx)
                    })
                });

                match closed {
                    Ok(Ok(closed)) => Task::ready(Ok(TerminalLauncherResponse::Closed { closed })),
                    Ok(Err(error)) | Err(error) => Task::ready(Err(error)),
                }
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalControlContext {
    pub(crate) socket_path: PathBuf,
    pub(crate) workspace_token: String,
}

impl TerminalControlContext {
    pub fn env(&self) -> HashMap<String, String> {
        HashMap::from_iter([
            (
                TERMINAL_CONTROL_SOCKET_ENV.to_string(),
                self.socket_path.to_string_lossy().into_owned(),
            ),
            (
                TERMINAL_CONTROL_WORKSPACE_ENV.to_string(),
                self.workspace_token.clone(),
            ),
        ])
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalLaunchRequest {
    pub id: u64,
    pub workspace_token: String,
    pub method: TerminalLaunchMethod,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TerminalLaunchMethod {
    Ensure(TerminalEnsureParams),
    Close(TerminalCloseParams),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalEnsureParams {
    pub session_key: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub close_on_exit: bool,
    #[serde(default)]
    pub focus: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCloseParams {
    pub session_key: String,
}

#[derive(Debug, Deserialize)]
struct RawLaunchRequest {
    id: u64,
    workspace: String,
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TerminalLauncherResponse {
    Ensured { terminal_id: u64, created: bool },
    Closed { closed: bool },
}

#[derive(Clone, Debug, Serialize)]
pub struct TerminalLauncherSuccess {
    pub id: u64,
    pub result: serde_json::Value,
}

pub fn parse_request(raw: &str) -> Result<TerminalLaunchRequest> {
    if raw.len() > MAX_REQUEST_BYTES {
        bail!("invalid terminal launcher request: exceeds size limit");
    }

    let raw: RawLaunchRequest =
        serde_json::from_str(raw).context("invalid terminal launcher request")?;

    let method = match raw.method.as_str() {
        "terminal.ensure" => {
            let params: TerminalEnsureParams =
                serde_json::from_value(raw.params).context("invalid terminal launcher request")?;
            if params.session_key.is_empty() {
                bail!("invalid terminal launcher request: empty sessionKey");
            }
            TerminalLaunchMethod::Ensure(params)
        }
        "terminal.close" => {
            let params: TerminalCloseParams =
                serde_json::from_value(raw.params).context("invalid terminal launcher request")?;
            if params.session_key.is_empty() {
                bail!("invalid terminal launcher request: empty sessionKey");
            }
            TerminalLaunchMethod::Close(params)
        }
        _ => bail!("invalid terminal launcher request: unsupported method"),
    };

    Ok(TerminalLaunchRequest {
        id: raw.id,
        workspace_token: raw.workspace,
        method,
    })
}

pub(crate) fn launcher_task_id(session_key: &str) -> TaskId {
    TaskId(format!("terminal-launcher:{session_key}"))
}

pub fn request_to_task(request: TerminalLaunchRequest) -> SpawnInTerminal {
    let TerminalLaunchMethod::Ensure(ensure) = request.method else {
        panic!("request_to_task only supports terminal.ensure");
    };
    let label = ensure
        .label
        .clone()
        .filter(|label| !label.is_empty())
        .unwrap_or_else(|| {
            if ensure.args.is_empty() {
                ensure.command.clone()
            } else {
                format!("{} {}", ensure.command, ensure.args.join(" "))
            }
        });
    let command_label = if ensure.args.is_empty() {
        ensure.command.clone()
    } else {
        format!("{} {}", ensure.command, ensure.args.join(" "))
    };

    SpawnInTerminal {
        id: launcher_task_id(&ensure.session_key),
        full_label: label.clone(),
        label,
        command: Some(ensure.command),
        args: ensure.args,
        command_label,
        cwd: ensure.cwd,
        env: ensure.env,
        use_new_terminal: true,
        allow_concurrent_runs: true,
        reveal: if ensure.focus {
            RevealStrategy::Always
        } else {
            RevealStrategy::NoFocus
        },
        reveal_target: RevealTarget::Dock,
        hide: if ensure.close_on_exit {
            HideStrategy::Always
        } else {
            HideStrategy::Never
        },
        ..Default::default()
    }
}

pub fn success_response(id: u64, response: TerminalLauncherResponse) -> TerminalLauncherSuccess {
    let result = match response {
        TerminalLauncherResponse::Ensured {
            terminal_id,
            created,
        } => {
            serde_json::json!({ "terminalId": terminal_id, "created": created })
        }
        TerminalLauncherResponse::Closed { closed } => {
            serde_json::json!({ "closed": closed })
        }
    };
    TerminalLauncherSuccess { id, result }
}

fn error_response_line(message: &str) -> String {
    let mut message = message.to_string();
    if message.len() > MAX_ERROR_BYTES {
        message.truncate(MAX_ERROR_BYTES);
    }
    format!("{}\n", serde_json::json!({ "error": message }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use gpui::TestAppContext;
    use pretty_assertions::assert_eq;
    use project::FakeFs;
    use workspace::MultiWorkspace;

    use crate::terminal_panel::TerminalPanel;

    #[test]
    fn control_context_advertises_socket_and_workspace() {
        let context = TerminalControlContext {
            socket_path: PathBuf::from("/tmp/zed-terminal.sock"),
            workspace_token: "workspace-a".into(),
        };
        let env = context.env();
        assert_eq!(
            env.get(TERMINAL_CONTROL_SOCKET_ENV),
            Some(&"/tmp/zed-terminal.sock".into())
        );
        assert_eq!(
            env.get(TERMINAL_CONTROL_WORKSPACE_ENV),
            Some(&"workspace-a".into())
        );
    }

    #[test]
    fn parses_terminal_ensure_request() {
        let request = parse_request(
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-a","command":"tmux","args":["attach-session","-t","pi-live-a"],"label":"Pi live","closeOnExit":true,"focus":false}}"#,
        )
        .unwrap();
        assert_eq!(request.id, 7);
        assert_eq!(request.workspace_token, "workspace-a");
        let TerminalLaunchMethod::Ensure(ensure) = request.method else {
            panic!("expected terminal.ensure");
        };
        assert_eq!(ensure.session_key, "pi-live-a");
        assert_eq!(ensure.command, "tmux");
        assert_eq!(ensure.args, vec!["attach-session", "-t", "pi-live-a"]);
        assert_eq!(ensure.label.as_deref(), Some("Pi live"));
        assert!(ensure.close_on_exit);
        assert!(!ensure.focus);
    }

    #[test]
    fn parses_terminal_close_request() {
        let request = parse_request(
            r#"{"id":8,"workspace":"workspace-a","method":"terminal.close","params":{"sessionKey":"pi-live-a"}}"#,
        )
        .unwrap();
        assert_eq!(request.id, 8);
        assert_eq!(request.workspace_token, "workspace-a");
        let TerminalLaunchMethod::Close(close) = request.method else {
            panic!("expected terminal.close");
        };
        assert_eq!(close.session_key, "pi-live-a");
    }

    #[test]
    fn rejects_empty_session_key() {
        let error = parse_request(
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"","command":"tmux"}}"#,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid terminal launcher request")
        );

        let error = parse_request(
            r#"{"id":8,"workspace":"workspace-a","method":"terminal.close","params":{"sessionKey":""}}"#,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid terminal launcher request")
        );
    }

    #[test]
    fn rejects_invalid_request() {
        let error = parse_request(r#"{"method":"terminal.ensure"}"#).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid terminal launcher request")
        );
    }

    #[test]
    fn serializes_ensured_and_closed_responses() {
        let response = success_response(
            7,
            TerminalLauncherResponse::Ensured {
                terminal_id: 42,
                created: false,
            },
        );
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({
                "id": 7,
                "result": { "terminalId": 42, "created": false }
            })
        );

        let response = success_response(8, TerminalLauncherResponse::Closed { closed: true });
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({
                "id": 8,
                "result": { "closed": true }
            })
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

    fn init_test(cx: &mut TestAppContext) {
        cx.update(|cx| {
            let store = settings::SettingsStore::test(cx);
            cx.set_global(store);
            theme_settings::init(theme::LoadThemes::JustBase, cx);
            editor::init(cx);
            crate::init(cx);
        });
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

    #[gpui::test]
    async fn terminal_panels_own_distinct_launcher_tokens(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_a, panel_a) = init_workspace_with_panel(cx).await;
        let (window_b, panel_b) = init_workspace_with_panel(cx).await;

        let (token_a, env_a) = panel_a.read_with(cx, |panel, _| {
            (
                panel.terminal_control_workspace_token.clone(),
                panel.terminal_control_env(),
            )
        });
        let (token_b, env_b) = panel_b.read_with(cx, |panel, _| {
            (
                panel.terminal_control_workspace_token.clone(),
                panel.terminal_control_env(),
            )
        });

        assert_ne!(token_a, token_b);
        assert_eq!(env_a.get(TERMINAL_CONTROL_WORKSPACE_ENV), Some(&token_a));
        assert_eq!(env_b.get(TERMINAL_CONTROL_WORKSPACE_ENV), Some(&token_b));
        assert_eq!(
            env_a.get(TERMINAL_CONTROL_SOCKET_ENV),
            env_b.get(TERMINAL_CONTROL_SOCKET_ENV)
        );
        assert!(env_a.contains_key(TERMINAL_CONTROL_SOCKET_ENV));

        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(token_a.clone(), window_a.into(), panel_a);
        registry.register_workspace(token_b.clone(), window_b.into(), panel_b);
        registry.unregister_workspace(&token_a);
        assert!(!registry.contains(&token_a));
        assert!(registry.contains(&token_b));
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
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-a","command":"echo"}}"#,
        )
        .expect("terminal.ensure request should parse");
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
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-a","command":"echo","args":["hello"],"label":"Pi live terminal"}}"#,
        )
        .expect("terminal.ensure request should parse");

        let response = cx
            .update(|cx| registry.handle_request(request, cx))
            .await
            .expect("terminal launcher request should be routed");
        cx.run_until_parked();

        assert!(
            matches!(
                response,
                TerminalLauncherResponse::Ensured { created: true, .. }
            ),
            "unexpected response: {response:?}"
        );
        let panel_items_after =
            terminal_panel.read_with(cx, |panel, cx| panel.active_pane.read(cx).items_len());
        assert_eq!(panel_items_after, panel_items_before + 1);

        // Close the created launcher tab so the panel does not leak test items.
        let close = parse_request(
            r#"{"id":8,"workspace":"workspace-a","method":"terminal.close","params":{"sessionKey":"pi-live-a"}}"#,
        )
        .expect("terminal.close request should parse");
        let closed = cx
            .update(|cx| registry.handle_request(close, cx))
            .await
            .expect("close should route");
        assert_eq!(closed, TerminalLauncherResponse::Closed { closed: true });
    }

    fn ensure_request(id: u64, workspace: &str, session_key: &str) -> TerminalLaunchRequest {
        parse_request(&format!(
            r#"{{"id":{id},"workspace":"{workspace}","method":"terminal.ensure","params":{{"sessionKey":"{session_key}","command":"cat","closeOnExit":false}}}}"#
        ))
        .expect("ensure request should parse")
    }

    fn close_request(id: u64, workspace: &str, session_key: &str) -> TerminalLaunchRequest {
        parse_request(&format!(
            r#"{{"id":{id},"workspace":"{workspace}","method":"terminal.close","params":{{"sessionKey":"{session_key}"}}}}"#
        ))
        .expect("close request should parse")
    }

    fn panel_item_count(panel: &Entity<TerminalPanel>, cx: &TestAppContext) -> usize {
        panel.read_with(cx, |panel, cx| {
            panel
                .center
                .panes()
                .iter()
                .map(|pane| pane.read(cx).items_len())
                .sum()
        })
    }

    async fn handle(
        registry: &TerminalLauncherRegistry,
        request: TerminalLaunchRequest,
        cx: &mut TestAppContext,
    ) -> TerminalLauncherResponse {
        let response = cx
            .update(|cx| registry.handle_request(request, cx))
            .await
            .expect("launcher request should succeed");
        cx.run_until_parked();
        response
    }

    #[gpui::test]
    async fn ensure_reuses_existing_launcher_tab(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let first = handle(&registry, ensure_request(1, "workspace-a", "A"), cx).await;
        let second = handle(&registry, ensure_request(2, "workspace-a", "A"), cx).await;

        let TerminalLauncherResponse::Ensured {
            terminal_id: first_id,
            created: first_created,
        } = first
        else {
            panic!("expected ensured response, got {first:?}");
        };
        let TerminalLauncherResponse::Ensured {
            terminal_id: second_id,
            created: second_created,
        } = second
        else {
            panic!("expected ensured response, got {second:?}");
        };

        assert!(first_created);
        assert!(!second_created);
        assert_eq!(first_id, second_id);
        assert_eq!(panel_item_count(&terminal_panel, cx), 1);

        let _ = handle(&registry, close_request(3, "workspace-a", "A"), cx).await;
    }

    #[gpui::test]
    async fn concurrent_ensures_coalesce_to_one_tab(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let first_task =
            cx.update(|cx| registry.handle_request(ensure_request(1, "workspace-a", "A"), cx));
        let second_task =
            cx.update(|cx| registry.handle_request(ensure_request(2, "workspace-a", "A"), cx));

        let (first, second) = futures::join!(first_task, second_task);
        let first = first.expect("first concurrent ensure should succeed");
        let second = second.expect("second concurrent ensure should succeed");
        cx.run_until_parked();

        let TerminalLauncherResponse::Ensured {
            terminal_id: first_id,
            created: first_created,
        } = first
        else {
            panic!("expected ensured response, got {first:?}");
        };
        let TerminalLauncherResponse::Ensured {
            terminal_id: second_id,
            created: second_created,
        } = second
        else {
            panic!("expected ensured response, got {second:?}");
        };

        assert_eq!(first_id, second_id);
        assert_eq!(first_created ^ second_created, true);
        assert_eq!(panel_item_count(&terminal_panel, cx), 1);

        let _ = handle(&registry, close_request(3, "workspace-a", "A"), cx).await;
    }

    #[gpui::test]
    async fn ensure_distinct_keys_create_independent_tabs(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let a = handle(&registry, ensure_request(1, "workspace-a", "A"), cx).await;
        let b = handle(&registry, ensure_request(2, "workspace-a", "B"), cx).await;

        let TerminalLauncherResponse::Ensured {
            terminal_id: a_id,
            created: a_created,
        } = a
        else {
            panic!("expected ensured response, got {a:?}");
        };
        let TerminalLauncherResponse::Ensured {
            terminal_id: b_id,
            created: b_created,
        } = b
        else {
            panic!("expected ensured response, got {b:?}");
        };

        assert!(a_created && b_created);
        assert_ne!(a_id, b_id);
        assert_eq!(panel_item_count(&terminal_panel, cx), 2);

        let _ = handle(&registry, close_request(3, "workspace-a", "A"), cx).await;
        let _ = handle(&registry, close_request(4, "workspace-a", "B"), cx).await;
    }

    #[gpui::test]
    async fn close_removes_only_matching_key(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let a = handle(&registry, ensure_request(1, "workspace-a", "A"), cx).await;
        let b = handle(&registry, ensure_request(2, "workspace-a", "B"), cx).await;
        let TerminalLauncherResponse::Ensured {
            terminal_id: b_id, ..
        } = b
        else {
            panic!("expected ensured response, got {b:?}");
        };
        let _ = a;

        let closed = handle(&registry, close_request(3, "workspace-a", "A"), cx).await;
        assert_eq!(closed, TerminalLauncherResponse::Closed { closed: true });
        assert_eq!(panel_item_count(&terminal_panel, cx), 1);

        let again = handle(&registry, ensure_request(4, "workspace-a", "B"), cx).await;
        let TerminalLauncherResponse::Ensured {
            terminal_id: again_id,
            created: again_created,
        } = again
        else {
            panic!("expected ensured response, got {again:?}");
        };
        assert!(!again_created);
        assert_eq!(again_id, b_id);

        let missing = handle(&registry, close_request(5, "workspace-a", "A"), cx).await;
        assert_eq!(missing, TerminalLauncherResponse::Closed { closed: false });

        let _ = handle(&registry, close_request(6, "workspace-a", "B"), cx).await;
    }

    #[gpui::test]
    async fn ensure_after_close_creates_replacement(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace(
            "workspace-a".to_string(),
            window_handle.into(),
            terminal_panel.clone(),
        );

        let first = handle(&registry, ensure_request(1, "workspace-a", "A"), cx).await;
        let TerminalLauncherResponse::Ensured {
            terminal_id: first_id,
            ..
        } = first
        else {
            panic!("expected ensured response, got {first:?}");
        };

        let closed = handle(&registry, close_request(2, "workspace-a", "A"), cx).await;
        assert_eq!(closed, TerminalLauncherResponse::Closed { closed: true });
        assert_eq!(panel_item_count(&terminal_panel, cx), 0);

        let second = handle(&registry, ensure_request(3, "workspace-a", "A"), cx).await;
        let TerminalLauncherResponse::Ensured {
            terminal_id: second_id,
            created: second_created,
        } = second
        else {
            panic!("expected ensured response, got {second:?}");
        };

        assert!(second_created);
        assert_ne!(first_id, second_id);
        assert_eq!(panel_item_count(&terminal_panel, cx), 1);

        let _ = handle(&registry, close_request(4, "workspace-a", "A"), cx).await;
    }

    #[gpui::test]
    async fn same_key_is_isolated_across_workspace_panels(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_a, panel_a) = init_workspace_with_panel(cx).await;
        let (window_b, panel_b) = init_workspace_with_panel(cx).await;
        let mut registry = TerminalLauncherRegistry::default();
        registry.register_workspace("workspace-a".to_string(), window_a.into(), panel_a.clone());
        registry.register_workspace("workspace-b".to_string(), window_b.into(), panel_b.clone());

        let a = handle(&registry, ensure_request(1, "workspace-a", "shared"), cx).await;
        let b = handle(&registry, ensure_request(2, "workspace-b", "shared"), cx).await;

        let TerminalLauncherResponse::Ensured {
            terminal_id: a_id,
            created: a_created,
        } = a
        else {
            panic!("expected ensured response, got {a:?}");
        };
        let TerminalLauncherResponse::Ensured {
            terminal_id: b_id,
            created: b_created,
        } = b
        else {
            panic!("expected ensured response, got {b:?}");
        };

        assert!(a_created && b_created);
        assert_ne!(a_id, b_id);
        assert_eq!(panel_item_count(&panel_a, cx), 1);
        assert_eq!(panel_item_count(&panel_b, cx), 1);

        let _ = handle(&registry, close_request(3, "workspace-a", "shared"), cx).await;
        let _ = handle(&registry, close_request(4, "workspace-b", "shared"), cx).await;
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
                            br#"{"id":7,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-a","command":"echo","args":["hello"],"label":"Pi live terminal"}}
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
        assert_eq!(response["result"]["created"], true);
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

    #[test]
    fn request_to_task_maps_ensure_params() {
        let request = parse_request(
            r#"{"id":9,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-a","command":"tmux","args":["attach","-t","pi"],"cwd":"/tmp/work","env":{"FOO":"bar"},"label":"Pi live","closeOnExit":true,"focus":false}}"#,
        )
        .unwrap();
        let task = request_to_task(request);
        assert_eq!(task.id, launcher_task_id("pi-live-a"));
        assert_eq!(task.command.as_deref(), Some("tmux"));
        assert_eq!(task.args, vec!["attach", "-t", "pi"]);
        assert_eq!(task.cwd.as_deref(), Some(Path::new("/tmp/work")));
        assert_eq!(task.env.get("FOO"), Some(&"bar".into()));
        assert_eq!(task.label, "Pi live");
        assert_eq!(task.full_label, "Pi live");
        assert!(task.use_new_terminal);
        assert!(task.allow_concurrent_runs);
        assert_eq!(task.reveal, RevealStrategy::NoFocus);
        assert_eq!(task.reveal_target, RevealTarget::Dock);
        assert_eq!(task.hide, HideStrategy::Always);

        let focused_request = parse_request(
            r#"{"id":10,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-b","command":"echo","args":["hi"],"focus":true}}"#,
        )
        .unwrap();
        let focused_task = request_to_task(focused_request);
        assert_eq!(focused_task.id, launcher_task_id("pi-live-b"));
        assert_eq!(focused_task.reveal, RevealStrategy::Always);
        assert_eq!(focused_task.label, "echo hi");
        assert_eq!(focused_task.hide, HideStrategy::Never);

        let request = parse_request(
            r#"{"id":11,"workspace":"workspace-a","method":"terminal.ensure","params":{"sessionKey":"pi-live-c","command":"echo"}}"#,
        )
        .unwrap();
        let task = request_to_task(request);
        assert_eq!(task.id, launcher_task_id("pi-live-c"));
        assert_eq!(task.label, "echo");
        assert_eq!(task.command_label, "echo");
        assert_eq!(task.reveal, RevealStrategy::NoFocus);
    }

    #[test]
    fn error_response_line_is_bounded_json() {
        let response = error_response_line("boom");
        assert!(response.ends_with('\n'));
        let value: serde_json::Value = serde_json::from_str(response.trim_end()).unwrap();
        assert_eq!(value["error"], "boom");

        let oversized = "x".repeat(MAX_ERROR_BYTES + 32);
        let response = error_response_line(&oversized);
        let value: serde_json::Value = serde_json::from_str(response.trim_end()).unwrap();
        let error = value["error"].as_str().unwrap();
        assert_eq!(error.len(), MAX_ERROR_BYTES);
    }

    #[gpui::test]
    async fn socket_returns_json_error_for_oversized_request(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let server = cx
            .update(|cx| TerminalLauncher::bind(TerminalLauncherRegistry::default(), cx))
            .expect("terminal launcher socket should bind");
        let socket_path = server.socket_path().to_path_buf();

        let response = cx
            .update(|cx| {
                cx.spawn(async move |_| {
                    let mut stream = UnixStream::connect(socket_path).await?;
                    let mut payload = vec![b'a'; MAX_REQUEST_BYTES + 8];
                    payload.push(b'\n');
                    stream.write_all(&payload).await?;
                    let mut response = String::new();
                    BufReader::new(stream).read_line(&mut response).await?;
                    anyhow::Ok(response)
                })
            })
            .await
            .expect("socket should return a protocol error line");

        let response: serde_json::Value =
            serde_json::from_str(response.trim_end()).expect("response should be valid JSON");
        assert!(
            response["error"]
                .as_str()
                .is_some_and(|error| error.contains("maximum size")),
            "unexpected response: {response}"
        );
    }

    #[gpui::test]
    async fn socket_returns_json_error_for_invalid_utf8(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let server = cx
            .update(|cx| TerminalLauncher::bind(TerminalLauncherRegistry::default(), cx))
            .expect("terminal launcher socket should bind");
        let socket_path = server.socket_path().to_path_buf();

        let response = cx
            .update(|cx| {
                cx.spawn(async move |_| {
                    let mut stream = UnixStream::connect(socket_path).await?;
                    stream.write_all(b"\xff\n").await?;
                    let mut response = String::new();
                    BufReader::new(stream).read_line(&mut response).await?;
                    anyhow::Ok(response)
                })
            })
            .await
            .expect("socket should return a protocol error line");

        let response: serde_json::Value =
            serde_json::from_str(response.trim_end()).expect("response should be valid JSON");
        assert!(
            response["error"]
                .as_str()
                .is_some_and(|error| error.contains("UTF-8")),
            "unexpected response: {response}"
        );
    }

    #[gpui::test]
    async fn panel_release_unregisters_from_global_registry(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        init_test(cx);

        let (window_handle, terminal_panel) = init_workspace_with_panel(cx).await;
        let token = terminal_panel.read_with(cx, |panel, _| {
            panel.terminal_control_workspace_token.clone()
        });

        let registered = cx.update(|cx| {
            TerminalLauncher::global(cx)
                .expect("terminal launcher should be global")
                .read(cx)
                .contains_workspace(&token)
        });
        assert!(
            registered,
            "panel construction should register the workspace token"
        );

        window_handle
            .update(cx, |multi_workspace, window, cx| {
                multi_workspace.workspace().update(cx, |workspace, cx| {
                    workspace.remove_panel(&terminal_panel, window, cx);
                });
            })
            .expect("panel should be removable");
        drop(terminal_panel);
        cx.run_until_parked();

        let still_registered = cx.update(|cx| {
            TerminalLauncher::global(cx)
                .expect("terminal launcher should be global")
                .read(cx)
                .contains_workspace(&token)
        });
        assert!(
            !still_registered,
            "panel release should unregister the workspace token from the global registry"
        );
    }
}
