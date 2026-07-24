use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use collections::HashMap;
use serde::{Deserialize, Serialize};
use task::{HideStrategy, RevealStrategy, SpawnInTerminal, TaskId};
use zed_actions::RevealTarget;

pub const TERMINAL_CONTROL_SOCKET_ENV: &str = "ZED_TERMINAL_CONTROL_SOCKET";
pub const TERMINAL_CONTROL_WORKSPACE_ENV: &str = "ZED_TERMINAL_CONTROL_WORKSPACE";
const MAX_REQUEST_BYTES: usize = 64 * 1024;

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
    Create(TerminalCreateParams),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCreateParams {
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
}

#[derive(Debug, Deserialize)]
struct RawLaunchRequest {
    id: u64,
    workspace: String,
    method: String,
    #[serde(default)]
    params: serde_json::Value,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TerminalLauncherResponse {
    Created { terminal_id: u64 },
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

    let raw: RawLaunchRequest = serde_json::from_str(raw)
        .context("invalid terminal launcher request")?;

    let method = match raw.method.as_str() {
        "terminal.create" => {
            let params: TerminalCreateParams = serde_json::from_value(raw.params)
                .context("invalid terminal launcher request")?;
            TerminalLaunchMethod::Create(params)
        }
        _ => bail!("invalid terminal launcher request: unsupported method"),
    };

    Ok(TerminalLaunchRequest {
        id: raw.id,
        workspace_token: raw.workspace,
        method,
    })
}

#[allow(dead_code)]
pub fn request_to_task(request: TerminalLaunchRequest) -> SpawnInTerminal {
    let TerminalLaunchMethod::Create(create) = request.method;
    let label = create
        .label
        .clone()
        .filter(|label| !label.is_empty())
        .unwrap_or_else(|| {
            if create.args.is_empty() {
                create.command.clone()
            } else {
                format!("{} {}", create.command, create.args.join(" "))
            }
        });
    let command_label = if create.args.is_empty() {
        create.command.clone()
    } else {
        format!("{} {}", create.command, create.args.join(" "))
    };

    SpawnInTerminal {
        id: TaskId(format!("terminal-launcher-{}", request.id)),
        full_label: label.clone(),
        label,
        command: Some(create.command),
        args: create.args,
        command_label,
        cwd: create.cwd,
        env: create.env,
        use_new_terminal: true,
        allow_concurrent_runs: true,
        reveal: RevealStrategy::Always,
        reveal_target: RevealTarget::Dock,
        hide: if create.close_on_exit {
            HideStrategy::Always
        } else {
            HideStrategy::Never
        },
        ..Default::default()
    }
}

pub fn success_response(id: u64, response: TerminalLauncherResponse) -> TerminalLauncherSuccess {
    let result = match response {
        TerminalLauncherResponse::Created { terminal_id } => {
            serde_json::json!({ "terminalId": terminal_id })
        }
    };
    TerminalLauncherSuccess { id, result }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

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
    fn parses_terminal_create_request() {
        let request = parse_request(
            r#"{"id":7,"workspace":"workspace-a","method":"terminal.create","params":{"command":"echo","args":["hello"],"label":"Probe","closeOnExit":true}}"#,
        )
        .unwrap();
        assert_eq!(request.id, 7);
        assert_eq!(request.workspace_token, "workspace-a");
        let TerminalLaunchMethod::Create(create) = request.method;
        assert_eq!(create.command, "echo");
        assert_eq!(create.args, vec!["hello"]);
        assert!(create.close_on_exit);
    }

    #[test]
    fn rejects_invalid_request() {
        let error = parse_request(r#"{"method":"terminal.create"}"#).unwrap_err();
        assert!(error.to_string().contains("invalid terminal launcher request"));
    }

    #[test]
    fn serializes_created_terminal_id() {
        let response = success_response(7, TerminalLauncherResponse::Created { terminal_id: 42 });
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({
                "id": 7,
                "result": { "terminalId": 42 }
            })
        );
    }
}
