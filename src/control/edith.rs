//! Persistent Antigravity (`agy`) bridge for E.D.I.T.H.
//!
//! Keeps one warm `agy --input-format stream-json --output-format stream-json`
//! process alive so DeskDive's real-time Gemini Live voice/vision loop can
//! delegate terminal commands, app launches, Blender/FreeCAD MCP modeling,
//! coding, web searches, and system troubleshooting to Antigravity with full
//! conversation memory and zero cold-start penalty.
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

use super::ControlError;
use crate::desktop::DesktopError;

const TASK_TIMEOUT: Duration = Duration::from_secs(180);

struct AgWorker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl AgWorker {
    fn agy_bin() -> PathBuf {
        if let Ok(path) = std::env::var("EDITH_AGY_BIN") {
            let p = PathBuf::from(path);
            if !p.as_os_str().is_empty() {
                return p;
            }
        }
        if let Ok(home) = std::env::var("HOME") {
            let local = PathBuf::from(home).join(".local/bin/agy");
            if local.exists() {
                return local;
            }
        }
        PathBuf::from("agy")
    }

    fn spawn() -> Result<Self, ControlError> {
        let mut cmd = Command::new(Self::agy_bin());
        cmd.args([
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--dangerously-skip-permissions",
            "--no-server",
            "--print-timeout",
            "180s",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

        if let Ok(home) = std::env::var("HOME") {
            cmd.current_dir(home);
        }

        let mut child = cmd.spawn().map_err(|err| {
            ControlError::from(DesktopError::Unavailable(format!(
                "Failed to start Antigravity (agy): {err}"
            )))
        })?;
        let stdin = child.stdin.take().ok_or_else(|| {
            ControlError::from(DesktopError::Unavailable("agy stdin unavailable".into()))
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            ControlError::from(DesktopError::Unavailable("agy stdout unavailable".into()))
        })?;

        Ok(Self {
            child,
            stdin,
            stdout: BufReader::new(stdout),
        })
    }

    async fn ask(&mut self, prompt: &str) -> Result<String, ControlError> {
        let line = json!({
            "event": "user",
            "message": {
                "role": "user",
                "content": [{ "type": "text", "text": prompt }]
            }
        });
        let mut payload = serde_json::to_vec(&line)
            .map_err(|err| ControlError::InvalidRequest(err.to_string()))?;
        payload.push(b'\n');

        self.stdin.write_all(&payload).await.map_err(|err| {
            ControlError::from(DesktopError::Backend(format!("agy write failed: {err}")))
        })?;
        self.stdin.flush().await.map_err(|err| {
            ControlError::from(DesktopError::Backend(format!("agy flush failed: {err}")))
        })?;

        let mut buf = String::new();
        loop {
            buf.clear();
            let n = tokio::time::timeout(TASK_TIMEOUT, self.stdout.read_line(&mut buf))
                .await
                .map_err(|_| {
                    ControlError::from(DesktopError::Backend("Antigravity task timed out".into()))
                })?
                .map_err(|err| {
                    ControlError::from(DesktopError::Backend(format!("agy read failed: {err}")))
                })?;
            if n == 0 {
                return Err(DesktopError::Backend("Antigravity worker exited".into()).into());
            }
            let trimmed = buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };
            if value.get("event").and_then(Value::as_str) == Some("result") {
                let res = &value["result"];
                let status = res["status"].as_str().unwrap_or("UNKNOWN");
                let response = res["response"].as_str().unwrap_or("").trim().to_owned();
                if status == "SUCCESS" {
                    return Ok(if response.is_empty() {
                        "Done.".to_owned()
                    } else {
                        response
                    });
                }
                let err_msg = res["error"]
                    .as_str()
                    .unwrap_or("Antigravity returned an error");
                return Err(DesktopError::Backend(if response.is_empty() {
                    err_msg.to_owned()
                } else {
                    format!("{err_msg}: {response}")
                })
                .into());
            }
        }
    }
}

fn worker_slot() -> &'static Mutex<Option<AgWorker>> {
    static WORKER: OnceLock<Mutex<Option<AgWorker>>> = OnceLock::new();
    WORKER.get_or_init(|| Mutex::new(None))
}

pub(super) async fn run_task(prompt: &str) -> Result<String, ControlError> {
    let prompt = prompt.trim();
    if prompt.is_empty() {
        return Err(ControlError::InvalidRequest(
            "Empty antigravity task".into(),
        ));
    }

    let mut guard = worker_slot().lock().await;
    if guard
        .as_mut()
        .is_some_and(|w| matches!(w.child.try_wait(), Ok(Some(_)) | Err(_)))
    {
        *guard = None;
    }
    if guard.is_none() {
        *guard = Some(AgWorker::spawn()?);
    }

    let result = guard.as_mut().unwrap().ask(prompt).await;
    if result.is_err() {
        // Drop broken worker so the next command starts cleanly.
        *guard = None;
    }
    result
}
