/// Claude ACP (Agent Client Protocol) harness.
///
/// This module implements Claude Max subscription support inside Warp by communicating
/// with the `claude-agent-acp` binary via JSON-RPC 2.0 over stdin/stdout (ndjson).
///
/// Unlike the legacy `ClaudeHarness` which spawns `claude --dangerously-skip-permissions`
/// as a terminal subprocess, this harness:
///   1. Spawns `node_modules/.bin/claude-agent-acp` as a background Rust process.
///   2. Authenticates via Claude OAuth (from `~/.claude/`) -- no `ANTHROPIC_API_KEY` needed.
///   3. Communicates using JSON-RPC 2.0 method sequence:
///      `initialize` → `session/new` → `session/prompt`
///   4. Streams ndjson notifications back to the terminal.
///
/// Authentication note: ACP uses Claude OAuth tokens exclusively.
/// `ANTHROPIC_API_KEY`, `CLAUDECODE`, `CLAUDE_CODE_NEW_INIT`, and `CLAUDE_CODE_ENTRYPOINT`
/// must be stripped from the environment to prevent auth conflicts.
use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use warp_cli::agent::Harness;
use warpui::{ModelHandle, ModelSpawner};

use crate::ai::agent::conversation::AIConversationId;
use crate::ai::ambient_agents::AmbientAgentTaskId;
use crate::server::server_api::harness_support::HarnessSupportClient;
use crate::server::server_api::ServerApi;
use crate::terminal::model::block::BlockId;
use crate::terminal::CLIAgent;
use crate::util::path::resolve_executable;

use super::super::terminal::{CommandHandle, TerminalDriver};
use super::super::{AgentDriver, AgentDriverError};
use super::{HarnessRunner, ResumePayload, SavePoint, ThirdPartyHarness};

/// Environment variables that must be stripped when spawning the ACP process.
/// ACP uses OAuth-only auth; these vars would cause auth conflicts or make the
/// agent think it's a sub-instance.
const ACP_ENV_VARS_TO_STRIP: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "CLAUDECODE",
    "CLAUDE_CODE_NEW_INIT",
    "CLAUDE_CODE_ENTRYPOINT",
];

/// Name of the ACP binary installed by `npm install @agentclientprotocol/claude-agent-acp`.
const ACP_BINARY_NAME: &str = "claude-agent-acp";

/// Format slug for the server conversation record.
const CLAUDE_ACP_FORMAT: &str = "claude_acp";

/// ACP protocol version.
const ACP_PROTOCOL_VERSION: u32 = 1;

// ─── JSON-RPC message types ──────────────────────────────────────────────────

#[derive(Serialize)]
struct JsonRpcRequest {
    jsonrpc: &'static str,
    id: u64,
    method: &'static str,
    params: Value,
}

#[derive(Deserialize, Debug)]
struct JsonRpcResponse {
    #[allow(dead_code)]
    jsonrpc: String,
    id: Option<u64>,
    result: Option<Value>,
    error: Option<JsonRpcError>,
    // Notification fields (no id). `method` is part of the JSON-RPC spec and
    // present in incoming notification messages; we keep it for completeness.
    #[allow(dead_code)]
    method: Option<String>,
    params: Option<Value>,
}

#[derive(Deserialize, Debug)]
struct JsonRpcError {
    code: i64,
    message: String,
}

// ─── ACP notification types ───────────────────────────────────────────────────

/// The kind of update inside an ACP notification's `params.update.sessionUpdate`.
#[derive(Debug)]
enum AcpEventKind {
    AgentThoughtChunk { text: String },
    AgentMessageChunk { text: String },
    ToolCall { tool_name: String, tool_call_id: String },
    ToolCallUpdate { tool_call_id: String, status: String },
    UsageUpdate {
        #[allow(dead_code)]
        used: Option<u64>,
        cost_amount: Option<f64>,
    },
    Unknown,
}

impl AcpEventKind {
    fn from_notification(params: &Value) -> Self {
        let update = &params["update"];
        let kind = update["sessionUpdate"].as_str().unwrap_or("");

        match kind {
            "agent_thought_chunk" => {
                let text = update["content"]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                AcpEventKind::AgentThoughtChunk { text }
            }
            "agent_message_chunk" => {
                let content = &update["content"];
                let text = if content["type"].as_str() == Some("text") {
                    content["text"].as_str().unwrap_or("").to_string()
                } else {
                    String::new()
                };
                AcpEventKind::AgentMessageChunk { text }
            }
            "tool_call" => {
                let tool_name = update["_meta"]["claudeCode"]["toolName"]
                    .as_str()
                    .or_else(|| update["title"].as_str())
                    .unwrap_or("")
                    .to_string();
                let tool_call_id = update["toolCallId"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                AcpEventKind::ToolCall { tool_name, tool_call_id }
            }
            "tool_call_update" => {
                let tool_call_id = update["toolCallId"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                let status = update["status"].as_str().unwrap_or("").to_string();
                AcpEventKind::ToolCallUpdate { tool_call_id, status }
            }
            "usage_update" => {
                let used = update["used"].as_u64();
                let cost_amount = update["cost"]["amount"].as_f64();
                AcpEventKind::UsageUpdate { used, cost_amount }
            }
            _ => AcpEventKind::Unknown,
        }
    }
}

// ─── ACP process client ───────────────────────────────────────────────────────

/// Low-level ACP process manager. Owns the child process and its stdin/stdout.
struct AcpProcessClient {
    #[allow(dead_code)]
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl AcpProcessClient {
    /// Spawn the ACP binary and return an initialised client.
    ///
    /// Strips environment variables that would interfere with OAuth authentication.
    async fn spawn(binary_path: &str, working_dir: &Path) -> Result<Self> {
        // Build clean environment: inherit everything except the blocklisted vars.
        let env: HashMap<OsString, OsString> = std::env::vars_os()
            .filter(|(k, _)| {
                let k_str = k.to_string_lossy();
                !ACP_ENV_VARS_TO_STRIP
                    .iter()
                    .any(|blocked| k_str == *blocked)
            })
            .collect();

        let mut child = Command::new("node")
            .arg(binary_path)
            .current_dir(working_dir)
            .env_clear()
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| format!("Failed to spawn ACP binary at '{binary_path}'"))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("Failed to open ACP stdin"))?;
        let stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| anyhow!("Failed to open ACP stdout"))?,
        );

        Ok(Self {
            child,
            stdin,
            stdout,
            next_id: 1,
        })
    }

    /// Write a single JSON-RPC request line to the ACP process stdin.
    async fn send(&mut self, method: &'static str, params: Value) -> Result<u64> {
        let id = self.next_id;
        self.next_id += 1;
        let request = JsonRpcRequest {
            jsonrpc: "2.0",
            id,
            method,
            params,
        };
        let mut line = serde_json::to_string(&request)
            .with_context(|| format!("Failed to serialize JSON-RPC request for '{method}'"))?;
        line.push('\n');
        self.stdin
            .write_all(line.as_bytes())
            .await
            .with_context(|| format!("Failed to write to ACP stdin for method '{method}'"))?;
        self.stdin.flush().await?;
        Ok(id)
    }

    /// Read the next ndjson line from stdout. Returns `None` on EOF.
    async fn read_line(&mut self) -> Result<Option<JsonRpcResponse>> {
        let mut line = String::new();
        let n = self
            .stdout
            .read_line(&mut line)
            .await
            .context("Failed to read from ACP stdout")?;
        if n == 0 {
            return Ok(None);
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let response: JsonRpcResponse = serde_json::from_str(trimmed)
            .with_context(|| format!("Failed to parse ACP ndjson line: {trimmed}"))?;
        Ok(Some(response))
    }

    /// Send a request and wait for the response with the matching id,
    /// processing any notifications that arrive first.
    async fn call(
        &mut self,
        method: &'static str,
        params: Value,
        on_notification: &mut impl FnMut(&JsonRpcResponse),
    ) -> Result<Value> {
        let id = self.send(method, params).await?;
        loop {
            match self.read_line().await? {
                None => {
                    return Err(anyhow!(
                        "ACP process closed stdout while waiting for response to '{method}' (id={id})"
                    ))
                }
                Some(msg) => {
                    if msg.id == Some(id) {
                        // This is the response to our request.
                        if let Some(err) = msg.error {
                            return Err(anyhow!(
                                "ACP error for '{method}': [{}] {}",
                                err.code,
                                err.message
                            ));
                        }
                        return Ok(msg.result.unwrap_or(Value::Null));
                    } else {
                        // This is a notification or another response.
                        on_notification(&msg);
                    }
                }
            }
        }
    }
}

// ─── ACP session runner ───────────────────────────────────────────────────────

/// State of the ACP harness runner.
#[allow(dead_code)]
enum AcpRunnerState {
    Preexec,
    Running {
        conversation_id: AIConversationId,
        block_id: BlockId,
    },
}

/// Output accumulator that collects ACP streaming events into displayable text.
struct AcpOutputCollector {
    text: String,
    active_tools: HashMap<String, String>, // tool_call_id -> tool_name
}

impl AcpOutputCollector {
    fn new() -> Self {
        Self {
            text: String::new(),
            active_tools: HashMap::new(),
        }
    }

    /// Process an ACP notification and return text to append to the display.
    fn process_notification(&mut self, msg: &JsonRpcResponse) -> Option<String> {
        let params = msg.params.as_ref()?;
        let kind = AcpEventKind::from_notification(params);

        match kind {
            AcpEventKind::AgentThoughtChunk { text } if !text.is_empty() => {
                // Display thoughts in a dimmed style using ANSI escape codes.
                Some(format!("\x1b[2m{text}\x1b[0m"))
            }
            AcpEventKind::AgentMessageChunk { text } if !text.is_empty() => {
                self.text.push_str(&text);
                Some(text)
            }
            AcpEventKind::ToolCall { tool_name, tool_call_id } => {
                self.active_tools.insert(tool_call_id.clone(), tool_name.clone());
                Some(format!("\r\n\x1b[36m[{tool_name}]\x1b[0m "))
            }
            AcpEventKind::ToolCallUpdate { tool_call_id, status } if status == "completed" => {
                if let Some(name) = self.active_tools.remove(&tool_call_id) {
                    Some(format!("\x1b[32m✓ {name}\x1b[0m\r\n"))
                } else {
                    None
                }
            }
            AcpEventKind::UsageUpdate { cost_amount, .. } => {
                if let Some(cost) = cost_amount {
                    log::debug!("ACP usage cost: ${cost:.4}");
                }
                None
            }
            _ => None,
        }
    }
}

/// Locates the `claude-agent-acp` binary by searching common locations.
///
/// Search order:
/// 1. `node_modules/.bin/claude-agent-acp` relative to `working_dir`
/// 2. `node_modules/.bin/claude-agent-acp` relative to `$HOME`
/// 3. The binary on `PATH` (via `resolve_executable`)
fn find_acp_binary(working_dir: &Path) -> Option<PathBuf> {
    // 1. Project-local node_modules
    let local = working_dir
        .join("node_modules")
        .join(".bin")
        .join(ACP_BINARY_NAME);
    if local.exists() {
        return Some(local);
    }

    // 2. Home directory node_modules
    if let Some(home) = dirs::home_dir() {
        let home_local = home
            .join("node_modules")
            .join(".bin")
            .join(ACP_BINARY_NAME);
        if home_local.exists() {
            return Some(home_local);
        }
    }

    // 3. PATH resolution
    resolve_executable(ACP_BINARY_NAME).map(PathBuf::from)
}

/// Runner that drives a single ACP prompt session.
pub(crate) struct ClaudeAcpRunner {
    prompt: String,
    working_dir: PathBuf,
    client: Arc<dyn HarnessSupportClient>,
    server_api: Arc<ServerApi>,
    terminal_driver: ModelHandle<TerminalDriver>,
    state: Mutex<AcpRunnerState>,
    /// Pre-existing conversation id when resuming; `None` for new runs.
    preexisting_conversation_id: Option<AIConversationId>,
}

impl ClaudeAcpRunner {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        prompt: &str,
        working_dir: &Path,
        server_api: Arc<ServerApi>,
        terminal_driver: ModelHandle<TerminalDriver>,
    ) -> Result<Self, AgentDriverError> {
        let client: Arc<dyn HarnessSupportClient> = server_api.clone();
        Ok(Self {
            prompt: prompt.to_string(),
            working_dir: working_dir.to_path_buf(),
            client,
            server_api,
            terminal_driver,
            state: Mutex::new(AcpRunnerState::Preexec),
            preexisting_conversation_id: None,
        })
    }

    /// Run the full ACP session: initialize → session/new → session/prompt.
    ///
    /// Streams output to the terminal via stdin injection into the active CLI session.
    async fn run_acp_session(
        &self,
        binary_path: &str,
        foreground: &ModelSpawner<AgentDriver>,
    ) -> Result<()> {
        let mut acp = AcpProcessClient::spawn(binary_path, &self.working_dir).await?;

        // 1. Initialize the ACP protocol.
        let init_params = json!({
            "protocolVersion": ACP_PROTOCOL_VERSION,
            "clientCapabilities": { "textFiles": true }
        });
        let mut noop = |_: &JsonRpcResponse| {};
        acp.call("initialize", init_params, &mut noop).await?;
        log::info!("ACP: initialized");

        // 2. Create a new session.
        let session_params = json!({
            "cwd": self.working_dir.to_string_lossy(),
            "permissionMode": "bypassPermissions",
            "mcpServers": []
        });
        let session_result = acp
            .call("session/new", session_params, &mut noop)
            .await?;
        let session_id = session_result["sessionId"]
            .as_str()
            .ok_or_else(|| anyhow!("ACP session/new did not return a sessionId"))?
            .to_string();
        log::info!("ACP: session created: {session_id}");

        // 3. Send the prompt and stream notifications.
        let prompt_params = json!({
            "sessionId": session_id,
            "prompt": [{ "type": "text", "text": self.prompt }]
        });

        let terminal_driver = self.terminal_driver.clone();
        let mut collector = AcpOutputCollector::new();

        // Process notifications as they stream in.
        let prompt_id = acp.send("session/prompt", prompt_params).await?;
        loop {
            match acp.read_line().await? {
                None => break,
                Some(msg) => {
                    if msg.id == Some(prompt_id) {
                        // Final response to session/prompt — session turn complete.
                        if let Some(err) = msg.error {
                            return Err(anyhow!(
                                "ACP session/prompt error: [{}] {}",
                                err.code,
                                err.message
                            ));
                        }
                        log::info!("ACP: prompt turn complete");
                        break;
                    }

                    // It's a notification — process and route to terminal.
                    if let Some(text) = collector.process_notification(&msg) {
                        let text_clone = text.clone();
                        let driver_clone = terminal_driver.clone();
                        let _ = foreground
                            .spawn(move |_, ctx| {
                                driver_clone.update(ctx, |driver, ctx| {
                                    driver.send_text_to_cli(text_clone, ctx);
                                });
                            })
                            .await;
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg_attr(not(target_family = "wasm"), async_trait)]
#[cfg_attr(target_family = "wasm", async_trait(?Send))]
impl HarnessRunner for ClaudeAcpRunner {
    async fn start(
        &self,
        foreground: &ModelSpawner<AgentDriver>,
    ) -> Result<CommandHandle, AgentDriverError> {
        // Locate the ACP binary.
        let binary_path = find_acp_binary(&self.working_dir)
            .ok_or_else(|| AgentDriverError::HarnessSetupFailed {
                harness: ACP_BINARY_NAME.to_string(),
                reason: format!(
                    "'{ACP_BINARY_NAME}' not found. Install it with:\n  npm install @agentclientprotocol/claude-agent-acp"
                ),
            })?;
        let binary_str = binary_path.to_string_lossy().to_string();

        // Register the conversation on the server.
        let conversation_id = match self.preexisting_conversation_id {
            Some(id) => {
                log::info!("ACP: resuming conversation {id}");
                id
            }
            None => {
                let id = self
                    .client
                    .create_external_conversation(CLAUDE_ACP_FORMAT)
                    .await
                    .map_err(|e| {
                        log::error!("ACP: failed to create external conversation: {e}");
                        AgentDriverError::ConfigBuildFailed(e)
                    })?;
                log::info!("ACP: created conversation {id}");
                id
            }
        };

        // Launch a synthetic terminal command to create a visible block.
        // The command's output block will receive the streamed ACP text.
        let display_command = format!(
            "echo '[Claude ACP] Starting Claude Max session...' && cat"
        );
        let terminal_driver = self.terminal_driver.clone();
        let command_handle = foreground
            .spawn(move |_, ctx| {
                terminal_driver.update(ctx, |driver, ctx| driver.execute_command(&display_command, ctx))
            })
            .await
            .map_err(|_| AgentDriverError::InvalidRuntimeState)??
            .await?;

        let block_id = command_handle.block_id().clone();

        *self.state.lock() = AcpRunnerState::Running {
            conversation_id,
            block_id: block_id.clone(),
        };

        // Run the ACP session in a background task so start() can return
        // the CommandHandle immediately. The background task signals completion
        // via the terminal's exit mechanism when done.
        let binary_str_clone = binary_str.clone();
        let foreground_clone = foreground.clone();
        let terminal_driver_clone = self.terminal_driver.clone();
        let prompt = self.prompt.clone();
        let working_dir = self.working_dir.clone();
        let client = self.client.clone();

        // We run the ACP session in a tokio task.
        let acp_runner = ClaudeAcpRunner {
            prompt,
            working_dir,
            client,
            server_api: self.server_api.clone(),
            terminal_driver: terminal_driver_clone.clone(),
            state: Mutex::new(AcpRunnerState::Preexec),
            preexisting_conversation_id: None,
        };

        tokio::spawn(async move {
            match acp_runner
                .run_acp_session(&binary_str_clone, &foreground_clone)
                .await
            {
                Ok(()) => {
                    log::info!("ACP: session completed successfully");
                    // Send /exit to close the synthetic `cat` command.
                    let _ = foreground_clone
                        .spawn(move |_, ctx| {
                            terminal_driver_clone.update(ctx, |driver, ctx| {
                                driver.send_text_to_cli("\x04".to_string(), ctx); // Ctrl-D / EOF
                            });
                        })
                        .await;
                }
                Err(e) => {
                    log::error!("ACP: session error: {e:#}");
                    let err_text = format!("\r\n\x1b[31m[Claude ACP Error] {e}\x1b[0m\r\n");
                    let _ = foreground_clone
                        .spawn(move |_, ctx| {
                            terminal_driver_clone.update(ctx, |driver, ctx| {
                                driver.send_text_to_cli(err_text, ctx);
                                driver.send_text_to_cli("\x04".to_string(), ctx);
                            });
                        })
                        .await;
                }
            }
        });

        Ok(command_handle)
    }

    async fn save_conversation(
        &self,
        _save_point: SavePoint,
        _foreground: &ModelSpawner<AgentDriver>,
    ) -> Result<()> {
        // ACP manages its own session state internally via OAuth + Claude's cloud storage.
        // No transcript upload is required on our side.
        Ok(())
    }

    async fn exit(&self, foreground: &ModelSpawner<AgentDriver>) -> Result<()> {
        log::info!("ACP: sending EOF to terminate session");
        let terminal_driver = self.terminal_driver.clone();
        foreground
            .spawn(move |_, ctx| {
                terminal_driver.update(ctx, |driver, ctx| {
                    driver.send_text_to_cli("\x04".to_string(), ctx); // Ctrl-D
                });
            })
            .await
            .map_err(|_| anyhow::anyhow!("Agent driver dropped while sending ACP exit signal"))
    }
}

// ─── ThirdPartyHarness implementation ────────────────────────────────────────

/// Claude ACP harness — uses Claude Max subscription via OAuth, no API key required.
pub(crate) struct ClaudeAcpHarness;

#[cfg_attr(not(target_family = "wasm"), async_trait)]
#[cfg_attr(target_family = "wasm", async_trait(?Send))]
impl ThirdPartyHarness for ClaudeAcpHarness {
    fn harness(&self) -> Harness {
        Harness::Claude
    }

    fn cli_agent(&self) -> CLIAgent {
        CLIAgent::Claude
    }

    fn install_docs_url(&self) -> Option<&'static str> {
        Some("https://www.npmjs.com/package/@agentclientprotocol/claude-agent-acp")
    }

    fn validate(&self) -> Result<(), AgentDriverError> {
        // ACP validation: check that `node` is available (ACP runs as a Node.js binary).
        if crate::util::path::resolve_executable("node").is_none() {
            return Err(AgentDriverError::HarnessSetupFailed {
                harness: ACP_BINARY_NAME.to_string(),
                reason: "Node.js ('node') is required for Claude ACP. Install from https://nodejs.org".to_string(),
            });
        }
        // The ACP binary itself is resolved at runtime (in `start()`), because the working
        // directory may vary between runs (local vs. project-local node_modules).
        Ok(())
    }

    fn build_runner(
        &self,
        prompt: &str,
        _system_prompt: Option<&str>,
        resumption_prompt: Option<&str>,
        working_dir: &Path,
        _task_id: Option<AmbientAgentTaskId>,
        server_api: Arc<ServerApi>,
        terminal_driver: ModelHandle<TerminalDriver>,
        _resume: Option<ResumePayload>,
    ) -> Result<Box<dyn HarnessRunner>, AgentDriverError> {
        let owned_prompt = match resumption_prompt {
            Some(preamble) if !preamble.is_empty() => format!("{preamble}\n\n{prompt}"),
            _ => prompt.to_string(),
        };
        Ok(Box::new(ClaudeAcpRunner::new(
            &owned_prompt,
            working_dir,
            server_api,
            terminal_driver,
        )?))
    }
}
