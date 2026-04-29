# Claude Code ACP Integration Plan

## Executive Summary

Currently, Warp integrates Claude Code by **spawning the `claude` CLI as a subprocess** and piping prompts through stdin (see `app/src/ai/agent_sdk/driver/harness/claude_code.rs`). This approach works but has limitations:
- No real-time streaming of agent thoughts/tool calls
- Limited control over the agent lifecycle
- Subprocess overhead and communication complexity
- Dependency on CLI being installed

**Goal**: Migrate to **ACP (Agent Client Protocol)** for a native experience with:
- ✅ Structured streaming (thoughts, tool calls, results)
- ✅ Better error handling and cancellation
- ✅ Direct JSON-RPC communication (no CLI wrapper needed)
- ✅ Persistent stateful sessions for multi-turn conversations
- ✅ Real-time UI updates for tool execution

---

## Current Architecture Analysis

### Existing Components

1. **Harness System** (`app/src/ai/agent_sdk/driver/harness/`)
   - `ThirdPartyHarness` trait — defines interface for external agent CLIs
   - `ClaudeHarness` — implements Claude Code via subprocess
   - `HarnessRunner` — lifecycle management (start, save, exit, cleanup)

2. **Claude Code Implementation** (`claude_code.rs`)
   - Spawns `claude --session-id <uuid> < prompt.txt`
   - Manages config files (`~/.claude.json`, `~/.claude/config/settings.json`)
   - Uploads transcripts to server for resumption
   - Parent bridge for ambient agent communication

3. **Terminal Driver** (`app/src/ai/agent_sdk/driver/terminal.rs`)
   - Executes commands in Warp's terminal
   - Handles command output streaming

4. **CLI Enums** (`crates/warp_cli/src/agent.rs`)
   - `Harness::Claude` (aliased as `claude-code`)
   - `CLIAgent::Claude`

---

## ACP Protocol Overview

ACP communicates via **JSON-RPC 2.0 over stdin/stdout** (newline-delimited JSON).

### Key Lifecycle
```
1. Spawn:       node_modules/.bin/claude-agent-acp
2. Initialize:  {"jsonrpc":"2.0","id":1,"method":"initialize","params":{...}}
3. New Session: {"jsonrpc":"2.0","id":2,"method":"session/new","params":{...}}
4. Prompt:      {"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{...}}
5. Stream:      (receive notifications: thoughts, tool_calls, results)
```

### Authentication
- **OAuth-only** (no `ANTHROPIC_API_KEY`)
- Uses cached credentials from `~/.claude/` (created by `claude login`)
- Must strip `ANTHROPIC_API_KEY` from environment

### Event Streaming
| Event | Description | UI Treatment |
|-------|-------------|--------------|
| `agent_thought_chunk` | Agent thinking | Gray/italic, collapsible |
| `agent_message_chunk` | Agent output text | Normal text |
| `tool_call` | Tool execution start | Terminal/file/search icon |
| `tool_call_update` | Tool progress/completion | Live updates |
| `usage_update` | Context window & cost | Status bar |

---

## Implementation Plan

### Phase 1: ACP Client Foundation (High Priority)

#### 1.1 Add ACP Dependencies

**File**: `app/Cargo.toml`

Add Rust dependencies for JSON-RPC and process management:
```toml
[dependencies]
serde_json.workspace = true  # Already present
tokio.workspace = true       # Already present
async-process = "2.0"         # For spawning ACP process
futures = "0.3"               # Stream handling
```

**Alternatives to consider:**
- Use existing `Command` execution infrastructure in Warp
- Leverage `terminal::model::session::ExecuteCommandOptions` for consistency

#### 1.2 Create ACP Client Module

**New Files**:
- `app/src/ai/agent_sdk/driver/harness/acp/` (new directory)
  - `mod.rs` — public API
  - `client.rs` — JSON-RPC client (spawn, send, receive)
  - `protocol.rs` — request/response types
  - `stream.rs` — event parsing and routing
  - `auth.rs` — OAuth credential handling

**Key Structures**:
```rust
pub struct AcpClient {
    process: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: AtomicU64,
}

pub enum AcpEvent {
    ThoughtChunk { text: String },
    MessageChunk { text: String },
    ToolCall { id: String, name: String, input: Value },
    ToolUpdate { id: String, status: ToolStatus, output: Option<Value> },
    UsageUpdate { tokens: u64, cost: f64 },
}

pub struct AcpSession {
    session_id: String,
    client: Arc<Mutex<AcpClient>>,
}
```

---

### Phase 2: Harness Integration (High Priority)

#### 2.1 Create `ClaudeAcpHarness`

**New File**: `app/src/ai/agent_sdk/driver/harness/claude_acp.rs`

Implement `ThirdPartyHarness` for ACP:
```rust
pub(crate) struct ClaudeAcpHarness;

#[async_trait]
impl ThirdPartyHarness for ClaudeAcpHarness {
    fn harness(&self) -> Harness {
        Harness::Claude  // Reuse existing enum value
    }

    fn cli_agent(&self) -> CLIAgent {
        CLIAgent::ClaudeAcp  // New variant
    }

    fn validate(&self) -> Result<(), AgentDriverError> {
        // Check for node_modules/.bin/claude-agent-acp
        validate_acp_binary_installed()
    }

    async fn fetch_resume_payload(...) -> Result<Option<ResumePayload>, AgentDriverError> {
        // Fetch ACP session state from server
        // Map to ResumePayload::ClaudeAcp(AcpResumeInfo)
    }

    fn build_runner(...) -> Result<Box<dyn HarnessRunner>, AgentDriverError> {
        Ok(Box::new(ClaudeAcpRunner::new(...)))
    }
}
```

#### 2.2 Create `ClaudeAcpRunner`

Stateful runner managing ACP lifecycle:
```rust
struct ClaudeAcpRunner {
    acp_client: Arc<Mutex<AcpClient>>,
    session_id: String,
    working_dir: PathBuf,
    terminal_driver: ModelHandle<TerminalDriver>,
    server_api: Arc<ServerApi>,
    event_stream: Arc<Mutex<UnboundedReceiver<AcpEvent>>>,
}

#[async_trait]
impl HarnessRunner for ClaudeAcpRunner {
    async fn start(&self, foreground: &ModelSpawner<AgentDriver>) 
        -> Result<CommandHandle, AgentDriverError> 
    {
        // 1. Spawn ACP process
        // 2. Send initialize request
        // 3. Send session/new request
        // 4. Send session/prompt request
        // 5. Start event processing loop
        // 6. Return CommandHandle that resolves when session completes
    }

    async fn save_conversation(&self, save_point: SavePoint, ...) -> Result<()> {
        // Upload session state to server
    }

    async fn exit(&self, ...) -> Result<()> {
        // Send cancel request or kill process
    }
}
```

#### 2.3 Event Processing Loop

**Key Challenge**: Map ACP streaming events to Warp's terminal UI

**Approach**:
```rust
async fn process_acp_events(
    event_rx: UnboundedReceiver<AcpEvent>,
    terminal_driver: ModelHandle<TerminalDriver>,
    foreground: ModelSpawner<AgentDriver>,
) {
    while let Some(event) = event_rx.recv().await {
        match event {
            AcpEvent::ThoughtChunk { text } => {
                // Append to "thinking" block (collapsible UI)
            }
            AcpEvent::ToolCall { id, name, input } => {
                // Create new output block for tool execution
                // Show "Running: <tool_name>" with appropriate icon
            }
            AcpEvent::ToolUpdate { id, status, output } => {
                // Update existing tool block with progress/result
            }
            AcpEvent::MessageChunk { text } => {
                // Append to main response text
            }
            AcpEvent::UsageUpdate { tokens, cost } => {
                // Update status bar / context usage UI
            }
        }
    }
}
```

---

### Phase 3: CLI & Configuration (Medium Priority)

#### 3.1 Update CLI Enums

**File**: `crates/warp_cli/src/agent.rs`

Add new CLI agent variant:
```rust
pub enum CLIAgent {
    Claude,      // Existing (subprocess CLI)
    ClaudeAcp,   // New (ACP protocol)
    // ...
}
```

**Question for User**: Should we:
- **Option A**: Replace existing `Claude` harness with ACP (breaking change)
- **Option B**: Add `ClaudeAcp` as separate harness (gradual migration)
- **Option C**: Use feature flag to switch between implementations

#### 3.2 Binary Installation Check

ACP requires `@agentclientprotocol/claude-agent-acp` npm package.

**Install Detection**:
```rust
fn validate_acp_binary_installed() -> Result<(), AgentDriverError> {
    let possible_paths = [
        "node_modules/.bin/claude-agent-acp",
        "../node_modules/.bin/claude-agent-acp",
        "../../node_modules/.bin/claude-agent-acp",
    ];
    
    for path in possible_paths {
        if Path::new(path).exists() {
            return Ok(());
        }
    }
    
    Err(AgentDriverError::HarnessSetupFailed {
        harness: "claude-acp".into(),
        reason: "claude-agent-acp not found. Install with: npm install @agentclientprotocol/claude-agent-acp".into(),
    })
}
```

#### 3.3 OAuth Credential Handling

**File**: `app/src/ai/agent_sdk/driver/harness/acp/auth.rs`

```rust
fn prepare_acp_environment() -> Result<HashMap<OsString, OsString>> {
    let mut env = std::env::vars_os().collect::<HashMap<_, _>>();
    
    // CRITICAL: Remove API key to enforce OAuth
    env.remove(OsString::from("ANTHROPIC_API_KEY"));
    env.remove(OsString::from("CLAUDE"));
    env.remove(OsString::from("CLAUDE_CODE_NEW_INIT"));
    env.remove(OsString::from("CLAUDE_CODE_ENTRYPOINT"));
    
    Ok(env)
}
```

---

### Phase 4: UI Enhancements (Medium Priority)

#### 4.1 Streaming UI Components

**Goals**:
- Real-time display of agent thoughts (collapsible gray text)
- Live tool execution updates (terminal-style output)
- Context usage indicator (token count + cost)

**Files to Modify**:
- `app/src/terminal/view/agent_output_view.rs` (if exists)
- `app/src/ai/harness_display.rs`
- UI rendering for `SerializedBlock` with ACP event types

**UI Mockup**:
```
┌─ Agent Thinking ─────────────────────────┐
│ I need to search for the configuration   │ (gray, italic)
│ file and then read its contents...       │
└───────────────────────────────────────────┘

┌─ Running: glob ───────────────────────────┐
│ $ glob **/*.config.json                   │
│ Found 3 matches                           │
└───────────────────────────────────────────┘

┌─ Running: read ───────────────────────────┐
│ Reading: config/app.config.json           │
│ Lines: 1-50 (total: 250)                  │
└───────────────────────────────────────────┘

Here's the configuration file you requested... (normal text)

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Context: 45k / 200k tokens | Cost: $0.23
```

#### 4.2 Progress Indicators

Add spinners/progress bars for long-running tools:
```rust
match tool_status {
    ToolStatus::Running => show_spinner(),
    ToolStatus::Completed => show_checkmark(),
    ToolStatus::Failed => show_error_icon(),
}
```

---

### Phase 5: Testing & Validation (High Priority)

#### 5.1 Unit Tests

**File**: `app/src/ai/agent_sdk/driver/harness/acp/tests.rs`

Test coverage:
- [ ] ACP client initialization
- [ ] Request/response parsing
- [ ] Event stream handling
- [ ] Error conditions (process crash, malformed JSON)
- [ ] Cancellation handling

#### 5.2 Integration Tests

**File**: `crates/integration/tests/agent_acp_test.rs`

End-to-end tests:
- [ ] Start ACP session and send prompt
- [ ] Receive and parse streaming events
- [ ] Save and resume session
- [ ] Handle tool execution
- [ ] Graceful shutdown

#### 5.3 Manual Testing Checklist

- [ ] Simple prompt ("What is 2+2?")
- [ ] Multi-turn conversation
- [ ] Tool-heavy task (file search + read + edit)
- [ ] Long-running task with periodic saves
- [ ] Session resume after interrupt
- [ ] Error handling (invalid auth, network failure)
- [ ] UI rendering of all event types

---

### Phase 6: Migration & Rollout (Low Priority)

#### 6.1 Feature Flag

**File**: `crates/warp_core/src/features.rs`

```rust
pub enum FeatureFlag {
    // ...
    ClaudeAcp,
}
```

Enable via:
- User setting in Warp preferences
- CLI flag: `warp agent --harness claude-acp`
- Environment variable: `WARP_USE_CLAUDE_ACP=1`

#### 6.2 Gradual Rollout Strategy

**Week 1-2**: Internal dogfooding
- Enable for Warp team members
- Monitor telemetry for errors/crashes
- Gather UI/UX feedback

**Week 3-4**: Beta channel release
- Enable for opt-in beta users
- A/B test: 50% ACP, 50% subprocess CLI
- Compare performance metrics (latency, success rate)

**Week 5+**: Stable release
- Default to ACP for all users
- Keep subprocess CLI as fallback (feature flag)
- Deprecation timeline for old implementation

#### 6.3 Telemetry

Track key metrics:
- ACP session start latency
- Event processing throughput (events/sec)
- Error rates (auth failures, protocol errors)
- User engagement (session duration, turn count)
- Cost savings (if applicable)

---

## Technical Decisions & Trade-offs

### Decision 1: Rust ACP Client vs FFI to TypeScript

**Option A: Native Rust client** (Recommended)
- ✅ Type safety & memory safety
- ✅ No FFI overhead
- ✅ Better error handling
- ❌ More implementation work

**Option B: FFI to TypeScript ACP SDK**
- ✅ Reuse existing TypeScript ACP client
- ❌ FFI complexity (neon, node-bindgen)
- ❌ Node.js runtime dependency in Rust code

**Recommendation**: **Option A** — Native Rust for better integration with Warp's architecture.

---

### Decision 2: Replace or Coexist with Subprocess CLI?

**Option A: Replace entirely**
- ✅ Cleaner codebase
- ❌ Breaking change for users

**Option B: Coexist with feature flag**
- ✅ Gradual migration
- ✅ Fallback if ACP has issues
- ❌ Maintain two implementations

**Recommendation**: **Option B** — Start with coexistence, deprecate subprocess CLI in 6-12 months.

---

### Decision 3: Event Processing Architecture

**Option A: Single async task** (Recommended)
- Simple linear processing of events
- Easier to reason about state

**Option B: Actor model**
- Separate actors for each event type
- Better concurrency for heavy workloads

**Recommendation**: **Option A** — Start simple, refactor to actors if performance bottlenecks emerge.

---

## Questions for Stakeholders

1. **Priority**: Is this a P0 (blocking other work) or P1 (next quarter)?
2. **Scope**: Do we want to support resumption from day 1, or ship MVP without it?
3. **UI**: Should we match Claude Code desktop app UI, or create Warp-native design?
4. **Deployment**: Beta channel first, or straight to stable with feature flag?
5. **Fallback**: Keep subprocess CLI indefinitely, or sunset after 6 months?

---

## Dependencies & Blockers

### External Dependencies
- `@agentclientprotocol/claude-agent-acp` npm package (exists, stable)
- Anthropic OAuth service (already in use for CLI)

### Internal Dependencies
- Terminal output rendering system
- Server API for transcript upload/download
- Feature flag infrastructure

### Potential Blockers
- ACP protocol changes (mitigate: version negotiation)
- OAuth credential expiry handling
- Performance degradation from event processing overhead

---

## Success Metrics

| Metric | Target |
|--------|--------|
| ACP session start latency | < 3s (vs 5-8s for subprocess) |
| Event processing latency | < 100ms per event |
| Error rate | < 1% of sessions |
| User satisfaction | > 4.5/5 in feedback surveys |
| Adoption rate | > 80% of agent users within 3 months |

---

## Estimated Timeline

| Phase | Duration | Dependencies |
|-------|----------|--------------|
| Phase 1: ACP Client Foundation | 1-2 weeks | None |
| Phase 2: Harness Integration | 2-3 weeks | Phase 1 |
| Phase 3: CLI & Config | 1 week | Phase 2 |
| Phase 4: UI Enhancements | 2-3 weeks | Phase 2, design review |
| Phase 5: Testing | 1-2 weeks | Phases 1-4 |
| Phase 6: Rollout | 2-4 weeks | Phase 5 |
| **Total** | **9-15 weeks** | |

**Parallel Work Opportunities**:
- UI design (Phase 4) can start during Phase 2
- Testing infrastructure (Phase 5) can start during Phase 1

---

## Next Steps

1. **Review this plan** with team (product, eng, design)
2. **Answer open questions** (see section above)
3. **Create GitHub epic/issues** for tracking
4. **Assign owners** for each phase
5. **Kick off Phase 1** (ACP Client Foundation)
