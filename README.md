# cpa-plugin-gemini-web2api-plus (Gemini-Web2API Plus for CLIProxyAPI)

<p align="center">
  <img src="./logo.png" alt="Gemini-Web2API Plus Logo" width="112" height="112" />
</p>

<p align="center">
  <a href="https://github.com/Mag1cFall/Gemini-Web2API"><img src="https://img.shields.io/badge/Upstream-Mag1cFall%2FGemini--Web2API%20v0.2.4%2B-blue?style=flat-square" alt="Upstream Gemini-Web2API" /></a>
  <a href="https://github.com/router-for-me/CLIProxyAPI"><img src="https://img.shields.io/badge/Host-CLIProxyAPI%20C%20ABI%20v1-emerald?style=flat-square" alt="CLIProxyAPI C ABI v1" /></a>
  <a href="https://github.com/rapro-lab/cpa-plugin-gemini-web2api-plus/releases"><img src="https://img.shields.io/github/v/release/rapro-lab/cpa-plugin-gemini-web2api-plus?style=flat-square" alt="Latest Release" /></a>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-green?style=flat-square" alt="MIT License" /></a>
</p>

> **Upstream Attribution & Acknowledgements**  
> **Gemini-Web2API Plus** (`gemini-web2api-plus`) is an actively maintained, English-first native **[CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI)** dynamic-library plugin (C ABI v1 / Schema v10) built on **[Mag1cFall/Gemini-Web2API](https://github.com/Mag1cFall/Gemini-Web2API)** (`v0.2.4+`) and the original CLIProxyAPI plugin port by **[jianli9158/cpa-plugin-gemini-web2api](https://github.com/jianli9158/cpa-plugin-gemini-web2api)** (`v1.3.5`) under the [MIT License](./LICENSE).
>
> It uses an isolated plugin ID (`gemini-web2api-plus`), isolated data directory (`~/.gemini-web2api-plus`), isolated auth prefix (`gemini-web2api-plus-*.json`), and isolated management routes (`/v0/management/gemini-web2api-plus/*`) so it can safely coexist with other Gemini Web plugins without conflicts.

---

## What's New in Gemini-Web2API Plus (`v1.3.0`)

- **Synced to Upstream `jianli9158` `v1.1.4`–`v1.3.5` Major Upgrades**:
  - **Desktop Profile & In-Process SpiderMonkey WAA Signer**: Adds `client_profile` (`desktop` default or `web`), desktop client headers/transport hooks (`SOURCE_JXP=40`), and an embedded SpiderMonkey v159 WAA BotGuard runtime (`resident_worker`: `waa` | `browser` | `off`, `warm_workers`, `max_active_workers`, `warm_startup_concurrency`, `waa_shards`, `resident_browser`) so desktop BotGuard attestations run in-process without spinning up resident headless browsers by default.
  - **CPA v8 Management & Native Host Scheduling Compatibility**: Dynamic CPA `v8` (`/v8/management/plugin-routes/*`) + legacy `/v0/management/*` routing, `X-CPA-Plugin-Generation` / `X-CPA-Plugin-SHA256` WebUI support resilient to host URL rebasing (`oh-my-cpa`), `ModelRouteTargetProvider` when credentials are registered in host AuthManager, `SelectionID` host-dispatched `ExcludeCandidates` filtering + `429 Retry-After` reporting, and direct session-affinity fallback (preserving Plus's `least-used` + `AvoidedModels` logic).
  - **Long Prompt Auto-Chunking, AID Resume & Responses Compaction**: Splits oversized prompts seamlessly (`SplitLongPrompt` + sequential `ofs=0`/`ofs=1` sends), resumes interrupted generations via `channel.records` AID lookup, supports `/v1/responses/compact` (`isResponsesCompactAlt`), handles sequential/thinking fallbacks, and adds prewarm + strict shutdown drain (`applyMu` + `inflightWG`).
  - **Persistent Camoufox Profile Reuse & Storage Hygiene**: Persists `camoufox-profile` per account (auto-migrating BiDi cookies on first relogin), prevents masked proxy passwords (`*****`) from overwriting real proxies in `update`/`relogin`, batches SQLite retention deletes cleanly, and enforces exact exported symbol scripts (`exports_darwin.txt`, `exports_linux.map`, `exports_windows.def`).
- **Included from `v1.2.x` (`Mag1cFall v0.2.4` + `jianli9158 v1.1.0`–`v1.1.3`)**:
  - **Camoufox Per-Account Fingerprint Isolation + Chrome Fallback**: `login_browser: auto` automatically prefers a locally installed **Camoufox** executable (persisting independent hardware, Canvas, WebGL, Audio, Font, and timezone fingerprints per account in `camoufox-fingerprint.json`, strictly read-only with zero auto-downloads), including Camoufox 0.5+ multi-version cache + broader Windows path discovery, falling back cleanly to Chrome Incognito.
  - **Protocol, Tool Bridge & Scheduling**: Chrome 142–159 TLS/HTTP2 profiles, IPv6-to-IPv4 `/sorry` CAPTCHA fallback, `SameModelIDs` / `ModelGroup` identity tracking, `<prohibit_tool_calling>` stripping, required parameter summaries on delta continuations (`declaredSummary`), `task_thinking`, `pending_chats` cleanup, rotating proxy exit probing (`ReleaseExit`), and progressive `awaitTurn` polling.
  - **Multi-Client Context Accuracy (Plus Exclusive)**: Tool-definition overlap deduplication across delta continuation turns (`toolTokens`), action-only read preamble guard (`ToolClaim`), and near-1M Claude compaction support preserved cleanly.
- **100% English Localization**: Console UI, CLI flags, API errors, logs, comments, and documentation fully localized in English.
- **Embedded MCP Streamable HTTP Server**:
  - Expose Gemini Web media & research tools (`generate_image`, `create_video_task`, `get_video_status`, `generate_music`, `start_deep_research`, `get_deep_research`, `web_search`) to any MCP client (Claude Code, Cursor, Antigravity, etc.) via optional `mcp_listen` (e.g. `127.0.0.1:8318` → `http://127.0.0.1:8318/mcp`) + optional `mcp_token` bearer auth, as well as the plugin management `/mcp` route (`localmcp` SSH reverse tunnel intentionally omitted).
- **Upgraded Embedded Web Console** (`/v0/resource/plugins/gemini-web2api-plus/accounts`):
  - Live Camoufox / Chrome detection badges, `Profile` & `WAA` runtime badges, per-login browser engine selector (`auto` / `camoufox` / `chrome`), and `🦊 Camoufox Isolated` account badges.
  - Official **5-hour and 7-day quota bars** with countdowns and one-click **Refresh Quotas**.
  - **Per-account & global proxy probing** (latency, exit IP, Google `/sorry` CAPTCHA detection).
  - **24h Request Activity** table backed by SQLite `requestdb` (TTFT, total latency, tokens, status codes, errors).

---

## Key Features

- **Pure Go Native Shared Library · Zero External Runtime Dependencies**: No Python, Node.js, Playwright, or headless browser required at runtime (`.dylib` / `.so` / `.dll`).
- **Full Google Gemini Web Model & Feature Coverage**:
  - **Chat & Reasoning**: Dynamic discovery of all account models (`gemini-default`, `gemini-3.8-flash`, `gemini-4-carbon`, `gemini-4-argon`, `gemini-4-hydrogen`, `gemini-4-neon`, etc.) with 1M context window and Thinking Level controls.
  - **Multimodal & Media**: `gemini-3.1-flash-image` (Nano Banana 2), `gemini-gif`, `gemini-video` (Veo), `gemini-video-gif`, `gemini-music` (Lyria), `gemini-deep-research`, `gemini-canvas`, `gemini-guided-learning`, plus audio TTS/STT (`/v1/audio/*`).
  - **Native 4-Protocol Input/Output**: `chat-completions` (OpenAI Chat), `responses` (OpenAI Responses), `anthropic` (Claude Messages), and `gemini` (Google Gemini Native).
- **All 9 CLIProxyAPI Plugin Capabilities**: `auth_provider`, `model_provider`, `model_router`, `scheduler`, `executor`, `request_lifecycle_plugin`, `quota_provider`, `command_line_plugin` (`--gemini-web2api-plus-status`, `--gemini-web2api-plus-login`), and `management_api` + Embedded Web Console.

---

## Architecture

```mermaid
flowchart LR
    Client["Client (OpenAI / Responses / Claude / Gemini)"] --> CPA["CLIProxyAPI Host"]
    MCPClient["MCP Client (Claude Code / Cursor / etc.)"] -->|"Streamable HTTP /mcp"| Plugin
    CPA -->|"C ABI v1 (pluginabi)"| Plugin["gemini-web2api-plus.{dylib,so,dll}"]
    subgraph Plugin["cpa-plugin-gemini-web2api-plus (In-Process)"]
        Router["Model Router & Scheduler"] --> Runtime["Gemini-Web2API PluginRuntime"]
        Runtime --> Pool["Account Pool, Quotas & Cooldown Store"]
        Runtime --> Mgr["Account Manager (Guest / CookieRotator / Chrome Auth)"]
        Runtime --> TLS["Chrome 142-158 uTLS / HTTP2 Client"]
    end
    TLS -->|"Bard StreamGenerate / BatchExecute RPC"| Google["gemini.google.com Upstream"]
```

---

## Installation

### Option 1: Install from CLIProxyAPI Plugin Store (Recommended)
Open the CLIProxyAPI Management Center (or EasyCLIProxyAPI desktop app), go to **Plugins -> Store**, search for **`Gemini-Web2API Plus`** (`gemini-web2api-plus`), and click **Install**.

### Option 2: Download Prebuilt Binary from GitHub Releases
1. Download the archive for your platform from [Releases](https://github.com/rapro-lab/cpa-plugin-gemini-web2api-plus/releases):
   - macOS Apple Silicon: `gemini-web2api-plus_1.4.0_darwin_arm64.zip`
   - macOS Intel: `gemini-web2api-plus_1.4.0_darwin_amd64.zip`
   - Linux x86_64: `gemini-web2api-plus_1.4.0_linux_amd64.zip`
   - Linux ARM64: `gemini-web2api-plus_1.4.0_linux_arm64.zip`
   - Windows x86_64: `gemini-web2api-plus_1.4.0_windows_amd64.zip`
   - Windows ARM64: `gemini-web2api-plus_1.4.0_windows_arm64.zip`
2. Extract `gemini-web2api-plus.{dylib,so,dll}` into CLIProxyAPI's plugin directory:
   ```text
   plugins/<goos>/<goarch>/gemini-web2api-plus.{dylib,so,dll}
   ```

### Option 3: Build from Source
#### Prerequisites
- Go 1.27+ with `CGO_ENABLED=1`
- C compiler (macOS: Xcode Command Line Tools; Linux: GCC/Clang; Windows: MinGW-w64 / LLVM-MinGW / Zig)

```bash
git clone https://github.com/rapro-lab/cpa-plugin-gemini-web2api-plus.git
cd cpa-plugin-gemini-web2api-plus

# Build shared library into dist/plugins/<goos>/<goarch>/
make build

# Run unit tests and native C ABI tests
make test
```

---

## Configuration (`config.yaml`)

Enable the plugin in CLIProxyAPI's `config.yaml`:

```yaml
plugins:
  enabled: true
  dir: "plugins"
  configs:
    gemini-web2api-plus:
      enabled: true
      data_dir: "~/.gemini-web2api-plus"
      guest_enabled: false
      save_history: false
      continue_session: false
      per_account_concurrency: 2
      routing_strategy: "least-used"
      account_order: ""
      model_accounts: ""
      first_event_hedge: "off"
      first_event_hedge_models: "gemini-4-carbon,gemini-4-argon,gemini-neon,gemini-helium"
      first_event_timeout: "45s"
      max_account_switches: -1
      max_quota_switches: "auto"
      account_switch_interval: "off"
      replay_inline_limit: 250000
      archive_mode: "history"
      account_cooldown: "2m"
      session_ttl: "30m"
      init_timeout: "20s"
      model_prefix: "gemini-web-plus/"
      route_unprefixed_models: true
      sync_auth_files: true
      log_level: "info"
      log_file: false
      task_thinking: false
      login_browser: "auto"      # auto (Camoufox if installed, else Chrome) | camoufox | chrome
      camoufox_path: ""          # optional path to local Camoufox executable or .app
      chrome_path: ""            # optional path to local Chrome / Edge / Brave
      client_profile: "desktop"  # desktop (WAA/resident BotGuard) | web
      resident_worker: "waa"     # waa (in-process SpiderMonkey) | browser | off
      warm_workers: -1           # pre-warmed workers on startup (-1 all, 0 off)
      max_active_workers: 0      # max concurrent resident workers (0 unlimited)
      warm_startup_concurrency: 2
      waa_shards: 0              # dedicated WAA OS thread shards (0 auto)
      # Optional embedded MCP Streamable HTTP server:
      mcp_listen: "127.0.0.1:8318"
      mcp_token: ""
```

| Option | Type | Default | Description |
| :--- | :---: | :---: | :--- |
| `data_dir` | `string` | `"~/.gemini-web2api-plus"` | Isolated directory for account credentials, cooldowns, and SQLite request DB |
| `guest_enabled` | `bool` | `true` | Enable keyless anonymous guest session fallback |
| `proxy` | `string` | `""` | Upstream proxy for `gemini.google.com` (`http://`, `https://`, `socks5://`; comma-separated pool supported) |
| `save_history` | `bool` | `false` | Save generated conversations to Google Gemini Web history |
| `continue_session` | `bool` | `false` | Resume persisted web chats across follow-up requests |
| `per_account_concurrency` | `int` | `2` | Maximum concurrent requests per Google account |
| `routing_strategy` | `string` | `"round-robin"` | Multi-account strategy: `round-robin`, `fill-first`, or `least-used` |
| `account_order` | `string` | `""` | Comma-separated account priority list for `fill-first` mode |
| `model_accounts` | `string` | `""` | Restrict models to specific accounts (e.g. `gemini-4-carbon:acc1\|acc2`) |
| `first_event_hedge` | `string` | `"auto"` | Backup hedge request timing (`auto`, `off`, or duration like `15s`) |
| `first_event_hedge_models` | `string` | `"gemini-4-carbon,gemini-4-argon,gemini-neon,gemini-helium"` | Comma-separated model list eligible for first-event hedging |
| `first_event_timeout` | `string` | `"off"` | Abort and switch accounts if no first event arrives within duration/seconds (`off`, `45`, or `45s`) |
| `max_account_switches` | `int` | `-1` | Max non-quota failovers per request (`-1` automatic, `0` disabled) |
| `max_quota_switches` | `string` | `"off"` | Max failovers on quota exhaustion (`off`, `auto`, or non-negative integer) |
| `account_switch_interval` | `string` | `"off"` | Delay before retrying on a switched account (`off`, `2`, or `2s`) |
| `replay_inline_limit` | `int` | `250000` | Max inline prompt runes before conversation history is archived into `message.txt` (lower = faster web UI, higher = fewer uploads) |
| `archive_mode` | `string` | `"history"` | Archive mode when the limit is exceeded: `history` (older turns only, latest user turn stays inline) or `full` (entire conversation goes to `message.txt`) |
| `account_cooldown` | `string` | `"2m"` | Default cooldown duration on transient failures or rate limits |
| `session_ttl` | `string` | `"30m"` | Multi-turn conversation affinity duration |
| `init_timeout` | `string` | `"20s"` | Timeout for initializing and probing a single account |
| `hidden_models` | `string` | `"gemini-canvas,gemini-guided-learning,predefined-gems"` | Comma-separated model IDs hidden from public API (`""` exposes all) |
| `model_mapping` | `object \| string` | `{}` | Custom model alias map (YAML/JSON map or comma-separated `alias:model_id` string) |
| `model_prefix` | `string` | `"gemini-web2api-plus/"` | Explicit routing prefix (e.g. `gemini-web-plus/` or `gemini-web2api-plus/gemini-4-carbon`) |
| `route_unprefixed_models` | `bool` | `true` | Route unprefixed Gemini Web model names directly when ready |
| `sync_auth_files` | `bool` | `true` | Automatically sync `gemini-web2api-plus-<id>.json` files under `~/.cli-proxy-api/` |
| `log_level` | `enum` | `"info"` | Internal plugin runtime log level (`debug`, `info`, `warn`, `error`) |
| `log_file` | `bool` | `false` | Write rotating `gemini-web2api-plus.log` file inside `data_dir` |
| `mcp_listen` | `string` | `""` | Optional local address for the embedded MCP Streamable HTTP server (e.g. `127.0.0.1:8318`) |
| `mcp_token` | `string` | `""` | Optional bearer token for the embedded MCP server |
| `task_thinking` | `bool` | `false` | Allow explicit Chat thinking levels on `-task` models when supported by the chat policy |
| `login_browser` | `enum` | `"auto"` | Isolated login browser strategy: `auto` (Camoufox first, Chrome fallback), `camoufox`, or `chrome` |
| `camoufox_path` | `string` | `""` | Optional path to a locally installed Camoufox binary or macOS `.app` bundle |
| `chrome_path` | `string` | `""` | Optional path to a locally installed Chrome / Chromium / Edge / Brave executable |
| `client_profile` | `enum` | `"desktop"` | Outbound Gemini profile (`desktop` with WAA/BotGuard or `web`) |
| `resident_worker` | `enum` | `"waa"` | WAA/BotGuard signer mode (`waa` in-process SpiderMonkey, `browser` headless Chrome, or `off`) |
| `warm_workers` | `int` | `-1` | Pre-warmed workers on startup (`-1` all accounts, `0` disabled) |
| `max_active_workers` | `int` | `0` | Maximum concurrent resident account workers (`0` unlimited) |
| `warm_startup_concurrency` | `int` | `2` | Background WAA/resident worker startup concurrency |
| `waa_shards` | `int` | `0` | Dedicated OS thread shards for in-process WAA execution (`0` auto) |
| `resident_browser` | `bool` | `false` | Deprecated alias for `resident_worker=browser` |

---

## Account Sign-In & Embedded MCP

### Sign In to Google Gemini Web
1. Open the embedded console at `http://127.0.0.1:8317/v0/resource/plugins/gemini-web2api-plus/accounts` (or click **Gemini Web Plus** in EasyCLIProxyAPI / CPA Management Center).
2. Click **"Launch Isolated Browser Login"** (uses locally installed Camoufox for per-account fingerprint isolation when present, falling back to an isolated local Chrome window; auto-captures credentials and closes) or paste a `Cookie` header / Cookie-Editor JSON / Netscape `cookies.txt` / Playwright `storage-state.json`.

### Connect an MCP Client (Image, Video, Music, Deep Research, Web Search)
Set `mcp_listen: "127.0.0.1:8318"` in `config.yaml`, restart CPA, and point your MCP client to:

```json
{
  "mcpServers": {
    "gemini-web2api-plus": {
      "url": "http://127.0.0.1:8318/mcp"
    }
  }
}
```

---

## Usage Examples

```bash
# Call Gemini Web model directly
curl http://127.0.0.1:8317/v1/chat/completions \
  -H "Authorization: Bearer YOUR_CPA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-4-carbon",
    "messages": [{"role": "user", "content": "Hello!"}],
    "stream": true
  }'

# Explicitly route to Gemini-Web2API Plus using the gemini-web-plus/ prefix
curl http://127.0.0.1:8317/v1/chat/completions \
  -H "Authorization: Bearer YOUR_CPA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-web-plus/gemini-3.8-flash",
    "messages": [{"role": "user", "content": "Explain quantum entanglement"}],
    "stream": true
  }'
```

---

## License

Released under the **[MIT License](./LICENSE)**:
- Original project copyright: **[Mag1cFall/Gemini-Web2API](https://github.com/Mag1cFall/Gemini-Web2API)** (`Copyright (c) 2026 Mag1cFall`).
- CLIProxyAPI native plugin port copyright: **[jianli9158/cpa-plugin-gemini-web2api](https://github.com/jianli9158/cpa-plugin-gemini-web2api)** (`Copyright (c) 2026 jianli9158`).
- Gemini-Web2API Plus fork & enhancements copyright: `Copyright (c) 2026 rapro-lab`.
