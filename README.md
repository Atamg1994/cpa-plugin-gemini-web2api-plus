# cpa-plugin-gemini-web2api (Gemini-Web2API for CLIProxyAPI)

<p align="center">
  <strong>English</strong> | <a href="./README_EN.md">English (Summary)</a>
</p>

<p align="center">
  <a href="https://github.com/Mag1cFall/Gemini-Web2API"><img src="https://img.shields.io/badge/Upstream-Mag1cFall%2FGemini--Web2API-blue?style=flat-square" alt="Upstream Gemini-Web2API" /></a>
  <a href="https://github.com/router-for-me/CLIProxyAPI"><img src="https://img.shields.io/badge/Host-CLIProxyAPI%20C%20ABI%20v1-emerald?style=flat-square" alt="CLIProxyAPI C ABI v1" /></a>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-green?style=flat-square" alt="MIT License" /></a>
</p>

> **Upstream Attribution & Acknowledgements**  
> This repository is a native **[CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI)** dynamic-library plugin port (C ABI v1 / Schema v10) of **[Mag1cFall/Gemini-Web2API](https://github.com/Mag1cFall/Gemini-Web2API)**.  
> The core Google Gemini Web protocol stack (`gemini.google.com` Bard/StreamGenerate batch RPC, Chrome 142–158 TLS/HTTP2 fingerprint emulation, automatic Cookie rotation, keyless Guest sessions, multi-account load balancing, and multi-protocol translation) originates from **[Mag1cFall/Gemini-Web2API](https://github.com/Mag1cFall/Gemini-Web2API)** under the [MIT License](./LICENSE).

---

## Key Features

- **Pure Go Native Shared Library · Zero External Runtime Dependencies**: Uses `Mag1cFall/fhttp` and `bogdanfinn/tls-client` to emulate Chrome 142–158 TLS/HTTP2 fingerprints (including `x-sec-ch-ua-not-a-border`, `Sec-CH-UA`, weighted platform pools, and automatic IPv6-to-IPv4 `/sorry` redirect fallback) directly inside the compiled shared library (`.dylib` / `.so` / `.dll`)—no Python, Node.js, Playwright, or headless browser required.
- **Full Google Gemini Web Model & Feature Coverage**:
  - **Core Chat & Reasoning Models**: `gemini-default`, `gemini-3.8-flash`, `gemini-3.5-flash-lite`, `gemini-4-carbon`, `gemini-4-argon` (with persistent upstream model-rename tracking, `google/` & `models/` prefix compatibility, and custom model mappings), with Thinking Level controls.
  - **Feature Variants & Multimodal**: `gemini-3.1-flash-image` (image generation & editing), `gemini-gif` (animated GIF generation), `gemini-video` (Veo video generation), `gemini-video-gif` (video-to-GIF generation), `gemini-music` (Lyria music), `gemini-canvas`, `gemini-deep-research`, `gemini-guided-learning`, and audio TTS/STT (`/v1/audio/*`).
  - **Extended Endpoints**: Interactions API (`/v1/interactions`, `/v1beta/interactions`), Gemini Context Caching (`/v1/cachedContents`, `/v1beta/cachedContents`), OpenAI Responses API, and MCP protocol endpoint.
- **Keyless Guest Session + Multi-Source Google Account Pool**:
  - Out-of-the-box **keyless Guest session** support;
  - **One-click isolated local Chrome login** and **Cookie / Playwright StorageState import**;
  - Built-in background Cookie rotation (`RotateCookies`).
- **Native 4-Protocol Input/Output**: Accepts and streams `chat-completions` (OpenAI Chat), `responses` (OpenAI Responses), `anthropic` (Claude Messages), and `gemini` (Google Gemini Native) formats.
- **Complete CLIProxyAPI Plugin Capabilities (All 9 Interfaces)**:
  1. `auth_provider`: Supports clicking **"Start Login"** directly in the ECPA / CPA OAuth dashboard (`auth.login_start` / `auth.login_poll`) to launch an isolated local Chrome window and auto-capture credentials, syncing 1-to-1 with `~/.cli-proxy-api/gemini-web2api-<id>.json`.
  2. `model_provider`: Static + per-credential dynamic discovery of Gemini Web models and capabilities (1M context window).
  3. `model_router`: Routes prefixed (`gemini-web/<model>`), custom `model_mapping` aliases, and unprefixed model requests.
  4. `scheduler`: Delegates to Gemini-Web2API's `AccountPool` (`round-robin`, `fill-first`, and `least-used`), per-account concurrency limits, and per-model cooldown tracking.
  5. `executor`: Synchronous & streaming generation, client tool bridging (XML / Native Function Calling), local SentencePiece token counting, and multimodal file uploads.
  6. `request_lifecycle_plugin`: Tracks request completion and upstream status codes.
  7. `quota_provider`: Reports account subscription tiers (Free / Plus / Pro / Ultra), status, and per-model cooldown recovery timers in the CPA dashboard with one-click reset.
  8. `command_line_plugin`: Adds `--gemini-web2api-status` and `--gemini-web2api-login` CLI flags.
  9. `management_api` + Embedded Web Console (`/v0/resource/plugins/gemini-web2api/accounts`): Service start/stop toggle, Guest session toggle/relaunch, local isolated Chrome login, Cookie/StorageState account import, cooldown management, and live logs.

---

## Architecture

```mermaid
flowchart LR
    Client["Client (OpenAI / Responses / Claude / Gemini)"] --> CPA["CLIProxyAPI Host"]
    CPA -->|"C ABI v1 (pluginabi)"| Plugin["gemini-web2api.{dylib,so,dll}"]
    subgraph Plugin["cpa-plugin-gemini-web2api (In-Process)"]
        Router["Model Router & Scheduler"] --> Runtime["Gemini-Web2API PluginRuntime"]
        Runtime --> Pool["Account Pool & Cooldown Store"]
        Runtime --> Mgr["Account Manager (Guest / CookieRotator / Chrome Auth)"]
        Runtime --> TLS["Chrome 142-157 uTLS / HTTP2 Client"]
    end
    TLS -->|"Bard StreamGenerate / BatchExecute RPC"| Google["gemini.google.com Upstream"]
```

---

## Installation

### Option 1: Install from CLIProxyAPI Plugin Store (Recommended)
Open the CLIProxyAPI Management Center (or EasyCLIProxyAPI desktop app), navigate to **Plugins -> Store**, search for **`Gemini-Web2API`** (`gemini-web2api`), and click **Install**.

### Option 2: Download Prebuilt Binary from GitHub Releases
1. Download the archive for your platform from [Releases](https://github.com/jianli9158/cpa-plugin-gemini-web2api/releases):
   - macOS Apple Silicon: `gemini-web2api_1.0.12_darwin_arm64.zip`
   - macOS Intel: `gemini-web2api_1.0.12_darwin_amd64.zip`
   - Linux x86_64: `gemini-web2api_1.0.12_linux_amd64.zip`
   - Linux ARM64: `gemini-web2api_1.0.12_linux_arm64.zip`
   - Windows x86_64: `gemini-web2api_1.0.12_windows_amd64.zip`
2. Extract the dynamic library (`gemini-web2api.dylib` / `gemini-web2api.so` / `gemini-web2api.dll`) into CLIProxyAPI's plugin directory:
   ```text
   plugins/<goos>/<goarch>/gemini-web2api.{dylib,so,dll}
   ```

### Option 3: Build from Source
#### Prerequisites
- Go 1.26+ with `CGO_ENABLED=1`
- C compiler (macOS: Xcode Command Line Tools; Linux: GCC/Clang; Windows: MinGW-w64 / LLVM-MinGW / Zig)

#### Build Commands
```bash
git clone https://github.com/jianli9158/cpa-plugin-gemini-web2api.git
cd cpa-plugin-gemini-web2api

# Build dynamic library into dist/plugins/<goos>/<goarch>/
make build

# Run unit tests and dlopen C ABI integration tests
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
    gemini-web2api:
      enabled: true
      data_dir: "~/.gemini-web2api"
      guest_enabled: true
      continue_session: false
      per_account_concurrency: 2
      routing_strategy: "round-robin"
      account_order: ""
      model_accounts: ""
      first_event_hedge: "auto"
      first_event_hedge_models: "gemini-4-carbon,gemini-4-argon"
      account_cooldown: "2m"
      session_ttl: "30m"
      init_timeout: "20s"
      model_prefix: "gemini-web/"
      route_unprefixed_models: true
      sync_auth_files: true
```

| Option | Type | Default | Description |
| :--- | :---: | :---: | :--- |
| `data_dir` | `string` | `"~/.gemini-web2api"` | Storage directory for account credentials, cooldown state, and request history SQLite DB |
| `guest_enabled` | `bool` | `true` | Enable keyless anonymous guest (`guest`) session |
| `proxy` | `string` | `""` | Upstream proxy for `gemini.google.com` (`http://`, `https://`, `socks5://`) |
| `continue_session` | `bool` | `false` | Resume and continue persisted web chat sessions across follow-up requests (`false` creates a fresh web chat per request) |
| `per_account_concurrency` | `int` | `2` | Maximum concurrent requests per Google account |
| `routing_strategy` | `string` | `"round-robin"` | Multi-account load balancing strategy (`round-robin`, `fill-first`, or `least-used`) |
| `account_order` | `string` | `""` | Comma-separated account priority list for `fill-first` mode |
| `model_accounts` | `string` | `""` | Restrict models to specific accounts (e.g. `gemini-4-carbon:acc1\|acc2`) |
| `first_event_hedge` | `string` | `"auto"` | Hedge request timing (`auto` / `off` / duration such as `15s`) |
| `first_event_hedge_models` | `string` | `"gemini-4-carbon,gemini-4-argon"` | Comma-separated model list where first-event hedging applies |
| `first_event_timeout` | `string` | `"off"` | Abort and switch accounts if upstream produces no first event within this duration/seconds (`off` or duration) |
| `max_account_switches` | `int` | `-1` | Maximum account failovers per request (`-1` uses automatic pool limit, `0` disables switching) |
| `max_quota_switches` | `string` | `"off"` | Maximum account failovers on quota exhaustion per request (`off`, `auto`, or integer) |
| `account_switch_interval` | `string` | `"off"` | Delay before retrying on a switched account (`off` or duration) |
| `account_cooldown` | `string` | `"2m"` | Default cooldown duration when an account hits rate limits or transient failures |
| `session_ttl` | `string` | `"30m"` | Duration to keep multi-turn conversation affinity pinned to the same account |
| `init_timeout` | `string` | `"20s"` | Timeout for initializing and probing a single account |
| `model_mapping` | `map[string]string` | `{}` | Custom model alias mappings (e.g. `{"my-gemini": "gemini-4-carbon"}`) |
| `model_prefix` | `string` | `"gemini-web/"` | Model routing prefix (e.g. `gemini-web/gemini-4-carbon`) |
| `route_unprefixed_models` | `bool` | `true` | Directly route unprefixed Gemini Web model names (e.g. `gemini-4-carbon`, `gemini-3.1-flash-image`) |
| `sync_auth_files` | `bool` | `true` | Automatically sync/delete 1-to-1 `gemini-web2api-<id>.json` files under `~/.cli-proxy-api/` on account import/delete |
| `mcp_listen` | `string` | `""` | Optional local address for the embedded MCP Streamable HTTP server (e.g. `127.0.0.1:8318` → `http://127.0.0.1:8318/mcp`) |
| `mcp_token` | `string` | `""` | Optional bearer token required by the embedded MCP server when `mcp_listen` is set |

---

## Account Sign-In & Import Guide

Once CLIProxyAPI starts, the plugin starts automatically (and initializes an anonymous guest session if `guest_enabled` is true and no accounts are imported). Three account management options are supported:

### Option 1: One-Click Login via ECPA / CPA Dashboard or Embedded Console
1. Open the **OAuth Login** page in EasyCLIProxyAPI (or CLIProxyAPI Management Center) or the embedded console (`/v0/resource/plugins/gemini-web2api/accounts`), find **`Gemini-Web2API`**, and click **"Start Login"** or **"🌐 Launch Local Chrome Incognito Login"**.
2. An isolated local Chrome / Edge / Brave incognito window opens using a temporary profile directory; once you sign in to `gemini.google.com`, credentials are captured and the window closes automatically.

### Option 2: Paste Cookie / StorageState Import (for Headless / Remote Servers)
In the embedded console, paste a browser `Cookie` request header containing `SAPISID` and `__Secure-1PSID`, Cookie-Editor JSON array, Netscape `cookies.txt`, or Playwright `storage-state.json`, and click **"Import Cookie / StorageState Account"**.

### Option 3: Keyless Guest Session
When `guest_enabled: true`, the plugin maintains an anonymous `guest` session automatically. You can click **"Relaunch Guest"** or **"Stop Guest"** at any time in the embedded console.

---

## Usage Examples

```bash
# Call Gemini 4 Carbon chat model
curl http://127.0.0.1:8317/v1/chat/completions \
  -H "Authorization: Bearer YOUR_CPA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-4-carbon",
    "messages": [{"role": "user", "content": "Hello!"}],
    "stream": true
  }'

# Explicitly route to Gemini-Web2API using the gemini-web/ prefix
curl http://127.0.0.1:8317/v1/chat/completions \
  -H "Authorization: Bearer YOUR_CPA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-web/gemini-3.8-flash",
    "messages": [{"role": "user", "content": "Explain quantum entanglement"}],
    "stream": true
  }'
```

---

## License

Released under the **[MIT License](./LICENSE)**:
- Original project copyright: **[Mag1cFall/Gemini-Web2API](https://github.com/Mag1cFall/Gemini-Web2API)** (`Copyright (c) 2026 Mag1cFall`).
- CLIProxyAPI native plugin port copyright: `Copyright (c) 2026 jianli9158`.
