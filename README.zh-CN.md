# tauri-plugin-background（中文文档）

面向 **Tauri 2** 的长时后台服务管理插件。它用一个统一的、类型安全、非阻塞的
生命周期 API 管理：

- 外部进程 / sidecar（`process`）
- 进程内异步任务（`task`）
- 进程内 axum HTTP server（`http`）
- 完全自定义的 `Service` / `RunningService`

supervisor 统一负责 preflight、启动就绪、存活探针、自动重启/退避、优雅关闭、
强制关闭和事件流，所以所有服务类型的行为一致。

> English README: [README.md](README.md)

## 特性

- 桌面优先：Windows / macOS / Linux（v1）
- 核心 `src/core` 不依赖 Tauri，Tauri 层只是适配器
- `Service` + `RunningService` 抽象；支持闭包式 `ServiceBuilder`
- 生产级重启策略：`Never` / `OnFailure` / `Always` / `OnUnhealthy`
- 指数退避 + jitter、连续尝试上限、稳定运行后重置、crash-loop → `Failed`
- 启动探针 + liveness、失败/成功阈值、Unhealthy 自动重启
- 优雅关闭（默认 5s）→ 强制关闭（默认 2s）
- process 适配器：Windows Job Object、Unix process group、Linux
  `PR_SET_PDEATHSIG`、stdout/stderr 日志流
- 应用退出：`RunEvent::ExitRequested` → 并行 stop_all → 全局 deadline → force kill
- 事件与命令类型化；`ts-rs` 生成 TypeScript 类型
- 动态 `create` 只有显式 opt-in 的 factory 才能使用
- `dependsOn` 依赖 DAG：依赖先启动、依赖方先停止，配置与运行时双重环检测
- 运行时 `reload` 热替换服务定义，无需重启应用
- 每服务日志环形缓冲、轮转、磁盘历史与 cursor 查询
- 进程 CPU/内存指标、每服务审计历史
- enable/disable 持久化、配置文件监听、按服务 ID 的 ACL scope
- 跨进程共享服务注册表：常驻模型/推理服务只加载一次，其他进程发现并复用
- observe-only HTTP/WebSocket 后端监控、gRPC 健康探针，以及真实托管的
  gRPC/WebSocket 客户端适配器
- 带 token 的本地回环控制面、期望状态持久化、事务化配置 apply、日志脱敏

## 文档

- [架构说明](docs/ARCHITECTURE.md)
- [安全模型](SECURITY.md)
- [贡献指南](CONTRIBUTING.md)
- [发版说明](docs/RELEASE.md)

## Feature flags

| Feature | 能力 |
|---|---|
| `process` | `ProcessFactory` / `ProcessServiceBuilder`，sidecar 与任意进程 |
| `task` | `TaskServiceBuilder`，进程内 async 闭包 |
| `http` | `HttpServiceBuilder`，进程内 axum server |
| `http-probe` | 基于 `reqwest` 的内置 HTTP health probe |
| `metrics` | 基于 `sysinfo` 的进程 CPU/内存采样 |
| `observe` | `http-observe` 外部 HTTP 后端监控 |
| `websocket-observe` | `http-observe` 的 WebSocket 握手监控 |
| `grpc-probe` | 标准 gRPC health check 探针 |
| `grpc-client` | 托管 gRPC channel 服务（`grpc-client` kind） |
| `websocket-client` | 自动重连 WebSocket 客户端服务（`websocket-client` kind） |
| `control` | 带 token 的本地回环控制服务/客户端与 `/metrics` |
| `tracing` | 通过 `tracing` crate 输出带 `service` 字段的结构化生命周期事件（不安装 subscriber） |

默认 `default = []`，按需开启。MSRV 为 Rust **1.95**。

## 安装

```toml
[dependencies]
tauri-plugin-background = { version = "0.1", features = ["process", "task"] }
```

```sh
pnpm add tauri-plugin-background
```

## 快速开始

### 1. 注册插件

```rust
use tauri_plugin_background::{
    BackgroundBuilder, LogStream, ServiceEvent, ServiceMeta, TaskServiceBuilder,
};

tauri::Builder::default()
    .plugin(
        BackgroundBuilder::<tauri::Wry>::new()
            .register_service(|_app| {
                let meta = ServiceMeta {
                    id: "heartbeat".into(),
                    name: "Heartbeat".into(),
                    kind: "task".into(),
                    description: None,
                    tags: vec![],
                };

                TaskServiceBuilder::new(meta)
                    .auto_start(true)
                    .task(|ctx| async move {
                        let mut ticker =
                            tokio::time::interval(std::time::Duration::from_secs(1));
                        loop {
                            tokio::select! {
                                _ = ctx.cancel.cancelled() => break,
                                _ = ticker.tick() => {
                                    ctx.events.emit(ServiceEvent::Log {
                                        id: ctx.id.clone(),
                                        stream: LogStream::Stdout,
                                        line: "heartbeat".into(),
                                        timestamp: 0,
                                    });
                                }
                            }
                        }
                        Ok(())
                    })
                    .build()
                    .expect("task config")
            })
            .build(),
    )
    .run(tauri::generate_context!())
    .expect("error while running tauri application");
```

### 2. 配置权限

capability 中加入：

```json
{
  "permissions": ["background:default"]
}
```

`background:default` 包含 `list` / `status` / `readiness` / `start` / `stop` /
`restart`，以及只读的 `logs` / `metrics` / `history` / `state` / `states` /
共享服务查询。
以下权限需要单独添加：

- `background:allow-kill`
- `background:allow-stop-all`
- `background:allow-create`
- `background:allow-remove`
- `background:allow-reload`
- `background:allow-reload-config`
- `background:allow-clear-logs`
- `background:allow-clear-history`
- `background:allow-enable`
- `background:allow-disable`

针对单个服务的命令支持 Tauri command scope：

```json
{
  "permissions": [
    {
      "identifier": "background:allow-start",
      "allow": [{ "id": "inference-service" }]
    },
    {
      "identifier": "background:allow-stop",
      "allow": [{ "id": "*" }],
      "deny": [{ "id": "database" }]
    }
  ]
}
```

空 scope 表示不限制（向后兼容）。`list` / `states` / `stop_all` 会按同一
scope 过滤。

### 3. Rust 调用

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
let started = background.start("heartbeat").await?;
let services = background.list().await;
```

### 4. TypeScript 调用

```ts
import {
  getServiceLogs,
  listServices,
  startService,
  stopService,
  onServiceStatus,
  onServiceLog
} from 'tauri-plugin-background'

await startService('heartbeat')
const services = await listServices()
const recent = await getServiceLogs('heartbeat', 50)
const unlisten = await onServiceStatus(({ snapshot }) => console.log(snapshot))
```

## 非声明式（纯 Rust 代码）使用

`plugins.background.services` 不是必需的。所有服务都可以在 Rust 里用 builder
构造并注册；此时 `tauri.conf.json` 只需要 capability：

```json
{ "permissions": ["background:default", "background:allow-kill"] }
```

### 代码注册 task / process / HTTP 服务

```rust
use std::sync::Arc;
use tauri::Manager;
use tauri_plugin_background::{
    BackgroundBuilder, HttpServiceBuilder, ProcessGraceful, ProcessServiceBuilder,
    ServiceMeta, TaskServiceBuilder,
};

fn meta(id: &str, kind: &str) -> ServiceMeta {
    ServiceMeta {
        id: id.into(),
        name: id.into(),
        kind: kind.into(),
        description: None,
        tags: vec![],
    }
}

tauri::Builder::default()
    .plugin(
        BackgroundBuilder::<tauri::Wry>::new()
            // 进程内 async 任务
            .register_service(|_app| {
                TaskServiceBuilder::new(meta("worker", "task"))
                    .auto_start(true)
                    .task(|ctx| async move {
                        let mut ticker = tokio::time::interval(
                            std::time::Duration::from_secs(1),
                        );
                        loop {
                            tokio::select! {
                                _ = ctx.cancel.cancelled() => break,
                                _ = ticker.tick() => { /* 执行任务 */ }
                            }
                        }
                        Ok(())
                    })
                    .build()
                    .expect("worker task")
            })
            // 外部进程 / sidecar
            .register_service(|app| {
                let program = app
                    .path()
                    .resolve_external_bin("model-server")
                    .expect("sidecar binary");
                ProcessServiceBuilder::new(meta("model-server", "process"), program)
                    .args(["--port", "9527"])
                    .env("RUST_LOG", "info")
                    .capture_logs(true)
                    .graceful(ProcessGraceful::StdinClose)
                    .auto_start(true)
                    .build()
            })
            // 进程内 axum server
            .register_service(|_app| {
                HttpServiceBuilder::new(
                    meta("admin-api", "http"),
                    "127.0.0.1:3001".parse().unwrap(),
                )
                .router(|| {
                    axum::Router::new().route(
                        "/api",
                        axum::routing::get(|| async { "ok" }),
                    )
                })
                .build()
            })
            .build(),
    )
    .run(tauri::generate_context!())
    .expect("error while running tauri application");
```

`register_service` 闭包在 setup 阶段运行，可读取 AppHandle、解析路径、访问应用状态。
这些服务与声明式 `services` 完全等价。

### 依赖与策略也用代码配置

Builder 返回 `ServiceSpec`，所有策略字段都是公开/可链式的：

```rust
use std::time::Duration;
use tauri_plugin_background::{
    BackoffPolicy, HealthSpec, RestartPolicy, ServiceId, ShutdownPolicy,
    TaskServiceBuilder,
};

let api = TaskServiceBuilder::new(meta("api", "task"))
    .task(|ctx| async move { /* ... */ Ok(()) })
    .build()?
    .with_dependencies(vec![ServiceId::new("model-server")])
    .with_auto_start(true)
    .with_restart(RestartPolicy::OnFailure)
    .with_backoff(BackoffPolicy {
        initial: Duration::from_millis(500),
        ..BackoffPolicy::default()
    })
    .with_health(HealthSpec::new(Arc::new(my_health_probe())))
    .with_shutdown(ShutdownPolicy {
        graceful_timeout: Duration::from_secs(5),
        force_timeout: Duration::from_secs(2),
    });

app.background().manager().register(api).await?;
```

代码里也可以设置跨进程共享契约：

```rust
use tauri_plugin_background::ShareConfig;

let mut spec = ProcessServiceBuilder::new(meta("model-server", "process"), program)
    .args(["--port", "9527"])
    .build();
spec.share = Some(ShareConfig {
    name: Some("model".into()),
    protocol: "http".into(),
    endpoint: "http://127.0.0.1:9527".into(),
    metadata: None,
});
```

### 自定义 Service 与动态 factory

直接注册手写服务：

```rust
.register_service(|_app| ServiceSpec::new(Arc::new(MyService::new())))
```

运行时 `create` 需要显式 opt-in 的 factory：

```rust
use tauri_plugin_background::{
    ServiceFactory, ServiceId, ServiceMeta, ServiceSpec,
};

fn meta_for(id: ServiceId, name: &str) -> ServiceMeta {
    ServiceMeta {
        id,
        name: name.into(),
        kind: "worker".into(),
        description: None,
        tags: vec![],
    }
}

struct WorkerFactory;

impl ServiceFactory for WorkerFactory {
    fn kind(&self) -> &'static str { "worker" }

    fn allows_dynamic_create(&self) -> bool { true }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, tauri_plugin_background::BackgroundError> {
        let name = config["name"].as_str().unwrap_or("worker");
        TaskServiceBuilder::new(meta_for(id, name))
            .task(|ctx| async move { /* ... */ Ok(()) })
            .build()
    }
}

// 注册 factory
BackgroundBuilder::<tauri::Wry>::new()
    .register_factory(|_app| Arc::new(WorkerFactory))
    .build();

// 运行时创建
let background = app.background();
background
    .create(
        ServiceId::new("worker-2"),
        "worker",
        serde_json::json!({ "name": "worker-2" }),
    )
    .await?;
```

### Rust 侧控制与观测

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
background.start("api").await?;
let logs = background.logs("api", Some(100)).await?;
let metrics = background.metrics("api").await?;
let history = background.history("api", None).await?;
background.reload("api", new_spec).await?;
background.disable("model-server").await?;
background.enable("model-server").await?;
```

command 内获取类型化服务见
[进程内类型安全共享](#进程内类型安全共享)。

可直接运行的纯代码示例：

- `examples/tauri-app` — Tauri 应用，代码注册 autoStart task。
- `examples/process_service.rs` — `ProcessServiceBuilder` 构造进程服务。
- `examples/http_service.rs` — 代码构造进程内 axum server。
- `examples/custom_service.rs` — 手写 `Service` + `RunningService`。

## 声明式 `process` 服务

开启 `process` feature 后，插件自动注册声明式 `process` factory。可以在
`tauri.conf.json` 中定义：

```jsonc
{
  "plugins": {
    "background": {
      "maxConcurrentStarts": 8,
      "shutdownTimeoutMs": 10000,
      "logCapacity": 500,
      "historyCapacity": 200,
      "logBatchMs": 0,
      "logBatchMax": 256,
      "logDir": "background-logs",
      "logMaxFileBytes": 10000000,
      "stateFile": "background-state.json",
      "configFile": "background-services.json",
      "configWatchIntervalMs": 1000,
      "sharedRegistryPath": "background-services-registry.json",
      "sharedRegistryHeartbeatMs": 5000,
      "services": [
        {
          "id": "ml-engine",
          "kind": "process",
          "name": "ML Engine",
          "autoStart": true,
          "config": {
            "program": "binaries/ml-engine",
            "sidecar": true,
            "args": ["--port", "9527"],
            "env": { "RUST_LOG": "info" },
            "captureLogs": true,
            "hidden": true,
            "killTree": true,
            "graceful": { "type": "stdinClose" }
          },
          "preflight": {
            "timeoutMs": 15000,
            "checks": [
              { "type": "fileExists", "path": "binaries/ml-engine" },
              { "type": "portFree", "host": "127.0.0.1", "port": 9527 }
            ]
          },
          "health": {
            "probe": {
              "type": "http",
              "url": "http://127.0.0.1:9527/health",
              "expectedStatus": 200
            },
            "startupTimeoutMs": 30000,
            "intervalMs": 10000,
            "timeoutMs": 3000,
            "failureThreshold": 3,
            "successThreshold": 1
          },
          "restart": {
            "policy": "onFailure",
            "initialDelayMs": 500,
            "multiplier": 2.0,
            "maxDelayMs": 30000,
            "jitter": 0.2,
            "maxAttempts": 5,
            "resetAfterMs": 60000
          },
          "shutdown": {
            "gracefulTimeoutMs": 5000,
            "forceTimeoutMs": 2000
          }
        }
      ]
    }
  }
}
```

`sidecar: true` 时，`program` 通过 Tauri `externalBin` 解析；把二进制加入 bundle 的
`externalBin` 即可，不需要 `tauri-plugin-shell` 或 shell 权限。

优雅关闭策略：

```jsonc
{ "type": "stdinClose" }
{ "type": "signal", "signal": 15 }
{ "type": "ctrlBreak" }
{ "type": "none" }
```

默认：Unix 使用 `SIGTERM`，Windows 使用 `stdinClose`。强制关闭始终清理进程树
（Windows Job Object / Unix process group）。

## 依赖编排

用 `dependsOn` 声明 DAG。启动依赖方时，会先递归启动依赖并等待其进入 `running`：

```jsonc
{
  "services": [
    { "id": "database", "kind": "process", "config": { "program": "db" } },
    { "id": "api", "kind": "process", "dependsOn": ["database"], "autoStart": true }
  ]
}
```

- `start("api")` 先启动 `database` 并等待就绪，再启动 `api`。
- 只有 `api` 需要 `autoStart`；它的依赖会被自动拉起。
- `stop` / `kill` 先递归停止仍在运行的依赖方；`remove` / `reload` 在存在活跃
  依赖方时返回 `BUSY`。
- 配置校验拒绝缺失依赖与环；代码定义的 spec 在运行时也会检测环。
- `healthyDependencies`（代码：`.with_healthy_dependencies(...)` /
  `.healthy_dependencies(...)`）要求依赖不仅 `running`，还必须 `healthy` 后才能
  启动依赖方。它是 opt-in，必须同时出现在 `dependsOn`；依赖没有健康探针时返回
  `INVALID_CONFIG`。
- `restart` 默认会重启活跃的传递依赖方，使其重新初始化；自动崩溃恢复在依赖重新
  `running` 后也会这样做。设置 `restartDependents: false`（代码：
  `.with_restart_dependents(false)`）可关闭传播。
- 处于重启退避中的依赖最多等待 `ManagerConfig::dependency_timeout`（默认 60s）。

## 热重载

`reload` 替换服务定义：运行中的服务先停止，旧 actor 丢弃，注册新 spec，再重新
启动；原本停止/失败的服务保持停止。

```rust
let snapshot = background.reload("api", new_spec).await?;
// 或者从已注册 factory 构建新 spec
let snapshot = background.reload_from_factory("api".into(), "process", config).await?;
```

```ts
import { reloadService } from 'tauri-plugin-background'

const snapshot = await reloadService('api', 'process', { program: 'api-v2' })
```

需要 `background:allow-reload`。服务处于 starting/stopping 或有活跃依赖方时会被
拒绝。没有自动回滚：新定义启动失败时会以 `failed` 状态保留。

## 日志

每个服务有独立的有界内存环形缓冲（`logCapacity`，默认每服务 500 行）。supervisor
和各适配器发出同一套类型化日志事件；插件在转发给前端之前先写入环形缓冲，因此前端
卡顿不会导致内存历史丢行。

设置 `logBatchMs`（毫秒，默认 `0`）后，日志会合并为 `background://log-batch`
事件，而不是每行一个 `background://log`。批量会在到达间隔、`logBatchMax`
（默认 256）行或退出时 flush；前端通过 `onServiceLogBatch` 接收
`{ entries, dropped }`。

```rust
let lines = background.logs("api", Some(100)).await?; // 最新 100 行
background.clear_logs("api").await?;
```

```ts
const lines = await getServiceLogs('api', 100)
await clearServiceLogs('api')
```

`logs` 属于 `background:default`；`clear_logs` 需要
`background:allow-clear-logs`。清理只影响内存。配置 `logDir` 后会同时追加
JSON-lines 文件：

- 相对 `logDir` 解析到 Tauri 应用日志目录下。
- 每个服务写 `<sanitized-id>.log`；包含 `[A-Za-z0-9_-]` 之外字符的 id 会追加
  稳定 hash 后缀（例如 `svc/evil` -> `svc_evil-<hash>.log`），避免两个 id
  共用文件。每行一个 `{ id, stream, line, timestamp }` JSON 对象。旧版本
  按旧文件名写入的日志不会自动迁移。
- 达到 `logMaxFileBytes`（默认 10 MB）后轮转为
  `<sanitized-id>.1.log`，只保留一份备份；`0` 关闭轮转。
- 重启后首次查询会加载当前文件与备份的尾部到内存环形缓冲；
  `clear_logs` 会阻止本进程后续从磁盘回填。
- 文件写入在独立线程、有界队列中进行；缓冲写入每 50ms、轮转时和写线程退出时
  flush。队列满时该行仍保留在内存，但不保证落盘。
- `getServiceLogs(id, limit?, after?)` 支持毫秒级 cursor；传 `after` 时返回
  cursor 之后最早的若干行。
- 每个服务的存储时间戳严格递增：与上一条同一毫秒（或系统时钟回拨）的日志
  会自动顺延 1ms，因此推进 cursor 不会跳行。

### 日志脱敏

日志行在进入内存环形缓冲、磁盘文件或 Tauri 事件之前会先脱敏。默认开启：
`password`、`passwd`、`secret`、`token`、`api_key`、`apikey`、
`access_token`、`refresh_token`、`authorization`（包括 `Bearer` 值）后面的值会
替换为 `[REDACTED]`。

```jsonc
"logRedaction": {
  "enabled": true,
  "patterns": ["已知的字面量密钥"]
}
```

设置 `"enabled": false` 可保留原始日志。`logRedaction` 内的未知字段（例如
`"enable"`）会在启动时直接报错，而不是静默回退到安全默认值。脱敏位于插件的
event sink；直接使用 `LogBuffer` 的调用方需要自行处理策略。

## 指标与审计历史

`metrics` 返回生命周期计数；同时启用 `process` + `metrics` 时还包含实时进程值：

```ts
const metrics = await getServiceMetrics('inference-service')
// { pid, uptimeMs, restartCount, lastExitCode, cpuPercent, memoryBytes, ... }
```

`history` 是每服务有界的审计历史（`historyCapacity`，默认 200），记录状态、
健康变化、重启与退出；日志行仍在日志缓冲中。`clearHistory` 只清理内存。

启用 `control` 后，控制服务还提供带鉴权的 Prometheus 文本端点 `GET /metrics`
（与 control 请求使用同一个 bearer token），输出
`background_service_up`、`background_service_restart_attempt`、
`background_service_health`、`background_service_uptime_ms`：

```rust
use tauri_plugin_background::control_plane::ControlClient;

let client = ControlClient::discover(registry_path)?;
println!("{}", client.metrics_text().await?);
```

资源上限是显式的：`maxServices`（默认 1024，超出注册返回 `LIMIT_EXCEEDED`）、
`maxConcurrentStarts`、`logCapacity`、`historyCapacity`，以及各适配器的队列容量。

## tracing

启用 `tracing` feature 后，插件会输出带 `service` 字段的结构化生命周期事件：
`service registered`、`service ready`、`service failed`、
`service restart scheduled`、`service stopped`。插件不会安装 subscriber，
由宿主应用自行配置。

## enable / disable 持久化

`disable` 会停止服务、持久化标记，并让后续 `start` / `restart` 返回
`DISABLED`；autoStart 会跳过被禁用服务。`enable` 会清除标记，同时清除
`disable` 期间写入的 `stopped` 意图，因此下次启动重新遵循 `autoStart`；
`enable` 本身不会立即启动服务。

配置 `stateFile`（相对 app config 目录）后可跨重启保留禁用集合；不配置时
仅在内存中生效。

`stateFile` 也会持久化每个服务的期望生命周期状态：显式 `start`/`restart` 记录
`running`，显式 `stop`/`kill` 记录 `stopped`，优雅退出应用时保留原意图而不是覆盖。
插件的 `Ready` 处理调用 `autoStartAll` 时：

- 记录为 `running` 的服务即使 `autoStart: false` 也会启动；
- 记录为 `stopped` 的服务即使 `autoStart: true` 也保持停止；
- 没有记录时沿用 spec 的 `autoStart`。

因此用户显式停止的意图可跨应用重启保留。`remove` 会清除对应期望状态。

## 配置文件热重载

设置 `configFile` 指向 `{ "services": [...] }` JSON（与 `ServiceConfig` 同结构），
按 `configWatchIntervalMs`（默认 1000ms）轮询。变更会先构建全部新 spec，再原子应用：

- 新增服务被注册（尊重 autoStart）；
- 修改服务被替换；但用户显式停止的服务即使新 spec 带有 `autoStart: true`
  也会保持停止（再次调用 `start` 才会恢复）；
- 删除服务被移除；
- 活跃依赖方会先停止并与依赖一起重启。

Apply 是事务化的：如果注册或替换后的启动失败，会恢复旧 spec、重新启动此前活跃的
服务，并回滚持久化的禁用/期望状态。单服务 `reload` 仍不事务化（失败的新定义以
`failed` 保留）。

每次应用发送 `background://config` 事件 `{ path, ok, error?, at }`。该文件只能
管理文件托管服务，不能修改内嵌或代码定义的服务。单个服务可通过
`reloadServiceConfig(service)` 走 IPC 完整热替换。

## 跨进程共享服务

常驻服务可以发布稳定 endpoint，其他进程直接连接同一实例，避免重复加载模型：

```jsonc
{
  "id": "inference-service",
  "kind": "process",
  "config": { "program": "model-server", "args": ["--port", "9527"] },
  "share": {
    "name": "model",
    "protocol": "http",
    "endpoint": "http://127.0.0.1:9527",
    "metadata": { "model": "my-model" }
  }
}
```

supervisor 会原子写入 `<app data>/background-services.json`（可用
`sharedRegistryPath` 覆盖），并按 `sharedRegistryHeartbeatMs`（默认 5000）刷新心跳。
条目包含服务 id、别名、协议、endpoint、PID、phase、health、metadata、`updatedAt`。
停止的服务仍以 `phase: "stopped"` 可见；应用退出时清空。owner 崩溃时客户端可用
`SharedRegistrySnapshot::isStale` 判断陈旧。读取端会拒绝 `version` 与当前 schema
不匹配的注册表文件。

注册表只发布发现元数据（`protocol` 是提示），**不代理/转发** HTTP、gRPC、
WebSocket 流量；endpoint 必须由目标服务自己提供。

其他 Rust 进程可直接读取：

```rust
let registry = std::env::var("BACKGROUND_SERVICE_REGISTRY")?;
let endpoint = resolve_shared_service(registry, "model")?.unwrap();
```

受管子进程会自动继承 `BACKGROUND_SERVICE_REGISTRY`。前端可调用
`getSharedServices()` / `resolveSharedService('model')`。

应由单个 supervisor 进程作为 owner（例如配合 `tauri-plugin-single-instance`）；
其他进程只做发现，不要重复启动共享服务。注册表由同级的 `<registry>.lock`
owner lease 保护：第二个活跃 owner 会启动失败；心跳停止的锁会在
`max(3 × heartbeat, 1s)` 后被接管。

## 本地控制面

启用 `control` 后，owner 进程可以暴露带鉴权的本地回环 HTTP 控制服务：

```jsonc
{
  "control": {
    "enabled": true,
    "bind": "127.0.0.1:0",
    "staleAfterMs": 30000,
    "heartbeatMs": 5000
  }
}
```

启用 control 时也会创建共享注册表，保证发现文件有稳定位置。服务在注册表旁写入
`<registry>.control.json`，包含 URL、owner PID、刷新时间和随机 bearer token
（Unix 下权限 `0600`）。只接受回环地址。若发现文件新鲜且属于另一个存活实例，
启动返回 `BUSY`，从而保证单一 owner；陈旧文件会被替换。

其他本地进程可以驱动同一个 supervisor：

```rust
use tauri_plugin_background::control_plane::ControlClient;

let client = ControlClient::discover(registry_path)?;
let running = client.start("inference-service").await?;
let snapshots = client.list().await?;
let metrics = client.metrics_text().await?;
client.stop("inference-service").await?;
```

客户端发送 `Authorization: Bearer <token>`，支持 `list`、`status`、`start`、
`stop`、`restart`、`kill`、`logs`、`metrics`、`states` 和 Prometheus 端点。
缺少 token 返回 `PERMISSION_DENIED`。优雅退出时删除发现文件；客户端会拒绝陈旧
endpoint（`NOT_FOUND`）。控制面仅限本机，不要反向代理或暴露到公网。

## observe-only 后端

启用 `observe` 后，内置 `http-observe` 可在不拥有外部进程的情况下监控后端：

```jsonc
{
  "id": "remote-api",
  "kind": "http-observe",
  "config": {
    "url": "http://127.0.0.1:8080/health",
    "expectedStatus": 200,
    "intervalMs": 5000,
    "timeoutMs": 3000
  }
}
```

启用 `websocket-observe` 后支持 `ws://` / `wss://`（握手成功即健康）。启动时后端
不健康会失败；之后由健康探针与重启策略处理。

**范围说明：** 这里只做监控。插件不实现 WebSocket server、通用 WebSocket 客户端、
消息订阅/推送或推理传输。WebSocket 探测每次只连接、验证握手、然后关闭连接。后端
必须已存在；实际业务流量请用 `share`、typed client 或自定义适配器。

## gRPC 健康探针

启用 `grpc-probe` 后使用标准 `grpc.health.v1.Health/Check`。

**范围说明：** 这里只是健康探针。插件不托管 gRPC server、不代理 gRPC 流量、
不为你的服务生成客户端代码。gRPC 后端由你自己的进程/服务提供；实际调用请使用
进程内 typed client 或共享注册表。

```jsonc
"health": {
  "probe": {
    "type": "grpc",
    "url": "http://127.0.0.1:50051",
    "service": "inference.Model",
    "timeoutMs": 2000
  },
  "failureThreshold": 3
}
```

## 托管 gRPC channel

`grpc-client` 是真实客户端适配器，不是探针。它主动连接 endpoint，发布可用的
[`tonic::transport::Channel`]，并保持服务存活直到停止：

```rust
use tauri_plugin_background::{GrpcClientServiceBuilder, ServiceId};

let spec = GrpcClientServiceBuilder::new(
    ServiceId::new("inference-client"),
    "http://127.0.0.1:50051",
)
.connect_timeout(std::time::Duration::from_secs(3))
.build()?;
```

也可使用声明式 `grpc-client` kind：

```jsonc
{
  "id": "inference-client",
  "kind": "grpc-client",
  "config": { "endpoint": "http://127.0.0.1:50051", "connectTimeoutMs": 3000 }
}
```

channel 以服务 ID 发布为类型化值。可用匹配的 `ServiceKey<Channel>`、
`background.typed_service_by_id::<Channel>(id)`，或仅有一个服务发布 channel 时用
`TypedService<Channel>` 获取。首次连接失败会让 start 返回 `START_FAILED`；停止、
重启或失败时从注册表移除。

## 托管 WebSocket 客户端

`websocket-client` 拥有自动重连连接，并发布可克隆的 `WebSocketClient`：

```rust
use tauri_plugin_background::{ServiceId, WebSocketClientServiceBuilder};

let spec = WebSocketClientServiceBuilder::new(
    ServiceId::new("events"),
    "wss://example.invalid/events",
)
.connect_timeout(std::time::Duration::from_secs(3))
.reconnect(
    std::time::Duration::from_millis(500),
    std::time::Duration::from_secs(30),
)
.require_initial_connection(true)
.build()?;
```

声明式 `websocket-client` kind 支持 `url`、`connectTimeoutMs`、
`reconnectMinMs`、`reconnectMaxMs`、`queueCapacity`、`eventCapacity` 和
`requireInitialConnection`。

```rust
let client = background.typed_service_by_id::<WebSocketClient>("events").await?;
let mut events = client.subscribe();
client.send_text(r#"{"ping":true}"#).await?;
```

- 重连期间 text/binary 发送会排队；`is_connected()` 返回当前连接状态。
- `subscribe()` 接收 `Connected`、`Disconnected { reason }`、`Text`、`Binary`、
  `Closed`；慢订阅者可能漏事件。
- `requireInitialConnection: true`（默认）时首次连接失败会让 start 失败；设为
  `false` 可先启动并在后台重连。
- stop 会取消连接循环并关闭 socket；handle 从类型注册表移除。

## 探针是可选的

`preflight` 与 `health` 都是可选的。不配置健康探针时：

- `Service::start` 返回 / 进程 spawn 成功后服务立即进入 `running`，不会等待
  应用层真正就绪；
- 进程退出检测以及 `Never` / `OnFailure` / `Always` 重启策略仍然正常工作；
- `OnUnhealthy` 会在配置校验阶段被拒绝，因为它必须依赖健康探针；
- snapshot 可能因启动成功显示名义上的 `healthy`，但不会周期性执行存活检查。

如果依赖方必须等待后端真正 ready，请配置启动探针（`tcp` / `http` / `grpc` 等）；
如果需要发现“进程还活着但已经失去响应”的后端，请配置 liveness 探针。
`websocket-observe`、`grpc-probe` feature 未启用/未使用时不产生任何影响。

在 `health` 中，`probe` 是 liveness 探针，也是 startup/readiness 的默认值。
`startupProbe` 可单独控制启动门禁；`readinessProbe` 可独立门控
`healthyDependencies`。readiness 只影响依赖方启动，不会触发服务重启。可通过
`getServiceReadiness(id)` 查询，或监听 `background://readiness` 事件。

## 内置 preflight 与健康检查

Preflight：

- `fileExists`
- `dirExists`
- `env`（可选匹配值）
- `portFree`
- `commandAvailable`

健康探针：

- `processAlive`
- `tcp`
- `http`（需要 `http-probe` feature）
- `grpc`（需要 `grpc-probe` feature）
- `none`

`OnUnhealthy` 重启策略必须配置健康探针，否则配置校验会报 `INVALID_CONFIG`。

## Task 与 HTTP

`task` 和 `http` 是代码定义服务（携带闭包/Router）。可以定义 typed factory，
让 `tauri.conf.json` 引用：

```rust
let service = TaskServiceBuilder::new(meta)
    .task(|ctx| async move { /* ... */ Ok(()) })
    .build()?;
```

```rust
let service = HttpServiceBuilder::new(meta, "127.0.0.1:3001".parse()?)
    .router(|| axum::Router::new().route("/api", axum::routing::get(|| async { "ok" })))
    .build();
```

HTTP 适配器默认注入 `/health`；如果 Router 已定义该路径，使用
`.without_health_route()` 关闭。

## 自定义 Service

实现核心 trait：

```rust
#[async_trait::async_trait]
impl Service for MyService {
    fn meta(&self) -> &ServiceMeta;
    async fn start(&self, ctx: &ServiceContext)
        -> Result<Box<dyn RunningService>, BackgroundError>;
}

#[async_trait::async_trait]
impl RunningService for MyRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError>;
    async fn wait(&mut self) -> ServiceExit;
    fn info(&self) -> RunningInfo;
}
```

通过 `.register_service(...)` 注册，或实现 `ServiceFactory` 支持 JSON 配置与动态
`create`。

## 进程内类型安全共享

Tauri command 往往需要直接拿到某个常驻服务的客户端，而不是按字符串查找。服务在
`start` 中用 `ServiceKey<T>` 发布类型化句柄：

```rust
use std::sync::Arc;
use tauri::State;
use tauri_plugin_background::{
    Background, ServiceKey, TaskServiceBuilder,
};

pub struct ModelClient { /* gRPC/HTTP 客户端、模型句柄等 */ }

static MODEL: ServiceKey<ModelClient> = ServiceKey::new("inference-service");

let service = TaskServiceBuilder::new(meta)
    .task(|ctx| async move {
        let client = Arc::new(ModelClient::connect().await?);
        ctx.provide(&MODEL, client.clone())?;
        // 用同一个客户端维持常驻服务
        ctx.cancel.cancelled().await;
        Ok(())
    })
    .build()?;

#[tauri::command]
async fn infer(
    background: State<'_, Background<tauri::Wry>>,
    prompt: String,
) -> Result<Vec<f32>, String> {
    let client = background
        .typed_service(&MODEL)
        .await
        .map_err(|error| error.to_string())?;
    client.infer(&prompt).await.map_err(|error| error.to_string())
}
```

当只有一个运行中的服务发布某类型时，也可以直接用 `TypedService<T>` 命令参数按类型
注入，无需指定 key：

```rust
use tauri_plugin_background::TypedService;

#[tauri::command]
async fn infer_typed(
    client: TypedService<ModelClient>,
    prompt: String,
) -> Result<Vec<f32>, String> {
    client.infer(&prompt).await.map_err(|error| error.to_string())
}
```

- `ServiceKey<T>` 在编译期绑定服务 ID 与值类型；请求错误类型或错误 ID 无法通过编译。
- `TypedService<T>` 只按类型查找：必须恰好有一个 **ready** 服务发布了 `T`。零个匹配返回
  “not found”；多个匹配返回歧义错误，而不是静默选择其一。多个服务可能发布同一类型时，
  请使用显式 `ServiceKey`。
- 查询会检查 phase：服务必须是 `running`，否则返回 `NOT_READY`；运行中但未发布该值
  返回 `NOT_FOUND`。
- stop、失败、重启、reload、remove 都会自动移除发布值；start generation 阻止已取消
  的启动在后续新一轮启动完成后发布陈旧客户端。
- 同一服务可用不同 key 发布多个类型化值，但 key 的 ID 必须与服务 ID 一致。
- 运行时配置的适配器可调用 `ctx.provide_service(value)`，无需静态 key；可通过
  `background.typed_service_by_id::<T>(id).await?` 或注册表的
  `get_ready_by_id` 按 ID 获取。
- 这与跨进程共享注册表互补：`typed_service` 是进程内 `Arc<T>` 快速访问；
  `share` 提供给其他进程发现。

## 命令

| 命令 | 参数 | 返回 |
|---|---|---|
| `plugin:background\|start` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|stop` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|restart` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|kill` | `{ id }` | `{ outcome, snapshot }` |
| `plugin:background\|status` | `{ id }` | `ServiceSnapshot` |
| `plugin:background\|readiness` | `{ id }` | `HealthStatus` |
| `plugin:background\|list` | — | `ServiceSnapshot[]` |
| `plugin:background\|stop_all` | — | `StopAllResult[]` |
| `plugin:background\|create` | `{ id, kind, config }` | `ServiceSnapshot` |
| `plugin:background\|remove` | `{ id }` | — |
| `plugin:background\|reload` | `{ id, kind, config }` | `ServiceSnapshot` |
| `plugin:background\|reload_config` | `{ service }` | `ServiceSnapshot` |
| `plugin:background\|logs` | `{ id, limit?, after? }` | `ServiceLog[]` |
| `plugin:background\|clear_logs` | `{ id }` | — |
| `plugin:background\|metrics` | `{ id }` | `ServiceMetrics` |
| `plugin:background\|history` | `{ id, limit? }` | `ServiceAuditEntry[]` |
| `plugin:background\|clear_history` | `{ id }` | — |
| `plugin:background\|enable` | `{ id }` | `ServiceControlState` |
| `plugin:background\|disable` | `{ id }` | `ServiceControlState` |
| `plugin:background\|state` | `{ id }` | `ServiceControlState` |
| `plugin:background\|states` | — | `ServiceControlState[]` |
| `plugin:background\|shared_services` | — | `SharedServiceEndpoint[]` |
| `plugin:background\|shared_service` | `{ name }` | `SharedServiceEndpoint \| null` |

## 事件

| 事件 | 负载 |
|---|---|
| `background://status` | `{ snapshot }` |
| `background://health` | `{ id, health, message?, checkedAt }` |
| `background://readiness` | `{ id, readiness, message?, checkedAt }` |
| `background://log` | `{ id, stream, line, timestamp }` 或 `{ id, dropped, timestamp }` |
| `background://log-batch` | `logBatchMs > 0` 时 `{ entries: [{ id, stream, line, timestamp }], dropped? }` |
| `background://restart` | `{ id, attempt, delayMs, nextRestartAt, reason }` |
| `background://config` | `{ path, ok, error?, at }` |
| `background://exit` | `{ id, exit, willRestart }` |

## 生命周期默认值

| 配置 | 默认值 |
|---|---|
| preflight 单检查 / 总超时 | 5s / 15s |
| backend start 超时 | 15s |
| 启动探针超时 | 30s |
| 健康 interval / timeout | 10s / 3s |
| 健康失败 / 成功阈值 | 3 / 1 |
| 重启初始延迟 / 倍率 / 最大延迟 | 500ms / 2 / 30s |
| 重启 jitter | ±20% |
| 重启最大尝试 / 重置时间 | 5 / 60s |
| graceful / force shutdown | 5s / 2s |
| 应用退出全局 deadline | 10s |
| 并发生效的 start 数 | 8 |
| 注册服务数量上限 | 1024 |
| 依赖就绪等待超时 | 60s |
| 每服务日志行数 / 审计条数 | 500 / 200 |
| 日志批量间隔 / 最大行数 | 0（逐行）/ 256 |
| 日志轮转阈值 | 10 MB |
| 日志脱敏 | 默认开启 |
| 共享注册表心跳 | 5s |
| 配置文件轮询间隔 | 1s |
| control 心跳 / 判定陈旧 | 5s / 30s |
| WebSocket 重连最小 / 最大延迟 | 500ms / 30s |

`start` / `restart` 等待**第一次尝试**结束。如果第一次失败但已安排自动重启，
命令返回 `restarting`，后台继续重试；`stop` / `kill` 等待 `stopped`。

Preflight 失败在 v1 中不会触发自动重启。`OnFailure` 重启启动失败和异常退出；
`Always` 还会重启 clean exit；`OnUnhealthy` 需要健康探针。稳定运行
`resetAfter` 后重置重启预算。

## 示例

### 1. 完整 Tauri 插件集成

```sh
pnpm --dir examples/tauri-app install
pnpm --dir examples/tauri-app build
cargo run --manifest-path examples/tauri-app/src-tauri/Cargo.toml
```

示例自动启动 heartbeat task，并在前端展示状态、日志以及 start/stop 按钮。

### 2. Process / sidecar

```sh
cargo run --example process_service --features process
```

示例用自身二进制以 `--child` 模式启动一个子进程，展示 spawn、日志流、
进程树强杀和 stop。

### 3. HTTP

```sh
cargo run --example http_service --features http
```

启动一个临时端口上的 axum server，打印 `http://<addr>/api` 与 `/health` 地址。

### 4. Custom Service

```sh
cargo run --example custom_service
```

手写 `Service` + `RunningService`，展示闭包任务之外的完全自定义适配器。

### 5. 真实 externalBin sidecar

```sh
examples/sidecar-app/prepare-sidecar.ps1   # Windows
# examples/sidecar-app/prepare-sidecar.sh  # macOS/Linux
cargo run --manifest-path examples/sidecar-app/src-tauri/Cargo.toml
```

声明式 `process` 配置 + Tauri `externalBin` 解析 + `autoStart` + stdinClose
优雅退出；应用关闭后 sidecar 同步退出。

## TypeScript 类型

Rust 类型通过 `ts-rs` 导出到 `guest-js/src/bindings`：

```sh
cargo test --lib export_bindings
```

`TS_RS_EXPORT_DIR` 已在 `.cargo/config.toml` 配置。生成文件已入库；CI 可在测试后
执行 `git diff --exit-code guest-js/src/bindings` 检查漂移。

## 开发与验收

```sh
cargo fmt --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
pnpm typecheck
pnpm build
```

当前覆盖：266 个 Rust 测试，包括 Tauri MockRuntime setup / IPC ACL、依赖 DAG、
健康依赖门控、重启传播、热重载、事务化配置 apply、期望状态恢复、日志脱敏、
日志轮转/跨重启加载、指标、审计历史、enable/disable 持久化、共享注册表与
子进程环境注入、进程内类型化服务、gRPC/WebSocket 客户端、HTTP/WebSocket observe、
gRPC 健康探针、本地控制面、强制关闭升级、Windows Job Object kill-on-close、
process 进程树、HTTP、task 和配置校验。

## 发布

Rust 发布使用 [release-plz](https://release-plz.dev)，由
[`.github/workflows/release-plz.yml`](.github/workflows/release-plz.yml) 和
[`release-plz.toml`](release-plz.toml) 驱动。release-plz 创建版本/changelog
PR，合并后发布 crate 并创建 `vX.Y.Z` tag。workflow 同时在 release PR 上把
`package.json` 对齐到相同版本；后续 npm job 只有在 release-plz tag、crates.io
版本和 tag 中的 `package.json` 完全一致时才发布 npm。首次 crate/package 发布
使用 `CARGO_REGISTRY_TOKEN` / `NPM_TOKEN`；包一旦存在，workflow 自动切换为
OIDC 信任发布。初始化、信任发布、重试和对齐规则见
[docs/RELEASE.md](docs/RELEASE.md)。

## v1 明确不做

- 移动端（desktop v1）
- 系统级 daemon / 开机自启 / Windows 服务
- 多 supervisor 之间的共享服务选举（由单实例应用作为 owner，其他进程仅发现）
- 共享注册表的远程/网络发现（仅本机文件契约）
- 远程控制面（control 仅绑定回环地址并要求 bearer token）

## License

MIT OR Apache-2.0。
