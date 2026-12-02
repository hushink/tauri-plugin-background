# tauri-plugin-background

[English](README.md)

面向 **Tauri 2** 的长时后台服务 supervisor。它用一个类型安全、非阻塞的生命周期
API 管理外部进程（sidecar）、进程内异步任务、进程内 HTTP server 和完全自定义的
服务。

状态机由 supervisor 统一持有，因此所有服务共享同一套 preflight、启动就绪、
存活检查、重启/退避、优雅关闭和强制终止语义。

- 桌面优先：Windows、macOS、Linux（v1）。
- 核心不依赖 Tauri，Tauri 层只是薄适配器。
- 类型化 Rust API + 生成的 TypeScript 绑定。
- 依赖 DAG、热重载、enable/disable 持久化、按服务的 ACL scope。
- 跨进程共享服务注册表，以及带认证的本地回环控制面。
- 每服务日志、脱敏、审计历史、指标和 readiness 事件。

## 文档

- [使用指南](docs/USAGE.md)：从零搭建、完整代码示例与常见场景
- [架构](docs/ARCHITECTURE.md)
- [配置](docs/CONFIGURATION.md)
- [适配器](docs/ADAPTERS.md)
- [运维](docs/OPERATIONS.md)
- [Rust 与 TypeScript API](docs/API.md)
- [安全模型](SECURITY.md)
- [贡献指南](CONTRIBUTING.md)
- [发布流程](docs/RELEASE.md)

## Feature flags

| Feature | 启用内容 |
|---|---|
| `process` | `ProcessFactory` / `ProcessServiceBuilder`，用于 sidecar 和任意可执行文件 |
| `task` | `TaskServiceBuilder`，用于进程内异步闭包 |
| `http` | `HttpServiceBuilder`，用于进程内 axum server |
| `http-probe` | 基于 `reqwest` 的内置 HTTP 健康探针 |
| `metrics` | 通过 `sysinfo` 采样进程 CPU/内存 |
| `observe` | `http-observe` 适配器，用于外部 HTTP 后端 |
| `websocket-observe` | `http-observe` 的 WebSocket 握手监控 |
| `grpc-probe` | 标准 gRPC 健康检查探针 |
| `grpc-client` | 托管的 gRPC channel 服务（`grpc-client` kind） |
| `websocket-client` | 自动重连的 WebSocket 客户端服务（`websocket-client` kind） |
| `control` | 带认证的本地回环控制 server/client 与 `/metrics` |
| `tracing` | 通过 `tracing` crate 输出结构化生命周期事件（不安装 subscriber） |

Feature 均为 opt-in，`default = []`。MSRV 为 Rust **1.95**。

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
                        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(1));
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

### 2. 权限

在 capability 中加入插件：

```json
{
  "permissions": ["background:default"]
}
```

`background:default` 允许只读可见性（`list`、`status`、`readiness`、`logs`、
`metrics`、`history`、`state`、`states`、`shared_services`、`shared_service`）
以及 `start`、`stop`、`restart`。破坏性、动态或会修改负载的操作需要单独授权，
例如 `background:allow-kill`、`background:allow-create`、
`background:allow-reload`。按服务的命令 scope 见[配置](docs/CONFIGURATION.md)。

### 3. Rust API

```rust
use tauri_plugin_background::BackgroundExt;

let background = app.background();
let started = background.start("heartbeat").await?;
let services = background.list().await;
```

### 4. TypeScript API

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

## 代码优先与声明式服务

服务既可以用 Rust builder 注册（task、process、HTTP、自定义 `Service` 或
`ServiceFactory`），也可以在 `tauri.conf.json` 或受监听的 JSON 配置文件中声明。
依赖、健康探针、重启策略、关闭预算和日志设置对两种路径一致。

- [配置](docs/CONFIGURATION.md)：`BackgroundConfig`、`ServiceConfig`、依赖、
  探针、重启/退避、热重载、持久化、默认值。
- [适配器](docs/ADAPTERS.md)：process、task、HTTP、observe、gRPC、WebSocket
  以及自定义服务实现。
- [运维](docs/OPERATIONS.md)：日志、脱敏、指标、审计历史、enable/disable、
  共享注册表和控制面。
- [API](docs/API.md)：类型化句柄、命令、事件和 TypeScript 绑定。

## 开发

```sh
cargo fmt --all -- --check
cargo clippy --all-features --all-targets -- -D warnings
cargo test --all-features
pnpm typecheck
pnpm build
```

可运行示例位于 `examples/`。TDD、绑定和发布规则见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 许可证

MIT OR Apache-2.0。
