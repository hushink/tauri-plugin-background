use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Manager, Runtime};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};

use crate::core::discovery::SHARED_REGISTRY_ENV;
use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::{EventSink, LogStream, ServiceEvent};
use crate::core::factory::ServiceFactory;
#[cfg(feature = "metrics")]
use crate::core::metrics::{RuntimeMetrics, RuntimeMetricsHandle};
use crate::core::running::{RunningInfo, RunningService, StopMode};
use crate::core::service::{Service, ServiceContext, ServiceMeta};
use crate::core::spec::ServiceSpec;
use crate::core::state::{ExitReason, ServiceExit};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessConfig {
    pub program: String,
    #[serde(default)]
    pub sidecar: bool,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default = "default_true")]
    pub capture_logs: bool,
    #[serde(default = "default_true")]
    pub hidden: bool,
    #[serde(default = "default_true")]
    pub kill_tree: bool,
    #[serde(default)]
    pub graceful: Option<ProcessGraceful>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum ProcessGraceful {
    StdinClose,
    Signal { signal: i32 },
    CtrlBreak,
    None,
}

impl ProcessConfig {
    fn graceful(&self) -> ProcessGraceful {
        self.graceful.clone().unwrap_or({
            #[cfg(windows)]
            {
                ProcessGraceful::StdinClose
            }
            #[cfg(unix)]
            {
                ProcessGraceful::Signal {
                    signal: libc::SIGTERM,
                }
            }
        })
    }
}

/// Creates the declarative `process` service kind.
pub struct ProcessFactory<R: Runtime> {
    app: AppHandle<R>,
}

impl<R: Runtime> ProcessFactory<R> {
    pub fn new(app: AppHandle<R>) -> Self {
        Self { app }
    }
}

impl<R: Runtime> ServiceFactory for ProcessFactory<R> {
    fn kind(&self) -> &'static str {
        "process"
    }

    fn create(
        &self,
        id: crate::core::service::ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let config: ProcessConfig = serde_json::from_value(config).map_err(|error| {
            BackgroundError::new(ErrorCode::InvalidConfig, error.to_string())
                .with_service_id(id.clone())
        })?;

        let program = if config.sidecar {
            self.app
                .path()
                .resolve_external_bin(&config.program)
                .map_err(|error| {
                    BackgroundError::new(
                        ErrorCode::InvalidConfig,
                        format!("failed to resolve sidecar '{}': {error}", config.program),
                    )
                    .with_service_id(id.clone())
                })?
        } else {
            PathBuf::from(&config.program)
        };

        let meta = ServiceMeta {
            id: id.clone(),
            name: id.to_string(),
            kind: "process".into(),
            description: None,
            tags: vec![],
        };

        Ok(ServiceSpec::new(Arc::new(ProcessService {
            meta,
            program,
            config,
        })))
    }
}

/// Builder for a code-defined process service.
pub struct ProcessServiceBuilder {
    meta: ServiceMeta,
    program: PathBuf,
    config: ProcessConfig,
    auto_start: bool,
}

impl ProcessServiceBuilder {
    pub fn new(meta: ServiceMeta, program: impl Into<PathBuf>) -> Self {
        let program = program.into();
        Self {
            meta,
            config: ProcessConfig {
                program: program.to_string_lossy().into_owned(),
                sidecar: false,
                args: Vec::new(),
                env: HashMap::new(),
                cwd: None,
                capture_logs: true,
                hidden: true,
                kill_tree: true,
                graceful: None,
            },
            program,
            auto_start: false,
        }
    }

    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.config.args.push(arg.into());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.config.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.config.env.insert(key.into(), value.into());
        self
    }

    pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
        self.config.cwd = Some(cwd.into());
        self
    }

    pub fn capture_logs(mut self, capture_logs: bool) -> Self {
        self.config.capture_logs = capture_logs;
        self
    }

    pub fn hidden(mut self, hidden: bool) -> Self {
        self.config.hidden = hidden;
        self
    }

    pub fn kill_tree(mut self, kill_tree: bool) -> Self {
        self.config.kill_tree = kill_tree;
        self
    }

    pub fn graceful(mut self, graceful: ProcessGraceful) -> Self {
        self.config.graceful = Some(graceful);
        self
    }

    pub fn auto_start(mut self, auto_start: bool) -> Self {
        self.auto_start = auto_start;
        self
    }

    pub fn build(self) -> ServiceSpec {
        ServiceSpec::new(Arc::new(ProcessService {
            meta: self.meta,
            program: self.program,
            config: self.config,
        }))
        .with_auto_start(self.auto_start)
    }
}

struct ProcessService {
    meta: ServiceMeta,
    program: PathBuf,
    config: ProcessConfig,
}

#[async_trait]
impl Service for ProcessService {
    fn meta(&self) -> &ServiceMeta {
        &self.meta
    }

    async fn start(
        &self,
        ctx: &ServiceContext,
    ) -> Result<Box<dyn RunningService>, BackgroundError> {
        let graceful = self.config.graceful();
        let mut command = Command::new(&self.program);
        command.args(&self.config.args);
        if let Some(path) = &ctx.shared_registry_path {
            command.env(SHARED_REGISTRY_ENV, path);
        }
        for (key, value) in &self.config.env {
            command.env(key, value);
        }
        if let Some(cwd) = &self.config.cwd {
            command.current_dir(cwd);
        }

        let needs_stdin = matches!(graceful, ProcessGraceful::StdinClose);
        command.stdin(if needs_stdin {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        command.stdout(if self.config.capture_logs {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        command.stderr(if self.config.capture_logs {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        command.kill_on_drop(false);

        #[cfg(unix)]
        command.process_group(0);

        // On Linux, ask the kernel to SIGKILL the direct child if the Tauri
        // process dies unexpectedly. Descendants are covered by the process
        // group during normal operation.
        #[cfg(target_os = "linux")]
        unsafe {
            command.pre_exec(|| {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        #[cfg(windows)]
        {
            let mut flags = 0x0000_0200; // CREATE_NEW_PROCESS_GROUP
            if self.config.hidden {
                flags |= 0x0800_0000; // CREATE_NO_WINDOW
            }
            command.creation_flags(flags);
        }

        let mut child = command.spawn().map_err(|error| {
            BackgroundError::new(
                ErrorCode::StartFailed,
                format!("failed to spawn '{}': {error}", self.program.display()),
            )
            .with_service_id(self.meta.id.clone())
        })?;

        #[cfg(windows)]
        let job = if self.config.kill_tree {
            let job = JobHandle::create_kill_on_close()?;
            match child.raw_handle() {
                Some(handle) => {
                    if let Err(error) = job.assign(handle) {
                        let _ = child.start_kill();
                        return Err(error.with_service_id(self.meta.id.clone()));
                    }
                    Some(job)
                }
                None => {
                    let _ = child.start_kill();
                    return Err(BackgroundError::new(
                        ErrorCode::StartFailed,
                        "child has no process handle",
                    )
                    .with_service_id(self.meta.id.clone()));
                }
            }
        } else {
            None
        };

        let pid = child.id();
        let service_id = self.meta.id.clone();
        if let Some(stdout) = child.stdout.take() {
            spawn_log_reader(
                stdout,
                service_id.clone(),
                LogStream::Stdout,
                ctx.events.clone(),
            );
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_log_reader(stderr, service_id, LogStream::Stderr, ctx.events.clone());
        }
        let stdin = child.stdin.take();

        #[cfg(feature = "metrics")]
        let (metrics, metrics_task) = match pid {
            Some(pid) => {
                let metrics = Arc::new(std::sync::Mutex::new(RuntimeMetrics::default()));
                let task = spawn_process_metrics(pid, metrics.clone());
                (Some(metrics), Some(task))
            }
            None => (None, None),
        };

        Ok(Box::new(ProcessRunning {
            child,
            stdin,
            #[cfg(windows)]
            job,
            graceful,
            kill_tree: self.config.kill_tree,
            info: RunningInfo {
                pid,
                started_at: Some(now_ms()),
                metrics: Some(serde_json::json!({
                    "program": self.program.to_string_lossy(),
                })),
                alive: true,
            },
            alive: Arc::new(AtomicBool::new(true)),
            #[cfg(feature = "metrics")]
            metrics,
            #[cfg(feature = "metrics")]
            metrics_task,
        }))
    }
}

struct ProcessRunning {
    child: Child,
    stdin: Option<ChildStdin>,
    #[cfg(windows)]
    job: Option<JobHandle>,
    graceful: ProcessGraceful,
    kill_tree: bool,
    info: RunningInfo,
    alive: Arc<AtomicBool>,
    #[cfg(feature = "metrics")]
    metrics: Option<RuntimeMetricsHandle>,
    #[cfg(feature = "metrics")]
    metrics_task: Option<tokio::task::JoinHandle<()>>,
}

impl ProcessRunning {
    fn request_graceful(&mut self) {
        match &self.graceful {
            ProcessGraceful::StdinClose => {
                self.stdin.take();
            }
            ProcessGraceful::Signal { signal } => {
                #[cfg(unix)]
                self.signal_group(*signal);
                #[cfg(windows)]
                {
                    let _ = signal;
                    self.stdin.take();
                }
            }
            ProcessGraceful::CtrlBreak => {
                #[cfg(windows)]
                self.send_ctrl_break();
                #[cfg(unix)]
                self.signal_group(libc::SIGTERM);
            }
            ProcessGraceful::None => {}
        }
    }

    fn kill_now(&mut self) {
        #[cfg(windows)]
        {
            if self.kill_tree
                && let Some(job) = &self.job
            {
                job.terminate();
                return;
            }
            let _ = self.child.start_kill();
        }

        #[cfg(unix)]
        {
            if self.kill_tree {
                if let Some(pid) = self.child.id() {
                    unsafe {
                        libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                    return;
                }
            }
            let _ = self.child.start_kill();
        }
    }

    #[cfg(unix)]
    fn signal_group(&self, signal: i32) {
        if let Some(pid) = self.child.id() {
            unsafe {
                libc::kill(-(pid as i32), signal);
            }
        }
    }

    #[cfg(windows)]
    fn send_ctrl_break(&mut self) {
        use windows::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};

        if let Some(pid) = self.child.id() {
            let result = unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid) };
            if result.is_err() {
                self.stdin.take();
            }
        }
    }

    fn close_job(&mut self) {
        #[cfg(windows)]
        {
            self.job.take();
        }
    }

    fn stop_metrics(&mut self) {
        #[cfg(feature = "metrics")]
        {
            if let Some(task) = self.metrics_task.take() {
                task.abort();
            }
        }
    }
}

#[cfg(feature = "metrics")]
fn spawn_process_metrics(pid: u32, handle: RuntimeMetricsHandle) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use sysinfo::{Pid, ProcessesToUpdate, System};

        let pid = Pid::from_u32(pid);
        let Ok(mut system) = System::new() else {
            return;
        };
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            interval.tick().await;
            system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
            let Some(process) = system.process(pid) else {
                break;
            };
            let metrics = RuntimeMetrics {
                cpu_percent: Some(process.cpu_usage()),
                memory_bytes: Some(process.memory()),
            };
            *handle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = metrics;
        }
    })
}

#[async_trait]
impl RunningService for ProcessRunning {
    async fn stop(&mut self, mode: StopMode) -> Result<(), BackgroundError> {
        self.stop_metrics();
        match mode {
            StopMode::Graceful => {
                self.request_graceful();
                let status = self.child.wait().await;
                self.alive.store(false, Ordering::SeqCst);
                self.close_job();
                status
                    .map(|_| ())
                    .map_err(|error| BackgroundError::new(ErrorCode::StopFailed, error.to_string()))
            }
            StopMode::Force => {
                self.kill_now();
                let status = self.child.wait().await;
                self.alive.store(false, Ordering::SeqCst);
                self.close_job();
                status
                    .map(|_| ())
                    .map_err(|error| BackgroundError::new(ErrorCode::StopFailed, error.to_string()))
            }
        }
    }

    async fn wait(&mut self) -> ServiceExit {
        let at = now_ms();
        let status = self.child.wait().await;
        self.stop_metrics();
        self.alive.store(false, Ordering::SeqCst);
        self.close_job();

        match status {
            Ok(status) => {
                #[cfg(unix)]
                let signal = {
                    use std::os::unix::process::ExitStatusExt;
                    status.signal()
                };
                #[cfg(not(unix))]
                let signal = None;

                ServiceExit {
                    code: status.code(),
                    signal,
                    reason: ExitReason::Exited,
                    at,
                }
            }
            Err(_) => ServiceExit {
                code: None,
                signal: None,
                reason: ExitReason::Failed,
                at,
            },
        }
    }

    fn info(&self) -> RunningInfo {
        let mut info = self.info.clone();
        info.alive = self.alive.load(Ordering::SeqCst);
        info
    }

    #[cfg(feature = "metrics")]
    fn metrics_handle(&self) -> Option<RuntimeMetricsHandle> {
        self.metrics.clone()
    }
}

impl Drop for ProcessRunning {
    fn drop(&mut self) {
        self.stop_metrics();
        if self.alive.load(Ordering::SeqCst) {
            self.kill_now();
        }
        self.close_job();
    }
}

fn spawn_log_reader<R>(
    reader: R,
    id: crate::core::service::ServiceId,
    stream: LogStream,
    events: Arc<dyn EventSink>,
) where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut lines = BufReader::new(reader).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            events.emit(ServiceEvent::Log {
                id: id.clone(),
                stream,
                line,
                timestamp: now_ms(),
            });
        }
    });
}

#[cfg(windows)]
struct JobHandle(windows::Win32::Foundation::HANDLE);

#[cfg(windows)]
unsafe impl Send for JobHandle {}
#[cfg(windows)]
unsafe impl Sync for JobHandle {}

#[cfg(windows)]
impl JobHandle {
    fn create_kill_on_close() -> Result<Self, BackgroundError> {
        use std::mem::size_of;

        use windows::Win32::System::JobObjects::{
            CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject,
        };

        unsafe {
            let handle =
                CreateJobObjectW(None, windows::core::PCWSTR::null()).map_err(|error| {
                    BackgroundError::new(
                        ErrorCode::StartFailed,
                        format!("failed to create job object: {error}"),
                    )
                })?;

            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

            if let Err(error) = SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                &info as *const _ as *const _,
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            ) {
                let _ = windows::Win32::Foundation::CloseHandle(handle);
                return Err(BackgroundError::new(
                    ErrorCode::StartFailed,
                    format!("failed to configure job object: {error}"),
                ));
            }

            Ok(Self(handle))
        }
    }

    fn assign(&self, raw: std::os::windows::io::RawHandle) -> Result<(), BackgroundError> {
        use windows::Win32::Foundation::HANDLE;
        use windows::Win32::System::JobObjects::AssignProcessToJobObject;

        unsafe {
            AssignProcessToJobObject(self.0, HANDLE(raw)).map_err(|error| {
                BackgroundError::new(
                    ErrorCode::StartFailed,
                    format!("failed to assign process to job object: {error}"),
                )
            })
        }
    }

    fn terminate(&self) {
        use windows::Win32::System::JobObjects::TerminateJobObject;

        unsafe {
            let _ = TerminateJobObject(self.0, 1);
        }
    }
}

#[cfg(windows)]
impl Drop for JobHandle {
    fn drop(&mut self) {
        unsafe {
            let _ = windows::Win32::Foundation::CloseHandle(self.0);
        }
    }
}

fn default_true() -> bool {
    true
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(all(test, windows))]
mod tests {
    use std::os::windows::io::AsRawHandle;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    use super::JobHandle;

    #[test]
    fn job_kill_on_close_terminates_assigned_child() {
        let mut child = Command::new("ping")
            .args(["-n", "30", "127.0.0.1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn ping");

        let job = JobHandle::create_kill_on_close().expect("create job");
        job.assign(child.as_raw_handle()).expect("assign child");

        // Simulates the app process disappearing: closing the job handle with
        // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE must terminate the tree.
        drop(job);

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if child.try_wait().expect("try_wait").is_some() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                panic!("child survived job close");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
