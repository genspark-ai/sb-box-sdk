//! The [`Sandbox`] handle: commands, code, files and PTY on one sandbox.

use std::collections::HashMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{Stream, StreamExt, TryStreamExt};
use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::sandboxes::Sandboxes;
use crate::sse::{events_of, SseEvent};
use crate::transport::{
    call_options, Call, CallOpts, Prepared, Retry, Transport, BOOT_TIMEOUT, NO_DEADLINE,
};
use crate::types::{
    CodeResult, CommandResult, DiskApply, ExecEvent, ExecOptions, FileEntry, MetricPoint,
    MigrateTarget, Migration, Page, ProcessInfo, PtyOptions, ResourceUpdate, RunCodeOptions,
    SandboxInfo,
};

/// Boxed event stream returned by streaming calls.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<ExecEvent>> + Send>>;
/// [`EventStream`] items paired with the server sequence id of output chunks
/// (see `BackgroundCommand::connect_with_seq`).
pub type SeqEventStream = Pin<Box<dyn Stream<Item = Result<(Option<u64>, ExecEvent)>> + Send>>;
/// Boxed stream of file chunks returned by [`Files::read_stream`].
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// Request timeout of an in-memory file transfer.
const FILE_TIMEOUT: Duration = Duration::from_secs(600);
/// Files written at once by [`Files::write_many`] unless told otherwise.
const WRITE_MANY_CONCURRENCY: usize = 4;

/// A handle to one sandbox. Obtained from `client.sandboxes().create/get`, or from
/// `client.sandboxes().attach(id)` without a request.
#[derive(Debug, Clone)]
pub struct Sandbox {
    t: Arc<Transport>,
    info: SandboxInfo,
    /// What the `with_*` methods set.
    o: CallOpts,
}

/// Argument accepted by [`Sandbox::exec`]: a `&str` runs via `/bin/sh -c`, a slice is argv.
pub enum Command<'a> {
    Shell(&'a str),
    Argv(&'a [&'a str]),
}

impl<'a> From<&'a str> for Command<'a> {
    fn from(s: &'a str) -> Self {
        Command::Shell(s)
    }
}
impl<'a> From<&'a [&'a str]> for Command<'a> {
    fn from(a: &'a [&'a str]) -> Self {
        Command::Argv(a)
    }
}
impl<'a, const N: usize> From<&'a [&'a str; N]> for Command<'a> {
    fn from(a: &'a [&'a str; N]) -> Self {
        Command::Argv(a)
    }
}
impl<'a> From<&'a Vec<&'a str>> for Command<'a> {
    fn from(a: &'a Vec<&'a str>) -> Self {
        Command::Argv(a)
    }
}

impl Command<'_> {
    fn argv(&self) -> Vec<String> {
        match self {
            Command::Shell(s) => vec!["/bin/sh".into(), "-c".into(), (*s).to_owned()],
            Command::Argv(a) => a.iter().map(|s| (*s).to_owned()).collect(),
        }
    }
}

fn exec_body(cmd: &Command<'_>, o: &ExecOptions, with_timeout: bool) -> Value {
    let mut b = json!({ "command": cmd.argv() });
    if let Some(c) = &o.cwd {
        b["cwd"] = json!(c);
    }
    if let Some(e) = &o.env {
        b["envVars"] = json!(e);
    }
    if let Some(u) = &o.user {
        b["user"] = json!(u);
    }
    if with_timeout {
        b["timeout"] = json!(o.timeout.unwrap_or(60));
    }
    b
}

fn to_exec_event(ev: SseEvent) -> Option<ExecEvent> {
    let d: Value = serde_json::from_str(&ev.data).unwrap_or(Value::Null);
    let s = |k: &str| d.get(k).and_then(Value::as_str).map(str::to_owned);
    Some(match ev.event.as_str() {
        "execId" => ExecEvent::Started {
            exec_id: s("execId").unwrap_or_default(),
        },
        "stdout" => ExecEvent::Stdout(s("data").unwrap_or_default()),
        "stderr" => ExecEvent::Stderr(s("data").unwrap_or_default()),
        "data" => ExecEvent::Data(s("data").unwrap_or_default()),
        "exit" => ExecEvent::Exit {
            exit_code: d.get("exitCode").and_then(Value::as_i64).unwrap_or(-1) as i32,
        },
        "error" => ExecEvent::Error {
            message: s("error").unwrap_or_else(|| ev.data.clone()),
            stage: s("stage"),
        },
        "gap" => ExecEvent::Gap {
            message: s("error").unwrap_or_else(|| ev.data.clone()),
        },
        "done" => ExecEvent::Done,
        _ => return None,
    })
}

/// The server sequence id (`id:` line) of an SSE event, when it carries one.
fn seq_of(ev: &SseEvent) -> Option<u64> {
    ev.id.as_deref().and_then(|s| s.parse().ok())
}

/// The error of a stream that stayed silent for longer than its bound.
fn silent(what: &str, bound: Duration) -> Error {
    Error::transport(format!(
        "{what}: timed out: no data from the stream for {bound:?} (request timeout)"
    ))
}

/// The body of a streamed answer, chunk by chunk. The stream owns the response: dropping
/// it — at any point — drops the response and releases its pool slot.
///
/// With `silence`, the longest gap without a byte: when it is exceeded the stream yields
/// one [`Error::Transport`], drops the response and ends.
fn chunks(prepared: Prepared, silence: Option<(Duration, String)>) -> ByteStream {
    let body = prepared.bytes_stream().map(|c| c.map_err(Error::transport));
    let Some((bound, what)) = silence else {
        return Box::pin(body);
    };
    let body: ByteStream = Box::pin(body);
    Box::pin(futures_util::stream::unfold(Some(body), move |state| {
        let what = what.clone();
        async move {
            // `None`: the stream ended or timed out; the response is gone already.
            let mut body = state?;
            match tokio::time::timeout(bound, body.next()).await {
                Ok(Some(chunk)) => Some((chunk, Some(body))),
                Ok(None) => None,
                Err(_) => {
                    drop(body);
                    Some((Err(silent(&what, bound)), None))
                }
            }
        }
    }))
}

/// The response as an event stream. With `unknown` (a call with side effects that is never
/// retried), a connection lost mid-stream is [`Error::ResultUnknown`].
fn event_stream(
    prepared: Prepared,
    unknown: bool,
    silence: Option<(Duration, String)>,
) -> EventStream {
    let s = events_of(chunks(prepared, silence))
        .try_filter_map(|ev| std::future::ready(Ok(to_exec_event(ev))));
    if unknown {
        Box::pin(s.map_err(Error::into_result_unknown))
    } else {
        Box::pin(s)
    }
}

/// The error an `error` event of a streamed command stands for.
/// (`message` and `stage` are already redacted.)
fn stream_failure(message: String, stage: Option<String>) -> Error {
    if stage.as_deref() == Some("timeout") {
        let body = json!({ "error": message, "stage": "timeout" }).to_string();
        return Error::from_response(408, &body, None, None);
    }
    Error::Command {
        message: crate::error::redact(&message),
        stage,
    }
}

impl Sandbox {
    pub(crate) fn new(t: Arc<Transport>, info: SandboxInfo, o: CallOpts) -> Self {
        Self { t, info, o }
    }

    fn svc(&self) -> Sandboxes {
        Sandboxes {
            t: self.t.clone(),
            o: self.o.clone(),
        }
    }

    /// This handle without per-call options: what a command or PTY handle keeps (their
    /// control calls take none).
    fn plain(&self) -> Sandbox {
        Sandbox {
            t: self.t.clone(),
            info: self.info.clone(),
            o: CallOpts::default(),
        }
    }

    call_options!(common);
    call_options!(lifecycle);

    fn p(&self, suffix: &str) -> String {
        format!("sandboxes/{}/{suffix}", self.info.id)
    }

    // ------------------------------------------------------------ record

    /// Sandbox id.
    pub fn id(&self) -> &str {
        &self.info.id
    }
    /// Last known state (call [`Sandbox::refresh`] to update); `""` on a handle made by
    /// `attach` whose record has not been fetched.
    pub fn state(&self) -> &str {
        &self.info.state
    }
    /// The full record as last fetched.
    pub fn info(&self) -> &SandboxInfo {
        &self.info
    }
    /// Public URL for `port`; `None` while the record is not known (a handle made by
    /// `attach`, before [`Sandbox::refresh`]).
    pub fn port_url(&self, port: u16) -> Option<String> {
        self.info.port_url(port)
    }

    /// Re-fetch the record.
    pub async fn refresh(&mut self) -> Result<&SandboxInfo> {
        self.info = self.t.get(&format!("sandboxes/{}", self.info.id)).await?;
        Ok(&self.info)
    }
    /// Kill the sandbox; every later call answers not-found.
    pub async fn kill(&self) -> Result<()> {
        self.svc().kill(&self.info.id).await
    }
    /// Freeze (see [`Sandboxes::freeze`]).
    pub async fn freeze(&mut self, wait: bool) -> Result<&SandboxInfo> {
        self.info = self.svc().freeze(&self.info.id, wait).await?;
        Ok(&self.info)
    }
    /// Resume a frozen sandbox.
    pub async fn resume(&mut self, timeout: Option<u64>) -> Result<&SandboxInfo> {
        self.info = self.svc().resume(&self.info.id, timeout).await?;
        Ok(&self.info)
    }
    /// Roll back to a saved version (`0` = newest).
    pub async fn rollback(&mut self, version: i64, timeout: Option<u64>) -> Result<&SandboxInfo> {
        self.info = self.svc().rollback(&self.info.id, version, timeout).await?;
        Ok(&self.info)
    }
    /// Clone into a new sandbox.
    pub async fn clone_sandbox(
        &self,
        version: i64,
        metadata: Option<&HashMap<String, String>>,
    ) -> Result<Sandbox> {
        self.svc()
            .clone_sandbox(&self.info.id, version, metadata)
            .await
    }
    /// Set / clear (`0`) the lifetime deadline, in seconds.
    pub async fn set_timeout(&self, seconds: u64) -> Result<()> {
        self.svc().set_timeout(&self.info.id, seconds).await
    }
    /// Reset (fresh boot from disk).
    pub async fn reset(&mut self) -> Result<&SandboxInfo> {
        self.info = self.svc().reset(&self.info.id).await?;
        Ok(&self.info)
    }
    /// Resource metrics (unix seconds range).
    pub async fn metrics(&self, start: Option<i64>, end: Option<i64>) -> Result<Vec<MetricPoint>> {
        self.svc().metrics(&self.info.id, start, end).await
    }
    /// [`metrics`](Self::metrics) with the decoded answer as received in [`Page::raw`].
    pub async fn metrics_page(
        &self,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<Page<MetricPoint>> {
        self.svc().metrics_page(&self.info.id, start, end).await
    }
    /// Grow the disk to `disk_size_gb` GB (see [`Sandboxes::grow_disk`]). The handle takes the
    /// record from the answer.
    pub async fn grow_disk(
        &mut self,
        disk_size_gb: u32,
        apply: Option<DiskApply>,
    ) -> Result<ResourceUpdate> {
        let out = self
            .svc()
            .grow_disk(&self.info.id, disk_size_gb, apply)
            .await?;
        if let Some(info) = &out.sandbox {
            self.info = info.clone();
        }
        Ok(out)
    }
    /// Move the sandbox onto another template, keeping its disk (see [`Sandboxes::migrate`]).
    /// The handle takes the record from the answer.
    pub async fn migrate(&mut self, target: &MigrateTarget) -> Result<Migration> {
        let out = self.svc().migrate(&self.info.id, target).await?;
        if let Some(info) = &out.sandbox {
            self.info = info.clone();
        }
        Ok(out)
    }

    // ------------------------------------------------------------ commands

    /// Run a command and wait. A non-zero exit code is returned, not raised;
    /// only a timeout raises ([`Error::CommandTimeout`]).
    ///
    /// Never retried. A connection lost after the request was sent is
    /// [`Error::ResultUnknown`]: the command may have run.
    pub async fn exec<'a>(
        &self,
        cmd: impl Into<Command<'a>>,
        opts: &ExecOptions,
    ) -> Result<CommandResult> {
        let body = self.o.body(&exec_body(&cmd.into(), opts, true))?;
        let timeout = self.command_budget(opts.timeout);
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&self.p("exec")),
                Some(body),
                Call::long(Retry::Never, timeout).result_unknown(),
            )
            .await
    }

    /// Run a command and stream its output as [`ExecEvent`]s. A connection lost after the
    /// request was sent (before or in the middle of the stream) is [`Error::ResultUnknown`].
    pub async fn exec_stream<'a>(
        &self,
        cmd: impl Into<Command<'a>>,
        opts: &ExecOptions,
    ) -> Result<EventStream> {
        let body = self.o.body(&exec_body(&cmd.into(), opts, true))?;
        let timeout = self.command_budget(opts.timeout);
        let prepared = self
            .t
            .execute(
                Call::long(Retry::Never, timeout).result_unknown(),
                reqwest::Method::POST,
                &self.o.path(&self.p("sse/exec")),
                |rb| {
                    rb.header(reqwest::header::CONTENT_TYPE, "application/json")
                        .header(reqwest::header::ACCEPT, "text/event-stream")
                        .body(body.clone())
                },
            )
            .await?;
        Ok(event_stream(prepared, true, None))
    }

    /// Run a command, handing its output to `on_stdout` / `on_stderr` chunk by chunk as it is
    /// produced, and return the same [`CommandResult`] as [`exec`](Self::exec) (the full
    /// stdout / stderr and the exit code). Pass `|_| {}` for a stream you do not follow.
    ///
    /// A timeout is [`Error::CommandTimeout`], any other failure the command stream reports
    /// is [`Error::Command`], and a stream that ends without an exit status is
    /// [`Error::ResultUnknown`].
    pub async fn exec_with<'a>(
        &self,
        cmd: impl Into<Command<'a>>,
        opts: &ExecOptions,
        mut on_stdout: impl FnMut(&str),
        mut on_stderr: impl FnMut(&str),
    ) -> Result<CommandResult> {
        let mut events = self.exec_stream(cmd, opts).await?;
        let mut stdout = String::new();
        let mut stderr = String::new();
        while let Some(ev) = events.next().await {
            match ev? {
                ExecEvent::Stdout(d) => {
                    on_stdout(&d);
                    stdout.push_str(&d);
                }
                ExecEvent::Stderr(d) => {
                    on_stderr(&d);
                    stderr.push_str(&d);
                }
                ExecEvent::Exit { exit_code } => {
                    return Ok(CommandResult {
                        stdout,
                        stderr,
                        exit_code,
                        extra: Default::default(),
                    })
                }
                ExecEvent::Error { message, stage } => {
                    // The event is the server's text: nothing of a credential goes into
                    // the error made from it.
                    let message = self.t.scrub(&message).await;
                    let stage = match stage {
                        Some(s) => Some(self.t.scrub(&s).await),
                        None => None,
                    };
                    return Err(stream_failure(message, stage));
                }
                _ => {}
            }
        }
        Err(Error::ResultUnknown(
            "the command's output stream ended without an exit status".into(),
        ))
    }

    /// Run code in the stateful interpreter (public base template). Never retried; a
    /// connection lost after the request was sent is [`Error::ResultUnknown`].
    pub async fn run_code(&self, code: &str, opts: &RunCodeOptions) -> Result<CodeResult> {
        let mut b = json!({
            "code": code,
            "language": opts.language.as_deref().unwrap_or("python"),
            "timeout": opts.timeout.unwrap_or(60),
        });
        if let Some(c) = &opts.context_id {
            b["contextId"] = json!(c);
        }
        if let Some(e) = &opts.env {
            b["envVars"] = json!(e);
        }
        if let Some(i) = &opts.images {
            b["images"] = json!(i);
        }
        let timeout = self.command_budget(opts.timeout);
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&self.p("run-code")),
                Some(self.o.body(&b)?),
                Call::long(Retry::Never, timeout).result_unknown(),
            )
            .await
    }

    /// Background commands.
    pub fn commands(&self) -> Commands<'_> {
        Commands { sb: self }
    }
    /// Files.
    pub fn files(&self) -> Files<'_> {
        Files { sb: self }
    }
    /// Pseudo-terminals.
    pub fn pty(&self) -> Pty<'_> {
        Pty { sb: self }
    }

    /// The request budget of `exec` / `exec_stream` / `run_code`: the per-call one, else
    /// the command's timeout + 30 s.
    fn command_budget(&self, command_timeout: Option<u64>) -> Duration {
        self.o
            .timeout(Duration::from_secs(command_timeout.unwrap_or(60) + 30))
    }

    /// A control call on a running process: no per-call options.
    async fn ok_post<T: serde::de::DeserializeOwned>(
        &self,
        suffix: &str,
        body: &Value,
    ) -> Result<T> {
        self.t
            .post(&self.p(suffix), body, Retry::Never, self.t.timeout)
            .await
    }

    /// `commands/start` / `pty`: a short call that takes the per-call options (120 s
    /// unless a per-call budget says otherwise).
    async fn start_post(&self, suffix: &str, body: &Value) -> Result<ProcessInfo> {
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&self.p(suffix)),
                Some(self.o.body(body)?),
                Call::short(Retry::Never, self.o.timeout(BOOT_TIMEOUT)),
            )
            .await
    }

    /// The handle of a process known by its exec id alone.
    fn process(&self, exec_id: &str, pid: Option<i64>, what: &str) -> Result<ProcessInfo> {
        if exec_id.trim().is_empty() {
            return Err(Error::Config(format!("{what} needs an exec id")));
        }
        Ok(ProcessInfo {
            exec_id: exec_id.to_owned(),
            pid,
            sandbox_id: Some(self.info.id.clone()),
            extra: Default::default(),
        })
    }

    /// Open an SSE stream that lasts as long as the server keeps it (long pool) and hand
    /// out its chunks. `silence` bounds the wait for the response headers and every gap
    /// between two chunks; it is not a deadline on the stream and is not sent.
    async fn sse_open(&self, suffix: &str, silence: Option<Duration>) -> Result<ByteStream> {
        let path = self.p(suffix);
        let open = self.t.execute(
            Call::long(Retry::Never, NO_DEADLINE),
            reqwest::Method::GET,
            &path,
            |rb| rb.header(reqwest::header::ACCEPT, "text/event-stream"),
        );
        let Some(bound) = silence else {
            return Ok(chunks(open.await?, None));
        };
        let what = format!("GET {path}");
        // Giving up drops the request in flight, and with it the connection.
        let prepared = match tokio::time::timeout(bound, open).await {
            Ok(prepared) => prepared?,
            Err(_) => return Err(silent(&what, bound)),
        };
        Ok(chunks(prepared, Some((bound, what))))
    }

    async fn sse_get(&self, suffix: &str, silence: Option<Duration>) -> Result<EventStream> {
        let body = self.sse_open(suffix, silence).await?;
        Ok(Box::pin(events_of(body).try_filter_map(|ev| {
            std::future::ready(Ok(to_exec_event(ev)))
        })))
    }
}

/// `sandbox.commands()`.
pub struct Commands<'s> {
    sb: &'s Sandbox,
}

impl Commands<'_> {
    /// `POST commands/start`.
    pub async fn start<'a>(
        &self,
        cmd: impl Into<Command<'a>>,
        opts: &ExecOptions,
    ) -> Result<BackgroundCommand> {
        let body = exec_body(&cmd.into(), opts, false);
        let info = self.sb.start_post("commands/start", &body).await?;
        Ok(BackgroundCommand {
            sb: self.sb.plain(),
            info,
            seen: Arc::default(),
            found: Arc::default(),
            silence: None,
        })
    }
    /// A handle to a command that is already running, from its exec id — no request. The
    /// same [`BackgroundCommand`] that [`start`](Self::start) returns: `input`, `close`,
    /// `wait`, `connect*` and `result` go by the exec id alone. `pid` is what `kill` goes by;
    /// with `None`, the first [`BackgroundCommand::kill`] looks it up. The output the handle
    /// has seen starts empty. An empty exec id is [`Error::Config`].
    pub fn attach(&self, exec_id: &str, pid: Option<i64>) -> Result<BackgroundCommand> {
        Ok(BackgroundCommand {
            info: self.sb.process(exec_id, pid, "commands().attach")?,
            sb: self.sb.plain(),
            seen: Arc::default(),
            found: Arc::default(),
            silence: None,
        })
    }
    /// `GET commands`.
    pub async fn list(&self) -> Result<Vec<ProcessInfo>> {
        self.sb.t.get(&self.sb.p("commands")).await
    }
    /// `POST commands/kill`.
    pub async fn kill(&self, pid: i64, signal: Option<i32>) -> Result<()> {
        let _: Value = self
            .sb
            .ok_post(
                "commands/kill",
                &json!({ "pid": pid, "signal": signal.unwrap_or(9) }),
            )
            .await?;
        Ok(())
    }
    /// `POST commands/send-stdin`.
    pub async fn send_stdin(&self, pid: i64, data: &str) -> Result<()> {
        let _: Value = self
            .sb
            .ok_post("commands/send-stdin", &json!({ "pid": pid, "data": data }))
            .await?;
        Ok(())
    }
}

/// The output the last `result` call of a background command collected.
#[derive(Debug, Default)]
struct Seen {
    stdout: String,
    stderr: String,
}

/// A running background command. Clones share the output the last
/// [`result`](BackgroundCommand::result) collected.
#[derive(Debug, Clone)]
pub struct BackgroundCommand {
    sb: Sandbox,
    info: ProcessInfo,
    seen: Arc<Mutex<Seen>>,
    /// The pid `kill` looked up, when the handle was made without one.
    found: Arc<OnceLock<i64>>,
    /// The silence bound of the output streams, when one was set.
    silence: Option<Duration>,
}

impl BackgroundCommand {
    /// The same handle with `timeout` as the silence bound of its output streams —
    /// `connect`, `connect_from`, `connect_with_seq` and the stream [`result`](Self::result)
    /// follows: the longest the stream may go without receiving a byte, which also bounds
    /// the wait for the response headers. It is not the life of the stream: one that
    /// keeps delivering runs as long as the command does. When it is exceeded the stream
    /// fails with [`Error::Transport`] ([`Error::is_transport`]) and its response is
    /// dropped. [`result`](Self::result) gives the request for the exit status that
    /// follows its stream the same budget. Without it a stream has no bound of its own.
    /// It is never sent to the server, and the other calls of the handle (`wait`,
    /// `input`, `kill` …) ignore it.
    ///
    /// ```no_run
    /// # async fn demo(sb: sbbox::Sandbox) -> sbbox::Result<()> {
    /// use std::time::Duration;
    /// let cmd = sb
    ///     .commands()
    ///     .attach("exec-…", None)?
    ///     .with_request_timeout(Duration::from_secs(30)); // give up after 30 s of silence
    /// let out = cmd.result(|_| {}, |_| {}).await?;
    /// # Ok(()) }
    /// ```
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.silence = Some(timeout);
        self
    }

    pub fn exec_id(&self) -> &str {
        &self.info.exec_id
    }
    /// The process id, when known: given by `start` / `attach`, or looked up by
    /// [`kill`](Self::kill).
    pub fn pid(&self) -> Option<i64> {
        self.info.pid.or_else(|| self.found.get().copied())
    }
    /// Write to stdin. Returns bytes written.
    pub async fn input(&self, data: &str) -> Result<u64> {
        let v: Value = self
            .sb
            .ok_post(
                &format!("commands/{}/input", self.info.exec_id),
                &json!({ "data": data }),
            )
            .await?;
        Ok(v.get("written").and_then(Value::as_u64).unwrap_or(0))
    }
    /// Close stdin.
    pub async fn close(&self) -> Result<()> {
        let _: Value = self
            .sb
            .ok_post(&format!("commands/{}/close", self.info.exec_id), &json!({}))
            .await?;
        Ok(())
    }
    /// The standard output the last [`result`](Self::result) on this handle (or a clone)
    /// collected; empty before one. Reading a `connect*` stream does not fill it: a stream
    /// hands each chunk to its consumer and keeps nothing.
    pub fn stdout(&self) -> String {
        self.seen().stdout.clone()
    }
    /// The standard error the last [`result`](Self::result) collected (see
    /// [`stdout`](Self::stdout)).
    pub fn stderr(&self) -> String {
        self.seen().stderr.clone()
    }
    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Follow the command to its end and return its output and exit code.
    ///
    /// Attaches to the output stream (handing each chunk to `on_stdout` / `on_stderr`; pass
    /// `|_| {}` for a stream you do not follow), then asks for the exit status. Output
    /// produced before this handle attached is only included while the server still holds it.
    ///
    /// This is the call that collects: the returned [`CommandResult`] holds the whole
    /// stdout / stderr of the stream it followed, and [`stdout`](Self::stdout) /
    /// [`stderr`](Self::stderr) hold the same afterwards (what arrived, when the stream
    /// failed). A second call replaces what the handle holds; it does not add to it. To
    /// follow a long-running command without keeping its output, read
    /// [`connect`](Self::connect) instead.
    pub async fn result(
        &self,
        mut on_stdout: impl FnMut(&str),
        mut on_stderr: impl FnMut(&str),
    ) -> Result<CommandResult> {
        let mut stdout = String::new();
        let mut stderr = String::new();
        let followed = match self.connect().await {
            Ok(mut events) => loop {
                match events.next().await {
                    Some(Ok(ExecEvent::Stdout(d))) => {
                        on_stdout(&d);
                        stdout.push_str(&d);
                    }
                    Some(Ok(ExecEvent::Stderr(d))) => {
                        on_stderr(&d);
                        stderr.push_str(&d);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => break Err(e),
                    None => break Ok(()),
                }
            },
            // The server already reaped the stream: there is nothing left to follow.
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(e),
        };
        // The handle holds what this call collected — also when the stream failed.
        *self.seen() = Seen {
            stdout: stdout.clone(),
            stderr: stderr.clone(),
        };
        followed?;
        // The silence bound of the stream is the budget of the request that follows it.
        let exit_code = match self.silence {
            Some(bound) => match tokio::time::timeout(bound, self.wait()).await {
                Ok(code) => code?,
                Err(_) => {
                    let what = format!("POST {}", self.wait_path());
                    return Err(Error::transport(format!(
                        "{what}: timed out: no answer within {bound:?} (request timeout)"
                    )));
                }
            },
            None => self.wait().await?,
        };
        Ok(CommandResult {
            stdout,
            stderr,
            exit_code,
            extra: Default::default(),
        })
    }
    fn wait_path(&self) -> String {
        self.sb.p(&format!("commands/{}/wait", self.info.exec_id))
    }
    /// Block until exit; returns the exit code. It waits as long as the command runs:
    /// [`with_request_timeout`](Self::with_request_timeout) does not bound it (it bounds
    /// the wait [`result`](Self::result) makes).
    pub async fn wait(&self) -> Result<i32> {
        let v: Value = self
            .sb
            .t
            .json_with(
                reqwest::Method::POST,
                &self.wait_path(),
                Some(&json!({})),
                Call::long(Retry::Never, NO_DEADLINE),
            )
            .await?;
        Ok(v.get("exitCode").and_then(Value::as_i64).unwrap_or(-1) as i32)
    }
    /// Kill by pid (`signal` default 9). A handle that does not know its pid reads
    /// `GET …/commands` once, takes the pid of the row with this exec id and remembers it;
    /// when no row matches, the command is not running: [`Error::NotFound`], and no kill is
    /// sent.
    pub async fn kill(&self, signal: Option<i32>) -> Result<()> {
        let pid = match self.pid() {
            Some(pid) => pid,
            None => {
                let rows = self.sb.commands().list().await?;
                let pid = rows
                    .iter()
                    .find(|row| row.exec_id == self.info.exec_id)
                    .and_then(|row| row.pid)
                    .ok_or_else(|| {
                        Error::not_found(format!(
                            "no running command with exec id {} in sandbox {}",
                            self.info.exec_id,
                            self.sb.id()
                        ))
                    })?;
                *self.found.get_or_init(|| pid)
            }
        };
        self.sb.commands().kill(pid, signal).await
    }
    /// Attach to the command's output stream (SSE; user guide §8.3 / §15.4).
    ///
    /// Yields [`ExecEvent::Stdout`] / [`ExecEvent::Stderr`], [`ExecEvent::Gap`] when the server
    /// had to drop unread output, [`ExecEvent::Error`] on a server-side failure, and a final
    /// [`ExecEvent::Done`] once the command has exited. Detaching never kills the command.
    /// A command the server already reaped answers either `404` (`Error::NotFound`) or an
    /// [`ExecEvent::Error`] followed by [`ExecEvent::Done`]. Use
    /// [`connect_from`](Self::connect_from) to re-attach without replay. No position is
    /// sent.
    pub async fn connect(&self) -> Result<EventStream> {
        Ok(Box::pin(
            self.connect_with_seq(None).await?.map_ok(|(_, ev)| ev),
        ))
    }

    /// [`connect`](Self::connect) re-attaching after `from_seq` (the last sequence id you
    /// processed, see [`connect_with_seq`](Self::connect_with_seq)): the events after
    /// sequence `from_seq`. `0` is a position too — from the first event — and is sent as
    /// `from_seq=0`.
    pub async fn connect_from(&self, from_seq: u64) -> Result<EventStream> {
        Ok(Box::pin(
            self.connect_with_seq(from_seq).await?.map_ok(|(_, ev)| ev),
        ))
    }

    /// Like [`connect_from`](Self::connect_from) but each item also carries the server
    /// sequence id of the chunk (`None` for `Gap` / `Done` / `Error`), which is what you hand
    /// back as `from_seq` to resume after a dropped connection. `from_seq` is a `u64`
    /// (sent as given, `0` included) or `None` for no position.
    pub async fn connect_with_seq(
        &self,
        from_seq: impl Into<Option<u64>>,
    ) -> Result<SeqEventStream> {
        let suffix = match from_seq.into() {
            Some(seq) => format!("commands/{}/connect?from_seq={seq}", self.info.exec_id),
            None => format!("commands/{}/connect", self.info.exec_id),
        };
        let body = self.sb.sse_open(&suffix, self.silence).await?;
        // Each chunk goes to the consumer and nowhere else: the stream keeps nothing.
        Ok(Box::pin(events_of(body).try_filter_map(|ev| {
            let seq = seq_of(&ev);
            std::future::ready(Ok(to_exec_event(ev).map(|e| (seq, e))))
        })))
    }
}

/// `sandbox.files()`.
pub struct Files<'s> {
    sb: &'s Sandbox,
}

fn q(path: &str, user: Option<&str>) -> String {
    let mut s = format!("path={}", urlenc(path));
    if let Some(u) = user {
        s.push_str(&format!("&user={}", urlenc(u)));
    }
    s
}

fn urlenc(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

impl Files<'_> {
    /// `POST files/stream` with `body`; `size` is what the sandbox must report as stored.
    async fn put(
        &self,
        path: &str,
        body: reqwest::Body,
        size: Option<u64>,
        user: Option<&str>,
    ) -> Result<u64> {
        let in_memory = body.as_bytes().map(|b| b.len() as u64);
        if let (Some(have), Some(said)) = (in_memory, size) {
            if have != said {
                return Err(Error::Config(format!(
                    "write to {path}: size={said} but the data is {have} bytes"
                )));
            }
        }
        let expected = in_memory.or(size);
        let timeout = if in_memory.is_some() {
            FILE_TIMEOUT
        } else {
            NO_DEADLINE
        };
        let suffix = format!("files/stream?{}", q(path, user));
        // A keyless client may send the request a second time with a new key (`401`): keep
        // what is in memory to send again; a stream can be sent only once.
        let again: Option<Bytes> = if self.sb.t.auth.renewable() {
            body.as_bytes().map(Bytes::copy_from_slice)
        } else {
            None
        };
        let mut body = Some(body);
        let mut call = Call::long(Retry::Never, timeout);
        if again.is_none() {
            call = call.once();
        }
        let prepared = self
            .sb
            .t
            .execute(
                call,
                reqwest::Method::POST,
                &self.sb.p(&suffix),
                |mut rb| {
                    rb = rb.header(reqwest::header::CONTENT_TYPE, "application/octet-stream");
                    // A streamed body of known length goes out with Content-Length instead of
                    // chunked transfer encoding (in-memory bodies carry their own).
                    if let (None, Some(n)) = (in_memory, size) {
                        rb = rb.header(reqwest::header::CONTENT_LENGTH, n);
                    }
                    // Never retried, so a body that cannot be sent again is taken exactly once.
                    match &again {
                        Some(bytes) => rb.body(bytes.clone()),
                        None => rb.body(body.take().unwrap_or_default()),
                    }
                },
            )
            .await?;
        let v: Value = prepared.json().await?;
        let written = v.get("written").and_then(Value::as_u64);
        match (expected, written) {
            (Some(expected), Some(written)) if expected != written => Err(Error::IncompleteWrite {
                path: path.to_owned(),
                expected,
                written,
            }),
            _ => Ok(written.or(expected).unwrap_or(0)),
        }
    }

    /// Write raw bytes to `path`. Returns bytes written; [`Error::IncompleteWrite`] when the
    /// sandbox stored a different number of bytes than were sent.
    pub async fn write(
        &self,
        path: &str,
        data: impl Into<Bytes>,
        user: Option<&str>,
    ) -> Result<u64> {
        let data: Bytes = data.into();
        self.put(path, data.into(), None, user).await
    }

    /// Write a UTF-8 string.
    pub async fn write_text(&self, path: &str, text: &str, user: Option<&str>) -> Result<u64> {
        self.write(path, Bytes::copy_from_slice(text.as_bytes()), user)
            .await
    }

    /// Write a streamed body to `path` without holding it in memory: a `tokio::fs::File`, or
    /// any chunk stream through `reqwest::Body::wrap_stream`. Returns bytes written.
    ///
    /// With `size` the body is sent with `Content-Length` and the count the sandbox stored is
    /// checked against it ([`Error::IncompleteWrite`]); without it the body goes out with
    /// chunked transfer encoding and there is nothing to compare. Pass it when you know it
    /// ([`upload`](Self::upload) does so for a local file).
    ///
    /// ```no_run
    /// # async fn demo(sb: sbbox::Sandbox) -> sbbox::Result<()> {
    /// let file = tokio::fs::File::open("dataset.tar").await?;
    /// let size = file.metadata().await?.len();
    /// sb.files().write_stream("/data/dataset.tar", file, Some(size), None).await?;
    /// # Ok(()) }
    /// ```
    pub async fn write_stream(
        &self,
        path: &str,
        body: impl Into<reqwest::Body>,
        size: Option<u64>,
        user: Option<&str>,
    ) -> Result<u64> {
        self.put(path, body.into(), size, user).await
    }

    /// Stream the local file `src` to `path` in the sandbox; its length is sent and checked.
    /// Returns bytes written.
    pub async fn upload(
        &self,
        path: &str,
        src: impl AsRef<Path>,
        user: Option<&str>,
    ) -> Result<u64> {
        let file = tokio::fs::File::open(src).await?;
        let size = file.metadata().await?.len();
        self.put(path, file.into(), Some(size), user).await
    }

    /// Write several files, `concurrency` at a time (default 4). Returns the bytes written
    /// per file, in input order; the first failure ends the call.
    pub async fn write_many<I, P, B>(
        &self,
        files: I,
        user: Option<&str>,
        concurrency: Option<usize>,
    ) -> Result<Vec<u64>>
    where
        I: IntoIterator<Item = (P, B)>,
        P: Into<String>,
        B: Into<reqwest::Body>,
    {
        let files: Vec<(String, reqwest::Body)> = files
            .into_iter()
            .map(|(p, b)| (p.into(), b.into()))
            .collect();
        futures_util::stream::iter(files)
            .map(|(path, body)| async move { self.put(&path, body, None, user).await })
            .buffered(concurrency.unwrap_or(WRITE_MANY_CONCURRENCY).max(1))
            .try_collect()
            .await
    }

    async fn open(&self, path: &str, user: Option<&str>, timeout: Duration) -> Result<Prepared> {
        let suffix = format!("files/stream?{}", q(path, user));
        self.sb
            .t
            .execute(
                Call::long(Retry::Idempotent, timeout),
                reqwest::Method::GET,
                &self.sb.p(&suffix),
                |rb| rb,
            )
            .await
    }

    /// Read `path` as bytes.
    pub async fn read(&self, path: &str, user: Option<&str>) -> Result<Bytes> {
        let prepared = self.open(path, user, FILE_TIMEOUT).await?;
        prepared.bytes().await.map_err(Error::transport)
    }

    /// Read `path` as UTF-8 text (lossy).
    pub async fn read_text(&self, path: &str, user: Option<&str>) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.read(path, user).await?).into_owned())
    }

    /// Stream `path` in chunks, never holding the file in memory as a whole.
    pub async fn read_stream(&self, path: &str, user: Option<&str>) -> Result<ByteStream> {
        let prepared = self.open(path, user, NO_DEADLINE).await?;
        Ok(Box::pin(
            prepared.bytes_stream().map(|r| r.map_err(Error::transport)),
        ))
    }

    /// Stream `path` into the local file `dest`. Returns bytes written.
    ///
    /// The bytes go to a temporary file beside `dest` (`<dest>.<random>.part`) that is
    /// renamed onto `dest` once the whole file has arrived. On any failure — the sandbox
    /// refuses the read, the connection breaks, the disk is full — and when the call is
    /// dropped, the temporary file is removed: no empty or partial file is left, and a
    /// file that was already at `dest` keeps its content. A `dest` that is a symbolic link
    /// is written through, and a replaced file keeps its permissions.
    pub async fn download(
        &self,
        path: &str,
        dest: impl AsRef<Path>,
        user: Option<&str>,
    ) -> Result<u64> {
        use tokio::io::AsyncWriteExt;
        // Nothing is created when the sandbox refuses the read (e.g. not found).
        let mut chunks = self.read_stream(path, user).await?;
        // Through a symbolic link: the file it points at is the one replaced.
        let dest = match tokio::fs::canonicalize(dest.as_ref()).await {
            Ok(real) => real,
            Err(_) => dest.as_ref().to_path_buf(),
        };
        let mut name = dest.file_name().unwrap_or_default().to_os_string();
        name.push(format!(".{:012x}.part", rand::random::<u64>() >> 16));
        let part = PartFile(dest.with_file_name(name));
        let mut file = tokio::fs::File::create(&part.0).await?;
        let mut n = 0u64;
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            file.write_all(&chunk).await?;
            n += chunk.len() as u64;
        }
        file.flush().await?;
        drop(file);
        if let Ok(old) = tokio::fs::metadata(&dest).await {
            tokio::fs::set_permissions(&part.0, old.permissions()).await?;
        }
        tokio::fs::rename(&part.0, &dest).await?;
        part.keep();
        Ok(n)
    }

    /// List a directory (`[]` for a missing one).
    pub async fn list(&self, path: &str, user: Option<&str>) -> Result<Vec<FileEntry>> {
        self.sb
            .t
            .get(&self.sb.p(&format!("files/list?{}", q(path, user))))
            .await
    }
}

/// The temporary file of a download: removed on drop unless the download finished.
struct PartFile(std::path::PathBuf);

impl PartFile {
    fn keep(self) {
        std::mem::forget(self);
    }
}

impl Drop for PartFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// `sandbox.pty()`.
pub struct Pty<'s> {
    sb: &'s Sandbox,
}

impl Pty<'_> {
    /// Open a PTY.
    pub async fn open(&self, opts: &PtyOptions) -> Result<PtySession> {
        let mut b = json!({
            "command": opts.command.clone().unwrap_or_else(|| vec!["/bin/bash".into()]),
            "rows": opts.rows.unwrap_or(24),
            "cols": opts.cols.unwrap_or(80),
        });
        if let Some(c) = &opts.cwd {
            b["cwd"] = json!(c);
        }
        if let Some(e) = &opts.env {
            b["envVars"] = json!(e);
        }
        let info = self.sb.start_post("pty", &b).await?;
        Ok(PtySession {
            sb: self.sb.plain(),
            info,
            silence: None,
        })
    }

    /// A handle to a PTY that is already open, from its exec id — no request. The same
    /// [`PtySession`] that [`open`](Self::open) returns: `input`, `resize`, `kill` and
    /// `connect` go by the exec id alone; `pid` is only what [`PtySession::pid`] reports.
    /// An empty exec id is [`Error::Config`].
    pub fn attach(&self, exec_id: &str, pid: Option<i64>) -> Result<PtySession> {
        Ok(PtySession {
            info: self.sb.process(exec_id, pid, "pty().attach")?,
            sb: self.sb.plain(),
            silence: None,
        })
    }

    /// WebSocket URL for `GET /sandboxes/{id}/ws/pty` (auth via `X-Api-Key` header or `?api_key=`).
    pub fn ws_url(&self) -> String {
        let http = self.sb.t.url(&self.sb.p("ws/pty"));
        http.replacen("https://", "wss://", 1)
            .replacen("http://", "ws://", 1)
    }

    /// Open the WebSocket PTY (feature `ws`).
    #[cfg(feature = "ws")]
    pub async fn connect_ws(&self, opts: &PtyOptions) -> Result<crate::ws::WsPty> {
        crate::ws::WsPty::connect(self.sb.t.clone(), &self.ws_url(), opts).await
    }
}

/// An open PTY.
#[derive(Debug, Clone)]
pub struct PtySession {
    sb: Sandbox,
    info: ProcessInfo,
    /// The silence bound of `connect`, when one was set.
    silence: Option<Duration>,
}

impl PtySession {
    /// The same handle with `timeout` as the silence bound of [`connect`](Self::connect):
    /// the longest the stream may go without receiving a byte, which also bounds the wait
    /// for the response headers — not the life of the stream. When it is exceeded the
    /// stream fails with [`Error::Transport`] and its response is dropped. Without it the
    /// stream has no bound of its own. It is never sent to the server; `input`, `resize`
    /// and `kill` ignore it.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.silence = Some(timeout);
        self
    }

    pub fn exec_id(&self) -> &str {
        &self.info.exec_id
    }
    pub fn pid(&self) -> Option<i64> {
        self.info.pid
    }
    /// Send raw input bytes.
    pub async fn input(&self, data: impl Into<Bytes>) -> Result<()> {
        let data: Bytes = data.into();
        let suffix = format!("pty/{}/input", self.info.exec_id);
        let prepared = self
            .sb
            .t
            .execute(
                Call::short(Retry::Never, self.sb.t.timeout),
                reqwest::Method::POST,
                &self.sb.p(&suffix),
                |rb| {
                    rb.header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                        .body(data.clone())
                },
            )
            .await?;
        let _: Value = prepared.json().await?;
        Ok(())
    }
    /// Resize.
    pub async fn resize(&self, rows: u16, cols: u16) -> Result<()> {
        let _: Value = self
            .sb
            .ok_post(
                &format!("pty/{}/resize", self.info.exec_id),
                &json!({ "rows": rows, "cols": cols }),
            )
            .await?;
        Ok(())
    }
    /// Kill.
    pub async fn kill(&self) -> Result<()> {
        let _: Value = self
            .sb
            .ok_post(&format!("pty/{}/kill", self.info.exec_id), &json!({}))
            .await?;
        Ok(())
    }
    /// Attach to output ([`ExecEvent::Data`] / [`ExecEvent::Exit`]).
    pub async fn connect(&self) -> Result<EventStream> {
        self.sb
            .sse_get(&format!("pty/{}/connect", self.info.exec_id), self.silence)
            .await
    }
}
