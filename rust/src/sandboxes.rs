//! Sandbox lifecycle operations (`client.sandboxes()`).

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::sandbox::Sandbox;
use crate::transport::{call_options, Call, CallOpts, Retry, Transport, BOOT_TIMEOUT};
use crate::types::{
    CreateSandboxRequest, DiskApply, Grant, GrantRequest, MetricPoint, MigrateTarget, Migration,
    Page, ResourceUpdate, SandboxInfo, SandboxSummary,
};

/// `client.sandboxes()`.
#[derive(Debug, Clone)]
pub struct Sandboxes {
    pub(crate) t: Arc<Transport>,
    /// What the `with_*` methods set.
    pub(crate) o: CallOpts,
}

#[derive(serde::Deserialize)]
struct SandboxList {
    #[serde(default)]
    sandboxes: Vec<SandboxSummary>,
}

const LONG: Duration = BOOT_TIMEOUT;

impl Sandboxes {
    pub(crate) fn new(t: Arc<Transport>) -> Self {
        Self {
            t,
            o: CallOpts::default(),
        }
    }

    fn handle(&self, info: SandboxInfo) -> Sandbox {
        Sandbox::new(self.t.clone(), info, self.o.inherited())
    }

    call_options!(common);
    call_options!(lifecycle);

    /// A handle to the sandbox `id` without a request: the same [`Sandbox`] that
    /// [`get`](Self::get) returns, with only its id known. The whole per-sandbox surface
    /// works on it at once.
    ///
    /// The record is empty until [`Sandbox::refresh`] or a lifecycle call whose answer is the
    /// record (`freeze`, `resume`, `rollback`, `reset`, `grow_disk`, `migrate`) fills it in:
    /// [`Sandbox::state`] is `""`, every optional field is `None`, and
    /// [`Sandbox::port_url`] is `None`. Nothing else fetches it. The id is not checked: an
    /// unknown or killed sandbox shows as [`Error::NotFound`] on the first call that reaches
    /// the API. An empty id is [`Error::Config`].
    ///
    /// ```no_run
    /// # async fn demo(client: sbbox::Client) -> sbbox::Result<()> {
    /// let sb = client.sandboxes().attach("sbx-123")?; // no request
    /// let out = sb.exec("echo hi", &sbbox::ExecOptions::default()).await?;
    /// # Ok(()) }
    /// ```
    pub fn attach(&self, id: &str) -> Result<Sandbox> {
        if id.trim().is_empty() {
            return Err(Error::Config("attach needs a sandbox id".into()));
        }
        Ok(self.handle(SandboxInfo::unfetched(id)))
    }

    /// `POST /sandboxes`. Use [`CreateSandboxRequest::base`] for the public base template.
    pub async fn create(&self, req: &CreateSandboxRequest) -> Result<Sandbox> {
        if req.template_name.is_none() && req.template_id.is_none() {
            return Err(Error::Config(
                "create needs template_name or template_id (CreateSandboxRequest::base())".into(),
            ));
        }
        let body = match self.o.lifetime()? {
            Some(seconds) => {
                let mut built = serde_json::to_value(req).map_err(Error::transport)?;
                built["timeout"] = json!(seconds);
                self.o.body(&built)?
            }
            None => self.o.body(req)?,
        };
        let info: SandboxInfo = self
            .t
            .send(
                reqwest::Method::POST,
                &self.o.path("sandboxes"),
                Some(body),
                Call::short(Retry::Never, self.o.timeout(LONG)),
            )
            .await?;
        Ok(self.handle(info))
    }

    fn list_path(&self, states: &[&str]) -> String {
        let path = if states.is_empty() {
            "sandboxes".to_owned()
        } else {
            format!("sandboxes?state={}", states.join(","))
        };
        self.o.path(&path)
    }

    /// `GET /sandboxes?state=…`. `states` empty = all.
    pub async fn list(&self, states: &[&str]) -> Result<Vec<SandboxSummary>> {
        let l: SandboxList = self.t.get(&self.list_path(states)).await?;
        Ok(l.sandboxes)
    }

    /// [`list`](Self::list) with the answer's envelope: the rows, `has_more` (the answer's
    /// `hasMore`) and the decoded answer as received.
    pub async fn list_page(&self, states: &[&str]) -> Result<Page<SandboxSummary>> {
        let raw: Value = self.t.get(&self.list_path(states)).await?;
        Page::from_value(raw, "sandboxes")
    }

    /// `GET /sandboxes/shared`.
    pub async fn shared(&self) -> Result<Vec<SandboxInfo>> {
        self.t.get("sandboxes/shared").await
    }

    /// `GET /sandboxes/{id}` as a handle.
    pub async fn get(&self, id: &str) -> Result<Sandbox> {
        let info: SandboxInfo = self.t.get(&format!("sandboxes/{id}")).await?;
        Ok(self.handle(info))
    }

    /// Alias of [`Sandboxes::get`].
    pub async fn connect(&self, id: &str) -> Result<Sandbox> {
        self.get(id).await
    }

    /// `DELETE /sandboxes/{id}`.
    pub async fn kill(&self, id: &str) -> Result<()> {
        let _: Value = self.t.delete(&format!("sandboxes/{id}")).await?;
        Ok(())
    }

    /// `POST /sandboxes/{id}/freeze`. With `wait`, a `202` answer is followed by polling
    /// `GET` every 2 s (up to 90 s) until the state is `frozen`.
    pub async fn freeze(&self, id: &str, wait: bool) -> Result<SandboxInfo> {
        // No body unless the caller added fields.
        let body = self.o.body_or_none()?;
        let prepared = self
            .t
            .execute(
                Call::short(Retry::Idempotent, self.o.timeout(LONG)),
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/freeze")),
                |rb| match &body {
                    Some(b) => rb
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(b.clone()),
                    None => rb.header(reqwest::header::CONTENT_LENGTH, "0"),
                },
            )
            .await?;
        let accepted = prepared.status.as_u16() == 202;
        let body: Value = prepared.json().await?;
        let state = body.get("state").and_then(Value::as_str).unwrap_or("");
        if !accepted && body.get("id").is_some() {
            return serde_json::from_value(body).map_err(Error::transport);
        }
        if !wait && (accepted || state == "frozen") {
            // 202 without wait, or the `already frozen` shape: hand back the current record.
            return self.t.get(&format!("sandboxes/{id}")).await;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            let info: SandboxInfo = self.t.get(&format!("sandboxes/{id}")).await?;
            match info.state.as_str() {
                "frozen" => return Ok(info),
                "freezing" | "running" | "starting" => {}
                other => {
                    let message = format!("freeze ended in state {other}");
                    let message = self.t.scrub(&message).await;
                    return Err(Error::Conflict {
                        body: Box::new(crate::error::ApiErrorBody {
                            status: 409,
                            message,
                            ..Default::default()
                        }),
                    });
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::WaitTimeout {
                    what: format!("sandbox {id} to freeze"),
                });
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// The `timeout` field of a lifetime call: the fractional one set with `with_lifetime`,
    /// else the whole seconds of the argument.
    fn lifetime_or(&self, seconds: Option<u64>) -> Result<Option<Value>> {
        Ok(match self.o.lifetime()? {
            Some(l) => Some(json!(l)),
            None => seconds.map(|s| json!(s)),
        })
    }

    /// `POST /sandboxes/{id}/resume` (`timeout` in seconds).
    pub async fn resume(&self, id: &str, timeout: Option<u64>) -> Result<SandboxInfo> {
        let body = match self.lifetime_or(timeout)? {
            Some(t) => json!({ "timeout": t }),
            None => json!({}),
        };
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/resume")),
                Some(self.o.body(&body)?),
                Call::short(Retry::Idempotent, self.o.timeout(LONG)),
            )
            .await
    }

    /// `POST /sandboxes/{id}/rollback` (`version` 0 = newest save point).
    pub async fn rollback(
        &self,
        id: &str,
        version: i64,
        timeout: Option<u64>,
    ) -> Result<SandboxInfo> {
        if version < 0 {
            return Err(Error::Config(format!(
                "version must be 0 (the newest save point) or the number of an earlier one, got {version}"
            )));
        }
        let mut body = json!({ "version": version });
        if let Some(t) = self.lifetime_or(timeout)? {
            body["timeout"] = t;
        }
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/rollback")),
                Some(self.o.body(&body)?),
                Call::short(Retry::Never, self.o.timeout(LONG)),
            )
            .await
    }

    /// `POST /sandboxes/{id}/clone` — honours `Retry-After` on 503 while the clone starts
    /// (see [`with_wait_on_busy`](Self::with_wait_on_busy)).
    pub async fn clone_sandbox(
        &self,
        id: &str,
        version: i64,
        metadata: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<Sandbox> {
        let mut body = json!({ "version": version });
        if let Some(m) = metadata {
            body["metadata"] = json!(m);
        }
        let info: SandboxInfo = self
            .t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/clone")),
                Some(self.o.body(&body)?),
                Call::short(self.o.busy(), self.o.timeout(LONG)).deadline(LONG),
            )
            .await?;
        Ok(self.handle(info))
    }

    /// `POST /sandboxes/{id}/timeout` (`0` clears the deadline).
    pub async fn set_timeout(&self, id: &str, seconds: u64) -> Result<()> {
        let timeout = self.lifetime_or(Some(seconds))?;
        let _: Value = self
            .t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/timeout")),
                Some(self.o.body(&json!({ "timeout": timeout }))?),
                Call::short(Retry::Idempotent, self.t.timeout),
            )
            .await?;
        Ok(())
    }

    /// `POST /sandboxes/{id}/reset` — boots fresh from disk. Honours `Retry-After` on 503
    /// (see [`with_wait_on_busy`](Self::with_wait_on_busy)).
    pub async fn reset(&self, id: &str) -> Result<SandboxInfo> {
        self.t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/reset")),
                Some(self.o.body(&json!({}))?),
                Call::short(self.o.busy(), self.o.timeout(LONG)).deadline(LONG),
            )
            .await
    }

    /// `PATCH /sandboxes/{id}/resources` — grow the disk to `disk_size_gb` GB (grow only;
    /// online on a running sandbox). [`DiskApply::Later`] only records the size; it takes
    /// effect on the next resume or reset. The answer says how far it got
    /// ([`ResourceUpdate::applied`] / [`ResourceUpdate::pending`]). Never retried.
    pub async fn grow_disk(
        &self,
        id: &str,
        disk_size_gb: u32,
        apply: Option<DiskApply>,
    ) -> Result<ResourceUpdate> {
        if disk_size_gb == 0 {
            return Err(Error::Config(
                "disk_size_gb must be a positive number of GB".into(),
            ));
        }
        let mut body = json!({ "diskSizeGB": disk_size_gb });
        if let Some(a) = apply {
            body["apply"] = json!(a);
        }
        let raw: Value = self
            .t
            .send(
                reqwest::Method::PATCH,
                &self.o.path(&format!("sandboxes/{id}/resources")),
                Some(self.o.body(&body)?),
                Call::short(Retry::Never, self.o.timeout(LONG)),
            )
            .await?;
        Ok(ResourceUpdate::from_value(raw))
    }

    /// `POST /sandboxes/{id}/migrate` — move the sandbox onto another template, keeping its
    /// disk. A cold boot, like `reset`: processes are killed and memory is discarded.
    /// [`Migration::changed`] lists what differed; an empty list means the target differed in
    /// nothing and nothing was restarted. Honours `Retry-After` on 503 (up to 120 s; see
    /// [`with_wait_on_busy`](Self::with_wait_on_busy)).
    pub async fn migrate(&self, id: &str, target: &MigrateTarget) -> Result<Migration> {
        let body = match target {
            MigrateTarget::TemplateId(t) if !t.is_empty() => json!({ "templateId": t }),
            MigrateTarget::TemplateName(t) if !t.is_empty() => json!({ "templateName": t }),
            _ => return Err(Error::Config("migrate needs a template id or name".into())),
        };
        let raw: Value = self
            .t
            .send(
                reqwest::Method::POST,
                &self.o.path(&format!("sandboxes/{id}/migrate")),
                Some(self.o.body(&body)?),
                Call::short(self.o.busy(), self.o.timeout(LONG)).deadline(LONG),
            )
            .await?;
        Ok(Migration::from_value(raw))
    }

    fn metrics_path(id: &str, start: Option<i64>, end: Option<i64>) -> String {
        let mut q = Vec::new();
        if let Some(s) = start {
            q.push(format!("start={s}"));
        }
        if let Some(e) = end {
            q.push(format!("end={e}"));
        }
        if q.is_empty() {
            format!("sandboxes/{id}/metrics")
        } else {
            format!("sandboxes/{id}/metrics?{}", q.join("&"))
        }
    }

    /// `GET /sandboxes/{id}/metrics?start=&end=` (unix seconds).
    pub async fn metrics(
        &self,
        id: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<Vec<MetricPoint>> {
        self.t.get(&Self::metrics_path(id, start, end)).await
    }

    /// [`metrics`](Self::metrics) with the decoded answer as received in [`Page::raw`]
    /// (`has_more` is `false`: the route is not paged).
    pub async fn metrics_page(
        &self,
        id: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<Page<MetricPoint>> {
        let raw: Value = self.t.get(&Self::metrics_path(id, start, end)).await?;
        Page::from_value(raw, "metrics")
    }

    /// `PUT /sandboxes/{id}/grants/{user_id}`.
    pub async fn grant(&self, id: &str, user_id: &str, req: &GrantRequest) -> Result<Value> {
        self.t
            .send(
                reqwest::Method::PUT,
                &self.o.path(&format!("sandboxes/{id}/grants/{user_id}")),
                Some(self.o.body(req)?),
                Call::short(Retry::Idempotent, self.t.timeout),
            )
            .await
    }

    /// `GET /sandboxes/{id}/grants`.
    pub async fn grants(&self, id: &str) -> Result<Vec<Grant>> {
        self.t.get(&format!("sandboxes/{id}/grants")).await
    }

    /// `DELETE /sandboxes/{id}/grants/{user_id}`.
    pub async fn revoke(&self, id: &str, user_id: &str) -> Result<()> {
        let _: Value = self
            .t
            .delete(&format!("sandboxes/{id}/grants/{user_id}"))
            .await?;
        Ok(())
    }
}
