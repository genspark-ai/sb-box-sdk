//! Sandbox lifecycle operations (`client.sandboxes()`).

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::error::{Error, Result};
use crate::sandbox::Sandbox;
use crate::transport::{Call, Retry, Transport, BOOT_TIMEOUT};
use crate::types::{
    CreateSandboxRequest, DiskApply, Grant, GrantRequest, MetricPoint, MigrateTarget, Migration,
    ResourceUpdate, SandboxInfo, SandboxSummary,
};

/// `client.sandboxes()`.
#[derive(Debug, Clone)]
pub struct Sandboxes {
    pub(crate) t: Arc<Transport>,
    /// Request timeout of the boot calls, when overridden.
    pub(crate) boot: Option<Duration>,
}

#[derive(serde::Deserialize)]
struct SandboxList {
    #[serde(default)]
    sandboxes: Vec<SandboxSummary>,
}

const LONG: Duration = BOOT_TIMEOUT;

impl Sandboxes {
    pub(crate) fn new(t: Arc<Transport>) -> Self {
        Self { t, boot: None }
    }

    fn handle(&self, info: SandboxInfo) -> Sandbox {
        Sandbox::new(self.t.clone(), info, self.boot)
    }

    /// The request timeout of a boot call.
    fn boot_timeout(&self) -> Duration {
        self.boot.unwrap_or(LONG)
    }

    /// The same service with `timeout` as the request timeout of the calls that boot a
    /// sandbox — `create`, `resume`, `rollback`, `clone_sandbox`, `reset`, `migrate` — instead
    /// of the default 120 s. Handles it returns keep the override.
    ///
    /// ```no_run
    /// # async fn demo(client: sbbox::Client) -> sbbox::Result<()> {
    /// use std::time::Duration;
    /// let sb = client
    ///     .sandboxes()
    ///     .with_request_timeout(Duration::from_secs(300))
    ///     .create(&sbbox::CreateSandboxRequest::base())
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.boot = Some(timeout);
        self
    }

    /// `POST /sandboxes`. Use [`CreateSandboxRequest::base`] for the public base template.
    pub async fn create(&self, req: &CreateSandboxRequest) -> Result<Sandbox> {
        if req.template_name.is_none() && req.template_id.is_none() {
            return Err(Error::Config(
                "create needs template_name or template_id (CreateSandboxRequest::base())".into(),
            ));
        }
        let info: SandboxInfo = self
            .t
            .post("sandboxes", req, Retry::Never, self.boot_timeout())
            .await?;
        Ok(self.handle(info))
    }

    /// `GET /sandboxes?state=…`. `states` empty = all.
    pub async fn list(&self, states: &[&str]) -> Result<Vec<SandboxSummary>> {
        let path = if states.is_empty() {
            "sandboxes".to_owned()
        } else {
            format!("sandboxes?state={}", states.join(","))
        };
        let l: SandboxList = self.t.get(&path).await?;
        Ok(l.sandboxes)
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
        let prepared = self
            .t
            .execute(
                Call::short(Retry::Idempotent, LONG),
                reqwest::Method::POST,
                &format!("sandboxes/{id}/freeze"),
                |rb| rb.header(reqwest::header::CONTENT_LENGTH, "0"),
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
                    return Err(Error::Conflict {
                        body: Box::new(crate::error::ApiErrorBody {
                            status: 409,
                            message: format!("freeze ended in state {other}"),
                            ..Default::default()
                        }),
                    })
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

    /// `POST /sandboxes/{id}/resume` (`timeout` in seconds).
    pub async fn resume(&self, id: &str, timeout: Option<u64>) -> Result<SandboxInfo> {
        let body = match timeout {
            Some(t) => json!({ "timeout": t }),
            None => json!({}),
        };
        self.t
            .post(
                &format!("sandboxes/{id}/resume"),
                &body,
                Retry::Idempotent,
                self.boot_timeout(),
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
        let mut body = json!({ "version": version });
        if let Some(t) = timeout {
            body["timeout"] = json!(t);
        }
        self.t
            .post(
                &format!("sandboxes/{id}/rollback"),
                &body,
                Retry::Never,
                self.boot_timeout(),
            )
            .await
    }

    /// `POST /sandboxes/{id}/clone` — honours `Retry-After` on 503 while the clone starts.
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
            .json_with(
                reqwest::Method::POST,
                &format!("sandboxes/{id}/clone"),
                Some(&body),
                Call::short(Retry::HonourRetryAfter, self.boot_timeout()).deadline(LONG),
            )
            .await?;
        Ok(self.handle(info))
    }

    /// `POST /sandboxes/{id}/timeout` (`0` clears the deadline).
    pub async fn set_timeout(&self, id: &str, seconds: u64) -> Result<()> {
        let _: Value = self
            .t
            .post(
                &format!("sandboxes/{id}/timeout"),
                &json!({ "timeout": seconds }),
                Retry::Idempotent,
                self.t.timeout,
            )
            .await?;
        Ok(())
    }

    /// `POST /sandboxes/{id}/reset` — boots fresh from disk.
    pub async fn reset(&self, id: &str) -> Result<SandboxInfo> {
        self.t
            .json_with(
                reqwest::Method::POST,
                &format!("sandboxes/{id}/reset"),
                Some(&json!({})),
                Call::short(Retry::HonourRetryAfter, self.boot_timeout()).deadline(LONG),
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
        let mut body = json!({ "diskSizeGB": disk_size_gb });
        if let Some(a) = apply {
            body["apply"] = json!(a);
        }
        let raw: Value = self
            .t
            .json(
                reqwest::Method::PATCH,
                &format!("sandboxes/{id}/resources"),
                Some(&body),
                Retry::Never,
                LONG,
            )
            .await?;
        Ok(ResourceUpdate::from_value(raw))
    }

    /// `POST /sandboxes/{id}/migrate` — move the sandbox onto another template, keeping its
    /// disk. A cold boot, like `reset`: processes are killed and memory is discarded.
    /// [`Migration::changed`] lists what differed; an empty list means the target differed in
    /// nothing and nothing was restarted. Honours `Retry-After` on 503 (up to 120 s).
    pub async fn migrate(&self, id: &str, target: &MigrateTarget) -> Result<Migration> {
        let body = match target {
            MigrateTarget::TemplateId(t) if !t.is_empty() => json!({ "templateId": t }),
            MigrateTarget::TemplateName(t) if !t.is_empty() => json!({ "templateName": t }),
            _ => return Err(Error::Config("migrate needs a template id or name".into())),
        };
        let raw: Value = self
            .t
            .json_with(
                reqwest::Method::POST,
                &format!("sandboxes/{id}/migrate"),
                Some(&body),
                Call::short(Retry::HonourRetryAfter, self.boot_timeout()).deadline(LONG),
            )
            .await?;
        Ok(Migration::from_value(raw))
    }

    /// `GET /sandboxes/{id}/metrics?start=&end=` (unix seconds).
    pub async fn metrics(
        &self,
        id: &str,
        start: Option<i64>,
        end: Option<i64>,
    ) -> Result<Vec<MetricPoint>> {
        let mut q = Vec::new();
        if let Some(s) = start {
            q.push(format!("start={s}"));
        }
        if let Some(e) = end {
            q.push(format!("end={e}"));
        }
        let path = if q.is_empty() {
            format!("sandboxes/{id}/metrics")
        } else {
            format!("sandboxes/{id}/metrics?{}", q.join("&"))
        };
        self.t.get(&path).await
    }

    /// `PUT /sandboxes/{id}/grants/{user_id}`.
    pub async fn grant(&self, id: &str, user_id: &str, req: &GrantRequest) -> Result<Value> {
        self.t
            .json(
                reqwest::Method::PUT,
                &format!("sandboxes/{id}/grants/{user_id}"),
                Some(req),
                Retry::Idempotent,
                self.t.timeout,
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
