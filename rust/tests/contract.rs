//! Offline contract tests against a wiremock server implementing `API.md`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use sbbox::types::*;
use sbbox::{Client, Error, ExecEvent};
use serde_json::{json, Value};
use wiremock::matchers::{body_json, body_partial_json, header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const KEY: &str = "gsk-test.KEY_123";

async fn client(server: &MockServer) -> Client {
    Client::builder()
        .api_key(KEY)
        .base_url(format!("{}/v1", server.uri()))
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

fn record(id: &str, state: &str) -> Value {
    json!({
        "id": id, "templateId": "tpl-1", "state": state, "region": "westus2",
        "portUrl": format!("https://{{port}}-{id}.sandbox.example"), "domain": "sandbox.example",
        "createdAt": "2026-11-04T00:00:00Z", "cpuCount": 1, "memoryMB": 2048, "diskSizeGB": 20,
        "idleTimeout": 600, "versions": [{"version": 1, "frozenAt": "2026-11-04T01:00:00Z", "label": "v1"}],
        "metadata": {"cogenId": "u1", "k": "v"}, "unknownField": 7
    })
}

fn sse(body: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "text/event-stream")
        .set_body_raw(body.as_bytes().to_vec(), "text/event-stream")
}

/// Clears the SDK's environment variables for one test and restores the developer's
/// values afterwards, so the suite does not depend on (or disturb) the shell it runs in.
/// Tests touching the environment serialise on the mutex because `std::env` is process-wide.
struct EnvGuard {
    saved: Vec<(&'static str, Option<String>)>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl EnvGuard {
    const VARS: [&'static str; 5] = [
        "SBBOX_API_KEY",
        "GSK_API_KEY",
        "SBBOX_BASE_URL",
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
    ];

    fn clear() -> Self {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let lock = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = Self::VARS
            .iter()
            .map(|v| {
                let old = std::env::var(v).ok();
                std::env::remove_var(v);
                (*v, old)
            })
            .collect();
        Self { saved, _lock: lock }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (var, old) in self.saved.drain(..) {
            match old {
                Some(value) => std::env::set_var(var, value),
                None => std::env::remove_var(var),
            }
        }
    }
}

#[test]
fn key_resolution_and_config() {
    let _env = EnvGuard::clear();
    let e = Client::builder().build().unwrap_err();
    assert!(matches!(e, Error::Config(_)));
    assert!(e.to_string().contains("SBBOX_API_KEY") && e.to_string().contains("GSK_API_KEY"));

    std::env::set_var("GSK_API_KEY", "gsk-env");
    let c = Client::builder().build().unwrap();
    assert_eq!(c.base_url(), "https://www.genspark.ai/api/sb-box/v1");
    std::env::set_var("SBBOX_BASE_URL", "https://example.test/api/sb-box/v1/");
    let c = Client::builder().build().unwrap();
    assert_eq!(c.base_url(), "https://example.test/api/sb-box/v1");
    std::env::remove_var("SBBOX_BASE_URL");
    std::env::remove_var("GSK_API_KEY");

    let e = Client::builder()
        .api_key("k")
        .base_url("ftp://x")
        .build()
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)));
}

#[tokio::test]
async fn auth_header_user_agent_and_account_calls() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/regions"))
        .and(header("x-api-key", KEY))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"regions":["westus2"],"default":"westus2"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/limits"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "plan":"free","planRequired":false,
            "limits":{"maxConcurrentSandboxes":2,"maxCpu":2,"maxMemoryMB":4096,"maxDiskGB":20,"maxConcurrentBuilds":1},
            "usage":{"runningSandboxes":1,"buildingTemplates":0}})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/usage"))
        .and(query_param("days", "7"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "days":7,"from":"20261028","to":"20261104","rateCard":{"x":1},
            "direct":{"runSec":61,"cpuCoreSec":62,"memGBSec":123,"diskGBSec":1204,"credits":1.5},
            "daily":[{"day":"20261104","direct":{"run_sec":31,"cpu_core_sec":32,"mem_gb_sec":63,"disk_gb_sec":604,"credits":0.75}}]})))
        .mount(&server)
        .await;

    let c = Client::builder()
        .api_key(KEY)
        .base_url(format!("{}/v1/", server.uri()))
        .user_agent_suffix("myapp/2.0")
        .build()
        .unwrap();
    let r = c.regions().await.unwrap();
    assert_eq!(r.default.as_deref(), Some("westus2"));
    let l = c.limits().await.unwrap();
    assert_eq!(l.limits.max_memory_mb, Some(4096));
    assert_eq!(l.usage.running_sandboxes, Some(1));
    let u = c.usage(7).await.unwrap();
    // Account-level totals arrive camelCase, daily rows snake_case: every field of both.
    assert_eq!(u.direct.run_sec, 61.0);
    assert_eq!(u.direct.cpu_core_sec, 62.0);
    assert_eq!(u.direct.mem_gb_sec, 123.0);
    assert_eq!(u.direct.disk_gb_sec, 1204.0);
    assert_eq!(u.direct.credits, 1.5);
    let d = &u.daily[0].direct;
    assert_eq!(d.run_sec, 31.0);
    assert_eq!(d.cpu_core_sec, 32.0);
    assert_eq!(d.mem_gb_sec, 63.0);
    assert_eq!(d.disk_gb_sec, 604.0);
    assert_eq!(d.credits, 0.75);

    let req = &server.received_requests().await.unwrap()[0];
    let ua = req.headers.get("user-agent").unwrap().to_str().unwrap();
    assert!(
        ua.starts_with(concat!("sbbox-rust-sdk/", env!("CARGO_PKG_VERSION"))),
        "{ua}"
    );
    assert!(ua.ends_with("myapp/2.0"), "{ua}");
}

#[tokio::test]
async fn create_get_list_kill() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes"))
        .and(body_json(json!({"templateName":"base","timeout":300,"lifecycle":{"onTimeout":"kill"},"metadata":{"a":"b"}})))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes"))
        .and(query_param("state", "running,frozen"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"sandboxes":[
            {"id":"sbx-1","template_id":"tpl-1","state":"running","region":"westus2","portUrl":"x","domain":"d","cogen_id":"u","created_at":"t","updated_at":"t"}],"hasMore":false})))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"killed"})))
        .expect(1)
        .mount(&server)
        .await;

    let c = client(&server).await;
    let mut m = HashMap::new();
    m.insert("a".to_string(), "b".to_string());
    let req = CreateSandboxRequest::base()
        .timeout(300)
        .on_timeout(OnTimeout::Kill)
        .metadata(m);
    let mut sb = c.sandboxes().create(&req).await.unwrap();
    assert_eq!(sb.id(), "sbx-1");
    assert_eq!(
        sb.port_url(8080).unwrap(),
        "https://8080-sbx-1.sandbox.example"
    );
    assert_eq!(sb.info().versions[0].version, 1);
    assert_eq!(sb.info().extra["unknownField"], 7);
    sb.refresh().await.unwrap();

    let list = c.sandboxes().list(&["running", "frozen"]).await.unwrap();
    assert_eq!(list[0].template_id.as_deref(), Some("tpl-1"));
    sb.kill().await.unwrap();

    // Missing template → client-side config error, no request.
    let e = c
        .sandboxes()
        .create(&CreateSandboxRequest::default())
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)));
}

struct Seq {
    n: Arc<AtomicUsize>,
    responses: Vec<ResponseTemplate>,
}
impl Respond for Seq {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let i = self.n.fetch_add(1, Ordering::SeqCst);
        self.responses[i.min(self.responses.len() - 1)].clone()
    }
}

#[tokio::test]
async fn freeze_200_202_poll_and_resume() {
    let server = MockServer::start().await;
    // First freeze: 200 record. Second: 202 → poll (freezing, then frozen).
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/freeze"))
        .respond_with(Seq {
            n: Arc::new(AtomicUsize::new(0)),
            responses: vec![
                ResponseTemplate::new(200).set_body_json(record("sbx-1", "frozen")),
                ResponseTemplate::new(202)
                    .set_body_json(json!({"state":"freezing","status":"freezing"})),
            ],
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(Seq {
            n: Arc::new(AtomicUsize::new(0)),
            responses: vec![
                ResponseTemplate::new(200).set_body_json(record("sbx-1", "freezing")),
                ResponseTemplate::new(200).set_body_json(record("sbx-1", "frozen")),
            ],
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/resume"))
        .and(body_json(json!({"timeout": 120})))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let info = c.sandboxes().freeze("sbx-1", true).await.unwrap();
    assert_eq!(info.state, "frozen");
    let t = std::time::Instant::now();
    let info = c.sandboxes().freeze("sbx-1", true).await.unwrap();
    assert_eq!(info.state, "frozen");
    assert!(
        t.elapsed() >= Duration::from_secs(2),
        "polled with a 2 s interval"
    );
    assert_eq!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method == "GET")
            .count(),
        2
    );
    let info = c.sandboxes().resume("sbx-1", Some(120)).await.unwrap();
    assert_eq!(info.state, "running");
}

#[tokio::test]
async fn rollback_clone_retry_after_timeout_reset_metrics() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/rollback"))
        .and(body_json(json!({"version": 0})))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/clone"))
        .and(body_json(json!({"version": 2, "metadata": {"m": "1"}})))
        .respond_with(Seq {
            n: Arc::new(AtomicUsize::new(0)),
            responses: vec![
                ResponseTemplate::new(503)
                    .insert_header("retry-after", "0.2")
                    .set_body_json(json!({"detail":"clone still starting"})),
                ResponseTemplate::new(200).set_body_json(record("sbx-2", "running")),
            ],
        })
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/timeout"))
        .and(body_json(json!({"timeout": 0})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/reset"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/metrics"))
        .and(query_param("start", "1"))
        .and(query_param("end", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([
            {"timestamp":"t","timestampUnix":1,"cpuCount":1,"cpuUsedPct":12.5,"memUsed":1,"memTotal":2,"memCache":0,"diskUsed":3,"diskTotal":4}])))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await;
    assert!(sb.is_err()); // no GET mock for the record itself here; use the service API
    c.sandboxes().rollback("sbx-1", 0, None).await.unwrap();
    let mut m = HashMap::new();
    m.insert("m".to_string(), "1".to_string());
    let cl = c
        .sandboxes()
        .clone_sandbox("sbx-1", 2, Some(&m))
        .await
        .unwrap();
    assert_eq!(cl.id(), "sbx-2");
    c.sandboxes().set_timeout("sbx-1", 0).await.unwrap();
    assert_eq!(c.sandboxes().reset("sbx-1").await.unwrap().state, "running");
    let pts = c
        .sandboxes()
        .metrics("sbx-1", Some(1), Some(2))
        .await
        .unwrap();
    assert_eq!(pts[0].cpu_used_pct, Some(12.5));
}

#[tokio::test]
async fn exec_nonzero_exit_and_timeout() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/exec"))
        .and(body_json(
            json!({"command":["/bin/sh","-c","exit 3"],"timeout":60}),
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"stdout":"","stderr":"boom","exitCode":3})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/exec"))
        .and(body_json(json!({"command":["sleep","100"],"cwd":"/tmp","envVars":{"A":"1"},"user":"root","timeout":1})))
        .respond_with(ResponseTemplate::new(408).set_body_json(json!({"error":"command timed out after 1s","stage":"timeout","killed":true})))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let r = sb.exec("exit 3", &ExecOptions::default()).await.unwrap();
    assert_eq!(r.exit_code, 3);
    assert!(!r.success());
    let mut env = HashMap::new();
    env.insert("A".to_string(), "1".to_string());
    let opts = ExecOptions {
        cwd: Some("/tmp".into()),
        env: Some(env),
        user: Some("root".into()),
        timeout: Some(1),
    };
    let e = sb.exec(&["sleep", "100"], &opts).await.unwrap_err();
    match e {
        Error::CommandTimeout { killed, body } => {
            assert!(killed);
            assert_eq!(body.status, 408);
            assert!(body.message.contains("timed out"));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn exec_stream_and_background_commands() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/sse/exec"))
        .and(header("accept", "text/event-stream"))
        .respond_with(sse(
            "event: execId\ndata: {\"execId\":\"e1\"}\n\n: keep-alive\n\nid: 1\nevent: stdout\ndata: {\"data\":\"hello\\n\"}\n\nid: 2\nevent: stderr\ndata: {\"data\":\"warn\"}\n\nevent: exit\ndata: {\"exitCode\":0}\n\n",
        ))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/commands/start"))
        .and(body_json(json!({"command":["cat"]})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"execId":"bg1","pid":42})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/commands/bg1/input"))
        .and(body_json(json!({"data":"abc"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"written":3})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/commands/bg1/close"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/commands/bg1/wait"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"exitCode":0})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/commands"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"execId":"bg1","pid":42,"sandboxId":"sbx-1"}])),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/commands/kill"))
        .and(body_json(json!({"pid":42,"signal":9})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/commands/bg1/connect"))
        .respond_with(sse(
            "id: 1\nevent: stdout\ndata: {\"data\":\"abc\"}\n\nid: 2\nevent: stderr\ndata: {\"data\":\"warn\"}\n\nevent: gap\ndata: {\"error\":\"output gap — ring evicted unread bytes\"}\n\nevent: done\ndata: {\"status\":\"disconnected\"}\n\n",
        ))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let evs: Vec<ExecEvent> = sb
        .exec_stream("echo hello", &ExecOptions::default())
        .await
        .unwrap()
        .map(|e| e.unwrap())
        .collect()
        .await;
    assert_eq!(
        evs,
        vec![
            ExecEvent::Started {
                exec_id: "e1".into()
            },
            ExecEvent::Stdout("hello\n".into()),
            ExecEvent::Stderr("warn".into()),
            ExecEvent::Exit { exit_code: 0 },
        ]
    );

    let bg = sb
        .commands()
        .start(&["cat"], &ExecOptions::default())
        .await
        .unwrap();
    assert_eq!(bg.exec_id(), "bg1");
    assert_eq!(bg.input("abc").await.unwrap(), 3);
    bg.close().await.unwrap();
    let evs: Vec<_> = bg
        .connect()
        .await
        .unwrap()
        .map(|e| e.unwrap())
        .collect()
        .await;
    assert_eq!(
        evs,
        vec![
            ExecEvent::Stdout("abc".into()),
            ExecEvent::Stderr("warn".into()),
            ExecEvent::Gap {
                message: "output gap — ring evicted unread bytes".into()
            },
            ExecEvent::Done,
        ]
    );
    let seqs: Vec<_> = bg
        .connect_with_seq(0)
        .await
        .unwrap()
        .map(|e| e.unwrap().0)
        .collect()
        .await;
    assert_eq!(seqs, vec![Some(1), Some(2), None, None]);
    let n = bg.connect_from(2).await.unwrap().count().await;
    assert_eq!(
        n, 4,
        "mock ignores from_seq; the request must still succeed"
    );
    let reqs = server.received_requests().await.unwrap();
    assert!(
        reqs.iter()
            .any(|r| r.url.path().ends_with("/connect") && r.url.query() == Some("from_seq=2")),
        "connect_from(2) sends ?from_seq=2"
    );
    assert_eq!(bg.wait().await.unwrap(), 0);
    assert_eq!(sb.commands().list().await.unwrap()[0].pid, Some(42));
    bg.kill(None).await.unwrap();
}

#[tokio::test]
async fn run_code_results_and_errors() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/run-code"))
        .and(body_json(
            json!({"code":"1+1","language":"python","timeout":60}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "stdout":"","stderr":"","executionCount":1,"complete":true,"error":null,
            "results":[{"text":"2","isMainResult":true}]})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/run-code"))
        .and(body_json(json!({"code":"raise ValueError('x')","language":"python","timeout":10,"contextId":"ctx1","images":"omit"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "stdout":"","stderr":"","executionCount":2,"complete":true,
            "error":{"name":"ValueError","value":"x","traceback":"..."},"results":[]})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/run-code"))
        .and(body_partial_json(json!({"code":"nope"})))
        .respond_with(ResponseTemplate::new(409).set_body_json(
            json!({"detail":{"code":"sb_box_interpreter_unavailable","message":"no interpreter"}}),
        ))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let r = sb
        .run_code("1+1", &RunCodeOptions::default())
        .await
        .unwrap();
    assert_eq!(r.text(), Some("2"));
    assert!(r.error.is_none());
    let opts = RunCodeOptions {
        context_id: Some("ctx1".into()),
        timeout: Some(10),
        images: Some("omit".into()),
        ..Default::default()
    };
    let r = sb.run_code("raise ValueError('x')", &opts).await.unwrap();
    assert_eq!(r.error.unwrap().name.as_deref(), Some("ValueError"));
    let e = sb
        .run_code("nope", &RunCodeOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(e, Error::InterpreterUnavailable { .. }), "{e:?}");
}

#[tokio::test]
async fn files_bytes_round_trip_and_list() {
    let server = MockServer::start().await;
    let payload: Vec<u8> = (0..=255u8).collect();
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/files/stream"))
        .and(query_param("path", "/home/user/a b.bin"))
        .and(query_param("user", "root"))
        .and(header("content-type", "application/octet-stream"))
        .and(wiremock::matchers::body_bytes(payload.clone()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"written":256})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/files/stream"))
        .and(query_param("path", "/home/user/a b.bin"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(payload.clone()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/files/stream"))
        .and(query_param("path", "/missing"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({"detail":"file not found"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/files/list"))
        .and(query_param("path", "/home/user"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!([{"name":"a b.bin","path":"/home/user/a b.bin","isDir":false,"size":256}]),
        ))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    assert_eq!(
        sb.files()
            .write("/home/user/a b.bin", payload.clone(), Some("root"))
            .await
            .unwrap(),
        256
    );
    let back = sb.files().read("/home/user/a b.bin", None).await.unwrap();
    assert_eq!(&back[..], &payload[..]);
    let e = sb.files().read("/missing", None).await.unwrap_err();
    assert!(e.is_not_found());
    let l = sb.files().list("/home/user", None).await.unwrap();
    assert_eq!(l[0].size, Some(256));
    assert!(!l[0].is_dir);
}

#[tokio::test]
async fn pty_http_endpoints() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/pty"))
        .and(body_json(
            json!({"command":["/bin/bash"],"rows":24,"cols":80}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"execId":"p1","pid":7})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/pty/p1/input"))
        .and(wiremock::matchers::body_bytes(b"ls\n".to_vec()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/pty/p1/resize"))
        .and(body_json(json!({"rows":40,"cols":120})))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/pty/p1/connect"))
        .respond_with(sse("event: data\ndata: {\"data\":\"$ \"}\n\nevent: exit\ndata: {\"reason\":\"eof\",\"exitCode\":0}\n\n"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/pty/p1/kill"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"ok"})))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let p = sb.pty().open(&PtyOptions::default()).await.unwrap();
    assert_eq!(p.pid(), Some(7));
    p.input("ls\n").await.unwrap();
    p.resize(40, 120).await.unwrap();
    let evs: Vec<_> = p
        .connect()
        .await
        .unwrap()
        .map(|e| e.unwrap())
        .collect()
        .await;
    assert_eq!(
        evs,
        vec![
            ExecEvent::Data("$ ".into()),
            ExecEvent::Exit { exit_code: 0 }
        ]
    );
    p.kill().await.unwrap();
    assert!(sb.pty().ws_url().starts_with("ws://"));
    assert!(sb.pty().ws_url().ends_with("/v1/sandboxes/sbx-1/ws/pty"));
}

#[tokio::test]
async fn templates_build_wait_ready_and_grants() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/templates/build"))
        .and(body_json(
            json!({"name":"py","image":"python:3.12","cpuCount":2,"memoryMB":4096}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"templateId":"tpl-9","status":"building","region":"westus2","owner":"me"}),
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/templates/tpl-9"))
        .respond_with(Seq {
            n: Arc::new(AtomicUsize::new(0)),
            responses: vec![
                ResponseTemplate::new(200).set_body_json(json!({"id":"tpl-9","name":"py","namespace":"private","status":"building","is_owner":true,"can_create":false})),
                ResponseTemplate::new(200).set_body_json(json!({"id":"tpl-9","name":"py","namespace":"private","status":"ready","is_owner":true,"can_create":true,"cpuCount":2,"memoryMB":4096})),
            ],
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/templates/tpl-bad"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"id":"tpl-bad","status":"error","buildError":"image pull failed"}),
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/templates"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"templates":[{"id":"tpl-9","status":"ready"}]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/templates/shared"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!([{"id":"tpl-s","status":"ready","namespace":"public"}])),
        )
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/v1/templates/tpl-9/grants/user-2"))
        .and(body_json(json!({"perm":"write"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"template_id":"tpl-9","grantee_id":"user-2","permission":"write"}),
        ))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/templates/tpl-9/grants"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{"grantee_id":"user-2","permission":"write","granted_at":"t","expires_at":null}])))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/v1/templates/tpl-9/grants/user-2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"revoked"})))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/v1/templates/tpl-9"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"deleted"})))
        .mount(&server)
        .await;

    let c = client(&server).await;
    let t = c.templates();
    let req = TemplateBuildRequest {
        name: Some("py".into()),
        image: Some("python:3.12".into()),
        cpu_count: Some(2),
        memory_mb: Some(4096),
        ..Default::default()
    };
    let b = t.build(&req).await.unwrap();
    assert_eq!(b.template_id, "tpl-9");
    let ready = t
        .wait_ready(
            "tpl-9",
            Some(Duration::from_secs(10)),
            Some(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert_eq!(ready.status.as_deref(), Some("ready"));
    assert_eq!(ready.memory_mb, Some(4096));
    let e = t
        .wait_ready("tpl-bad", None, Some(Duration::from_millis(10)))
        .await
        .unwrap_err();
    match e {
        Error::TemplateBuild {
            template_id,
            build_error,
        } => {
            assert_eq!(template_id, "tpl-bad");
            assert_eq!(build_error, "image pull failed");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(t.list().await.unwrap().len(), 1);
    assert_eq!(
        t.shared().await.unwrap()[0].namespace.as_deref(),
        Some("public")
    );
    let g = GrantRequest {
        perm: Some("write".into()),
        ..Default::default()
    };
    t.grant("tpl-9", "user-2", &g).await.unwrap();
    assert_eq!(
        t.grants("tpl-9").await.unwrap()[0].permission.as_deref(),
        Some("write")
    );
    t.revoke("tpl-9", "user-2").await.unwrap();
    t.delete("tpl-9").await.unwrap();
    let e = t.build(&TemplateBuildRequest::default()).await.unwrap_err();
    assert!(matches!(e, Error::Config(_)));
}

#[tokio::test]
async fn error_mapping_table() {
    let server = MockServer::start().await;
    let cases: Vec<(u16, Value)> = vec![
        (400, json!({"detail":"bad"})),
        (401, json!({"detail":"invalid api key"})),
        (
            402,
            json!({"detail":{"code":"sb_box_insufficient_credits","balance":-1.5,"message":"no credits"}}),
        ),
        (
            403,
            json!({"detail":{"code":"sb_box_plan_required","plan":"plus","upgrade":"https://x","message":"upgrade"}}),
        ),
        (403, json!({"detail":"permission denied"})),
        (404, json!({"detail":"sandbox not found"})),
        (
            404,
            json!({"detail":{"code":"sb_box_region_retired","region":"eastus","message":"retired"}}),
        ),
        (
            409,
            json!({"detail":{"code":"sb_box_spec_limit","plan":"free","limit":{"cpu":2},"requested":{"cpu":4},"message":"too big"}}),
        ),
        (409, json!({"detail":"sandbox is freezing"})),
        (
            410,
            json!({"error":"disk lost","reason":"disk_lost","recovery":["rollback"],"resumable":false}),
        ),
        (
            422,
            json!({"status":-2,"message":"validation","errors":[{"loc":["body","timeout"],"msg":"bad"}]}),
        ),
        (428, json!({"reason":"memory_expired","recovery":["reset"]})),
        (499, json!({"detail":"client closed"})),
        (
            502,
            json!({"detail":{"code":"sb_box_interpreter_start_failed","message":"boom"}}),
        ),
        (500, json!({"detail":"internal"})),
    ];
    for (i, (status, body)) in cases.iter().enumerate() {
        Mock::given(method("GET"))
            .and(path(format!("/v1/sandboxes/case-{i}")))
            .respond_with(
                ResponseTemplate::new(*status)
                    .insert_header("x-request-id", "req-1")
                    .set_body_json(body.clone()),
            )
            .mount(&server)
            .await;
    }
    let c = Client::builder()
        .api_key(KEY)
        .base_url(format!("{}/v1", server.uri()))
        .retries(0)
        .build()
        .unwrap();
    let mut got = Vec::new();
    for i in 0..cases.len() {
        got.push(c.sandboxes().get(&format!("case-{i}")).await.unwrap_err());
    }
    assert!(matches!(got[0], Error::Validation { .. }));
    assert!(matches!(got[1], Error::Authentication { .. }));
    assert!(matches!(&got[2], Error::InsufficientCredits { balance: Some(b), .. } if *b == -1.5));
    assert!(
        matches!(&got[3], Error::PlanRequired { plan: Some(p), upgrade: Some(_), .. } if p == "plus")
    );
    assert!(matches!(got[4], Error::Forbidden { .. }));
    assert!(matches!(got[5], Error::NotFound { .. }) && got[5].is_not_found());
    assert!(
        matches!(&got[6], Error::RegionRetired { region: Some(r), .. } if r == "eastus")
            && got[6].is_not_found()
    );
    match &got[7] {
        Error::Limit { info, .. } => {
            assert_eq!(info.code, "sb_box_spec_limit");
            assert_eq!(info.plan.as_deref(), Some("free"));
            assert_eq!(info.limit, Some(json!({"cpu":2})));
            assert_eq!(info.requested, Some(json!({"cpu":4})));
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(got[8], Error::Conflict { .. }));
    assert!(
        matches!(&got[9], Error::DiskLost { recovery, .. } if recovery == &vec!["rollback".to_string()])
    );
    assert_eq!(got[9].code(), Some("disk_lost"));
    assert!(matches!(&got[10], Error::Validation { errors, .. } if errors.len() == 1));
    assert!(
        matches!(&got[11], Error::MemoryExpired { recovery, .. } if recovery == &vec!["reset".to_string()])
    );
    assert!(matches!(got[12], Error::ClientDisconnected { .. }));
    assert!(matches!(got[13], Error::InterpreterStartFailed { .. }));
    assert!(matches!(got[14], Error::Server { .. }));
    assert_eq!(got[14].status(), Some(500));
    assert_eq!(got[14].body().unwrap().request_id.as_deref(), Some("req-1"));
    assert!(got[3].to_string().contains("sb_box_plan_required"));
}

#[tokio::test]
async fn idempotent_retry_on_503_and_never_on_create() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(Seq {
            n: Arc::new(AtomicUsize::new(0)),
            responses: vec![
                ResponseTemplate::new(503).set_body_json(json!({"detail":"busy"})),
                ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")),
            ],
        })
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes"))
        .respond_with(ResponseTemplate::new(503).set_body_json(json!({"detail":"busy"})))
        .expect(1)
        .mount(&server)
        .await;
    let c = client(&server).await;
    assert_eq!(c.sandboxes().get("sbx-1").await.unwrap().state(), "running");
    let e = c
        .sandboxes()
        .create(&CreateSandboxRequest::base())
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Server { .. }));
    assert_eq!(e.status(), Some(503));
}

#[tokio::test]
async fn redacts_key_in_errors() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1"))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(json!({"detail": format!("key {KEY} rejected")})),
        )
        .mount(&server)
        .await;
    let c = client(&server).await;
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    let s = e.to_string();
    assert!(!s.contains(KEY), "{s}");
    assert!(s.contains("gsk-REDACTED"), "{s}");
    assert!(!e.body().unwrap().message.contains(KEY));
    // Transport errors are redacted too.
    let c = Client::builder()
        .api_key(KEY)
        .base_url(format!("http://127.0.0.1:1/{KEY}"))
        .retries(0)
        .build()
        .unwrap();
    let e = c.regions().await.unwrap_err();
    assert!(matches!(e, Error::Transport(_)));
    assert!(!e.to_string().contains(KEY), "{e}");
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_client_round_trip() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(MockServer::start());
    rt.block_on(async {
        Mock::given(method("POST"))
            .and(path("/v1/sandboxes"))
            .respond_with(ResponseTemplate::new(200).set_body_json(record("sbx-1", "running")))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/sandboxes/sbx-1/exec"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"stdout":"hi\n","stderr":"","exitCode":0})),
            )
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/v1/sandboxes/sbx-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"status":"killed"})))
            .mount(&server)
            .await;
    });
    let c = sbbox::blocking::Client::build(
        Client::builder()
            .api_key(KEY)
            .base_url(format!("{}/v1", server.uri())),
    )
    .unwrap();
    let sb = c.create_sandbox(&CreateSandboxRequest::base()).unwrap();
    assert_eq!(
        sb.exec("echo hi", &ExecOptions::default()).unwrap().stdout,
        "hi\n"
    );
    sb.kill().unwrap();
}

// ---------------------------------------------------------------------------------------
// 0.3: transport options, streaming files, grow_disk / migrate, callback exec, result-unknown
// ---------------------------------------------------------------------------------------

/// A small mock of the whole API for one sandbox (`sbx-1`), for tests that exercise many
/// routes at once. Mount more specific mocks with `.with_priority(1)` to override a route.
#[derive(Default)]
struct Api {
    migrate_calls: AtomicUsize,
}

impl Respond for Api {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let ok = |v: Value| ResponseTemplate::new(200).set_body_json(v);
        let full = req.url.path();
        if full == "/v1/sandboxes" && req.method == "POST" {
            return ok(record("sbx-1", "running"));
        }
        if full == "/v1/regions" {
            return ok(json!({"regions": ["westus2"], "default": "westus2"}));
        }
        let Some(rest) = full.strip_prefix("/v1/sandboxes/sbx-1") else {
            return ResponseTemplate::new(404).set_body_json(json!({"detail": "not found"}));
        };
        let file = req
            .url
            .query_pairs()
            .find(|(k, _)| k == "path")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();
        match (req.method.as_str(), rest) {
            ("GET", "") => ok(record("sbx-1", "running")),
            ("POST", "/resume" | "/rollback" | "/reset") => ok(record("sbx-1", "running")),
            ("POST", "/clone") => ok(record("sbx-2", "running")),
            ("POST", "/timeout") => ok(json!({"status": "ok"})),
            ("POST", "/exec") => ok(json!({"stdout": "hi\n", "stderr": "", "exitCode": 0})),
            ("POST", "/sse/exec") => sse(
                "event: execId\ndata: {\"execId\":\"e1\"}\n\nid: 1\nevent: stdout\ndata: {\"data\":\"hi\\n\"}\n\nid: 2\nevent: stderr\ndata: {\"data\":\"warn\"}\n\nevent: exit\ndata: {\"exitCode\":3}\n\n",
            ),
            ("POST", "/run-code") => ok(json!({
                "stdout": "", "stderr": "", "executionCount": 1, "complete": true, "error": null,
                "results": [{"text": "2", "isMainResult": true}]})),
            ("POST", "/files/stream") => ok(json!({"written": req.body.len()})),
            ("GET", "/files/stream") => match file.as_str() {
                "/big" => ResponseTemplate::new(200).set_body_bytes(b"0123456789".repeat(10)),
                "/missing" => {
                    ResponseTemplate::new(404).set_body_json(json!({"detail": "file not found"}))
                }
                _ => ResponseTemplate::new(200).set_body_bytes(b"x".to_vec()),
            },
            ("GET", "/files/list") => ok(json!([])),
            ("POST", "/commands/start") => ok(json!({"execId": "bg1", "pid": 42})),
            ("POST", "/commands/bg1/wait") => ok(json!({"exitCode": 7})),
            ("GET", "/commands/bg1/connect") => sse(
                "id: 1\nevent: stdout\ndata: {\"data\":\"bg\"}\n\nid: 2\nevent: stderr\ndata: {\"data\":\"warn\"}\n\nevent: done\ndata: {\"status\":\"disconnected\"}\n\n",
            ),
            ("POST", "/pty") => ok(json!({"execId": "p1", "pid": 7})),
            ("GET", "/pty/p1/connect") => {
                sse("event: data\ndata: {\"data\":\"$ \"}\n\nevent: exit\ndata: {\"exitCode\":0}\n\n")
            }
            ("PATCH", "/resources") => {
                let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
                let mut rec = record("sbx-1", "running");
                rec["diskSizeGB"] = body["diskSizeGB"].clone();
                if body["apply"] == "later" {
                    ok(json!({"sandbox": rec, "applied": {"diskSizeGB": "recorded"},
                              "pending": {"diskSizeGB": "next-resume"}}))
                } else {
                    ok(json!({"sandbox": rec, "applied": {"diskSizeGB": "host+guest"}, "pending": {}}))
                }
            }
            ("POST", "/migrate") => {
                // The first call finds the storage busy.
                if self.migrate_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    return ResponseTemplate::new(503)
                        .insert_header("retry-after", "0.1")
                        .set_body_json(json!({"detail": "storage busy"}));
                }
                let mut rec = record("sbx-1", "running");
                rec["templateId"] = json!("tpl-new");
                rec["cpuCount"] = json!(4);
                ok(json!({"sandbox": rec, "migration": {
                    "fromTemplateId": "tpl-1", "toTemplateId": "tpl-new",
                    "changed": ["guestImage", "cpuCount"]}}))
            }
            _ => ResponseTemplate::new(404).set_body_json(json!({"detail": "not found"})),
        }
    }
}

async fn api_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    server
}

fn builder(server: &MockServer) -> sbbox::ClientBuilder {
    Client::builder()
        .api_key(KEY)
        .base_url(format!("{}/v1", server.uri()))
        .timeout(Duration::from_secs(5))
}

/// The request path below the sandbox, e.g. `/exec`.
fn below(req: &Request) -> String {
    req.url
        .path()
        .rsplit_once("/sbx-1")
        .map(|(_, p)| p.to_owned())
        .unwrap_or_else(|| req.url.path().to_owned())
}

fn header_of(req: &Request, name: &str) -> Option<String> {
    req.headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

/// A scratch directory for one test, removed on drop.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("sbbox-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ---------- transport ----------

#[tokio::test]
async fn default_headers_ride_every_request() {
    let server = api_server().await;
    let c = builder(&server)
        .default_header("X-Trace", "t-1")
        .default_headers([("X-Team", "infra"), ("Accept", "application/x-custom")])
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    sb.exec("echo hi", &ExecOptions::default()).await.unwrap();
    let _ = sb
        .exec_stream("echo hi", &ExecOptions::default())
        .await
        .unwrap();
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 3);
    for r in &reqs {
        assert_eq!(header_of(r, "x-trace").as_deref(), Some("t-1"));
        assert_eq!(header_of(r, "x-team").as_deref(), Some("infra"));
        assert_eq!(header_of(r, "x-api-key").as_deref(), Some(KEY));
    }
    // A header the call sets itself wins over a default.
    assert_eq!(
        header_of(&reqs[1], "accept").as_deref(),
        Some("application/x-custom")
    );
    assert_eq!(reqs[2].headers.get_all("accept").iter().count(), 1);
    assert_eq!(
        header_of(&reqs[2], "accept").as_deref(),
        Some("text/event-stream")
    );
}

#[test]
fn default_headers_cannot_replace_sdk_headers() {
    for name in ["X-Api-Key", "user-agent"] {
        let e = Client::builder()
            .api_key(KEY)
            .default_header(name, "x")
            .build()
            .unwrap_err();
        assert!(
            matches!(&e, Error::Config(m) if m.contains("default_headers")),
            "{e:?}"
        );
    }
    let e = Client::builder()
        .api_key(KEY)
        .default_header("bad name", "x")
        .build()
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)));
}

#[tokio::test]
async fn request_hook_runs_on_every_request() {
    let server = api_server().await;
    let n = Arc::new(AtomicUsize::new(0));
    let seen = n.clone();
    let c = builder(&server)
        .request_hook(move |req| {
            let i = seen.fetch_add(1, Ordering::SeqCst) + 1;
            req.headers_mut()
                .insert("x-stamp", i.to_string().parse().unwrap());
            Ok(())
        })
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    sb.files().list("/tmp", None).await.unwrap();
    let stamps: Vec<_> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| header_of(r, "x-stamp").unwrap())
        .collect();
    assert_eq!(stamps, ["1", "2"]);

    // A hook that fails stops the call before anything is sent.
    let c = builder(&server)
        .request_hook(|_| Err(Error::Config("no credential".into())))
        .build()
        .unwrap();
    let e = c.regions().await.unwrap_err();
    assert!(
        matches!(&e, Error::Config(m) if m == "no credential"),
        "{e:?}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn long_running_calls_use_the_long_pool() {
    let server = api_server().await;
    let tagged = |tag: &'static str| {
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("x-pool", tag.parse().unwrap());
        reqwest::Client::builder()
            .default_headers(h)
            .build()
            .unwrap()
    };
    let c = builder(&server)
        .http_client(tagged("short"))
        .long_http_client(tagged("long"))
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let o = ExecOptions::default();
    sb.exec("echo hi", &o).await.unwrap();
    sb.exec_stream("echo hi", &o).await.unwrap().count().await;
    sb.exec_with("echo hi", &o, |_| {}, |_| {}).await.unwrap();
    sb.files().write("/tmp/a", "x", None).await.unwrap();
    sb.files().read("/tmp/a", None).await.unwrap();
    sb.files()
        .read_stream("/tmp/a", None)
        .await
        .unwrap()
        .count()
        .await;
    sb.run_code("1+1", &RunCodeOptions::default())
        .await
        .unwrap();
    let bg = sb.commands().start("sleep 1", &o).await.unwrap();
    bg.wait().await.unwrap();
    bg.connect().await.unwrap().count().await;
    let pty = sb.pty().open(&PtyOptions::default()).await.unwrap();
    pty.connect().await.unwrap().count().await;
    sb.set_timeout(60).await.unwrap();
    sb.files().list("/tmp", None).await.unwrap();

    let reqs = server.received_requests().await.unwrap();
    let paths = |pool: &str| {
        let mut p: Vec<String> = reqs
            .iter()
            .filter(|r| header_of(r, "x-pool").as_deref() == Some(pool))
            .map(below)
            .collect();
        p.sort();
        p.dedup();
        p
    };
    assert_eq!(
        paths("long"),
        [
            "/commands/bg1/connect",
            "/commands/bg1/wait",
            "/exec",
            "/files/stream",
            "/pty/p1/connect",
            "/run-code",
            "/sse/exec",
        ]
    );
    assert_eq!(
        paths("short"),
        ["", "/commands/start", "/files/list", "/pty", "/timeout"]
    );
    // One client for both when only `http_client` is given.
    let c = builder(&server)
        .http_client(tagged("only"))
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    sb.exec("echo hi", &o).await.unwrap();
    let reqs = server.received_requests().await.unwrap();
    let last2: Vec<_> = reqs[reqs.len() - 2..]
        .iter()
        .map(|r| header_of(r, "x-pool").unwrap())
        .collect();
    assert_eq!(last2, ["only", "only"]);
}

#[tokio::test]
async fn your_own_http_client_owns_pooling() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/regions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"regions": ["westus2"], "default": "westus2"}))
                .set_delay(Duration::from_millis(300)),
        )
        .mount(&server)
        .await;
    // More calls than the default budget (100), each held longer than the pool wait: with a
    // client of the caller's the SDK sets no bound, so none of them times out waiting.
    let c = builder(&server)
        .http_client(reqwest::Client::new())
        .pool_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let results = futures_util::future::join_all((0..130).map(|_| c.regions())).await;
    assert!(
        results.iter().all(|r| r.is_ok()),
        "{:?}",
        results.iter().find(|r| r.is_err())
    );
    // An explicit limit is still applied to it.
    let c = builder(&server)
        .http_client(reqwest::Client::new())
        .limits(sbbox::PoolLimits::new(1))
        .pool_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let results = futures_util::future::join_all((0..3).map(|_| c.regions())).await;
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::PoolTimeout(_))))
            .count(),
        2
    );
}

#[tokio::test]
async fn a_full_long_pool_times_out_while_short_calls_go_through() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/exec"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"stdout": "", "stderr": "", "exitCode": 0}))
                .set_delay(Duration::from_millis(700)),
        )
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server)
        .long_limits(sbbox::PoolLimits::new(2).max_idle_per_host(2))
        .pool_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let o = ExecOptions::default();
    let before = server.received_requests().await.unwrap().len();

    let long = futures_util::future::join_all((0..5).map(|_| sb.exec("sleep 1", &o)));
    let short = async {
        // While the long pool is full and its queue is timing out.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let t = std::time::Instant::now();
        sb.set_timeout(60).await.unwrap();
        c.regions().await.unwrap();
        t.elapsed()
    };
    let (results, short_took) = tokio::join!(long, short);
    assert!(short_took < Duration::from_millis(400), "{short_took:?}");
    let ok = results.iter().filter(|r| r.is_ok()).count();
    let timed_out: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!((ok, timed_out.len()), (2, 3), "{results:?}");
    for e in timed_out {
        assert!(
            matches!(e, Error::PoolTimeout(_)) && e.is_transport(),
            "{e:?}"
        );
        assert!(e.status().is_none());
    }
    // Nothing was sent for the calls that found no slot.
    let execs = server.received_requests().await.unwrap()[before..]
        .iter()
        .filter(|r| below(r) == "/exec")
        .count();
    assert_eq!(execs, 2);
    // The slots are free again.
    sb.exec("sleep 1", &o).await.unwrap();
}

#[tokio::test]
async fn pool_timeout_is_not_retried_and_a_stream_holds_its_slot() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/regions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"regions": [], "default": null}))
                .set_delay(Duration::from_millis(400)),
        )
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server)
        .limits(sbbox::PoolLimits::new(1))
        .long_limits(sbbox::PoolLimits::new(1))
        .pool_timeout(Duration::from_millis(80))
        .build()
        .unwrap();
    // A GET is retried on other transport errors; a pool timeout fails at once.
    let slow = c.regions();
    let fast = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let t = std::time::Instant::now();
        let e = c.limits().await.unwrap_err();
        (e, t.elapsed())
    };
    let (slow, (e, took)) = tokio::join!(slow, fast);
    slow.unwrap();
    assert!(matches!(e, Error::PoolTimeout(_)), "{e:?}");
    assert!(took < Duration::from_millis(300), "{took:?}");
    assert!(!server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .any(|r| r.url.path() == "/v1/limits"));

    // An open stream keeps its slot until it is finished or dropped.
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let o = ExecOptions::default();
    let stream = sb.exec_stream("tail -f log", &o).await.unwrap();
    let e = sb.exec("echo hi", &o).await.unwrap_err();
    assert!(matches!(e, Error::PoolTimeout(_)), "{e:?}");
    drop(stream);
    sb.exec("echo hi", &o).await.unwrap();
    let mut stream = sb.files().read_stream("/big", None).await.unwrap();
    assert!(matches!(
        sb.files().read("/big", None).await.unwrap_err(),
        Error::PoolTimeout(_)
    ));
    while stream.next().await.is_some() {}
    drop(stream);
    sb.files().read("/big", None).await.unwrap();

    let e = builder(&server)
        .limits(sbbox::PoolLimits::new(0))
        .build()
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)));
}

#[tokio::test]
async fn boot_calls_take_a_request_timeout() {
    let server = MockServer::start().await;
    for route in ["", "/sbx-1/resume", "/sbx-1/rollback", "/sbx-1/reset"] {
        Mock::given(method("POST"))
            .and(path(format!("/v1/sandboxes{route}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(record("sbx-1", "running"))
                    .set_delay(Duration::from_millis(300)),
            )
            .with_priority(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/clone"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(record("sbx-2", "running"))
                .set_delay(Duration::from_millis(300)),
        )
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/migrate"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"sandbox": record("sbx-1", "running"),
                    "migration": {"fromTemplateId": "a", "toTemplateId": "b", "changed": []}}))
                .set_delay(Duration::from_millis(300)),
        )
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server).retries(0).build().unwrap();
    let short = Duration::from_millis(60);
    let target = MigrateTarget::id("tpl-new");
    let req = CreateSandboxRequest::base();

    // Shorter than the server takes: every boot call gives up on its own deadline.
    let svc = c.sandboxes().with_request_timeout(short);
    let mut sb = c
        .sandboxes()
        .get("sbx-1")
        .await
        .unwrap()
        .with_request_timeout(short);
    let errors = vec![
        svc.create(&req).await.err(),
        svc.resume("sbx-1", None).await.err(),
        svc.rollback("sbx-1", 0, None).await.err(),
        svc.clone_sandbox("sbx-1", 0, None).await.err(),
        svc.reset("sbx-1").await.err(),
        svc.migrate("sbx-1", &target).await.err(),
        sb.resume(None).await.err(),
        sb.rollback(0, None).await.err(),
        sb.clone_sandbox(0, None).await.err(),
        sb.reset().await.err(),
        sb.migrate(&target).await.err(),
    ];
    for (i, e) in errors.iter().enumerate() {
        assert!(matches!(e, Some(Error::Transport(_))), "call {i}: {e:?}");
    }
    // Other calls keep the client's timeout.
    sb.set_timeout(60).await.unwrap();

    // The default (120 s) waits the server out.
    let svc = c.sandboxes();
    let mut sb = svc.create(&req).await.unwrap();
    sb.resume(None).await.unwrap();
    sb.rollback(0, None).await.unwrap();
    sb.clone_sandbox(0, None).await.unwrap();
    sb.reset().await.unwrap();
    sb.migrate(&target).await.unwrap();
}

// ---------- result unknown ----------

/// What the raw server below does with a request that is not a `GET`.
#[derive(Clone, Copy, PartialEq)]
enum Cut {
    /// Read the request, then close the connection without answering.
    BeforeResponse,
    /// Start an event stream, send one `stdout` event, then close without ending the body.
    MidStream,
    /// Stop listening after the first `GET`: later connections are refused.
    Refuse,
}

/// A raw HTTP/1.1 server that answers `GET` with the sandbox record and breaks every other
/// request the way `cut` says. Returns its base URL.
async fn cutting_server(cut: Cut) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut listener = Some(listener);
        while let Some(l) = &listener {
            let Ok((mut sock, _)) = l.accept().await else {
                break;
            };
            if cut == Cut::Refuse {
                listener = None;
            }
            tokio::spawn(async move {
                // Read the head and whatever body the headers announce.
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    match sock.read(&mut chunk).await {
                        Ok(n) if n > 0 => buf.extend_from_slice(&chunk[..n]),
                        _ => return,
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
                let want = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while buf.len() < head_end + want {
                    match sock.read(&mut chunk).await {
                        Ok(n) if n > 0 => buf.extend_from_slice(&chunk[..n]),
                        _ => return,
                    }
                }
                if head.starts_with("get ") {
                    let body = record("sbx-1", "running").to_string();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                } else if cut == Cut::MidStream {
                    let event = "event: stdout\ndata: {\"data\":\"a\"}\n\n";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n{event}\r\n",
                        event.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                }
                // Dropping the socket closes the connection.
            });
        }
    });
    base
}

async fn cut_sandbox(cut: Cut) -> sbbox::Sandbox {
    Client::builder()
        .api_key(KEY)
        .base_url(cutting_server(cut).await)
        .retries(0)
        .build()
        .unwrap()
        .sandboxes()
        .get("sbx-1")
        .await
        .unwrap()
}

#[tokio::test]
async fn a_connection_lost_after_sending_is_result_unknown() {
    let sb = cut_sandbox(Cut::BeforeResponse).await;
    let o = ExecOptions::default();
    let errors = [
        sb.exec("make install", &o).await.unwrap_err(),
        sb.run_code("x = 1", &RunCodeOptions::default())
            .await
            .unwrap_err(),
        sb.exec_stream("make install", &o).await.err().unwrap(),
        sb.exec_with("make install", &o, |_| {}, |_| {})
            .await
            .unwrap_err(),
    ];
    for (i, e) in errors.iter().enumerate() {
        assert!(matches!(e, Error::ResultUnknown(_)), "call {i}: {e:?}");
        assert!(e.is_transport() && e.status().is_none());
        assert!(!e.to_string().contains(KEY));
    }
    // Calls without that contract keep the plain transport error.
    for e in [
        sb.set_timeout(60).await.unwrap_err(),
        sb.files().write("/a", "x", None).await.unwrap_err(),
        sb.commands().start("job", &o).await.err().unwrap(),
    ] {
        assert!(matches!(e, Error::Transport(_)), "{e:?}");
    }
}

#[tokio::test]
async fn a_stream_cut_before_its_exit_is_result_unknown() {
    let sb = cut_sandbox(Cut::MidStream).await;
    let o = ExecOptions::default();
    let items: Vec<_> = sb
        .exec_stream("make install", &o)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(&items[0], Ok(ExecEvent::Stdout(d)) if d == "a"));
    assert!(
        matches!(items.last(), Some(Err(Error::ResultUnknown(_)))),
        "{items:?}"
    );
    let mut seen = String::new();
    let e = sb
        .exec_with("make install", &o, |d| seen.push_str(d), |_| {})
        .await
        .unwrap_err();
    assert!(matches!(e, Error::ResultUnknown(_)), "{e:?}");
    assert_eq!(seen, "a");
}

#[tokio::test]
async fn a_connection_never_made_is_a_plain_transport_error() {
    let sb = cut_sandbox(Cut::Refuse).await;
    let o = ExecOptions::default();
    for e in [
        sb.exec("make install", &o).await.unwrap_err(),
        sb.run_code("x = 1", &RunCodeOptions::default())
            .await
            .unwrap_err(),
        sb.exec_with("make install", &o, |_| {}, |_| {})
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(e, Error::Transport(_)), "{e:?}");
    }
}

// ---------- files ----------

#[tokio::test]
async fn write_streams_a_file_with_its_length() {
    let server = api_server().await;
    let tmp = Scratch::new("upload");
    let src = tmp.path("big.bin");
    let data = b"ab".repeat(1_500_000);
    std::fs::write(&src, &data).unwrap();
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();

    assert_eq!(
        sb.files()
            .upload("/data/big.bin", &src, Some("root"))
            .await
            .unwrap(),
        3_000_000
    );
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(
        header_of(last, "content-length").as_deref(),
        Some("3000000")
    );
    assert_eq!(
        header_of(last, "content-type").as_deref(),
        Some("application/octet-stream")
    );
    assert!(last.headers.get("transfer-encoding").is_none());
    assert_eq!(last.url.query(), Some("path=%2Fdata%2Fbig.bin&user=root"));
    assert!(last.body == data);

    // An open file with its size, and without (chunked, nothing to compare).
    let f = tokio::fs::File::open(&src).await.unwrap();
    let n = f.metadata().await.unwrap().len();
    assert_eq!(
        sb.files()
            .write_stream("/data/big.bin", f, Some(n), None)
            .await
            .unwrap(),
        3_000_000
    );
    let f = tokio::fs::File::open(&src).await.unwrap();
    assert_eq!(
        sb.files()
            .write_stream("/data/big.bin", f, None, None)
            .await
            .unwrap(),
        3_000_000
    );
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(
        header_of(last, "transfer-encoding").as_deref(),
        Some("chunked")
    );
    assert!(last.headers.get("content-length").is_none());
    assert!(last.body == data);

    let e = sb
        .files()
        .upload("/x", tmp.path("absent"), None)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
}

fn chunks(parts: &[&'static str]) -> reqwest::Body {
    let items: Vec<Result<bytes::Bytes, std::io::Error>> = parts
        .iter()
        .map(|p| Ok(bytes::Bytes::from_static(p.as_bytes())))
        .collect();
    reqwest::Body::wrap_stream(futures_util::stream::iter(items))
}

#[tokio::test]
async fn write_streams_chunks() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let files = sb.files();
    assert_eq!(
        files
            .write_stream("/a", chunks(&["he", "llo"]), None, None)
            .await
            .unwrap(),
        5
    );
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(
        header_of(last, "transfer-encoding").as_deref(),
        Some("chunked")
    );
    assert_eq!(last.body, b"hello");
    assert_eq!(
        files
            .write_stream("/b", chunks(&["he", "llo"]), Some(5), None)
            .await
            .unwrap(),
        5
    );
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(header_of(last, "content-length").as_deref(), Some("5"));
    assert!(last.headers.get("transfer-encoding").is_none());
    assert_eq!(last.body, b"hello");
    // In-memory bodies go through the same call.
    assert_eq!(
        files.write_stream("/c", "xyz", None, None).await.unwrap(),
        3
    );
}

#[tokio::test]
async fn write_checks_what_the_sandbox_stored() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/sandboxes/sbx-1/files/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"written": 2})))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let files = sb.files();
    let e = files.write("/a", "hello", None).await.unwrap_err();
    match &e {
        Error::IncompleteWrite {
            path,
            expected,
            written,
        } => assert_eq!((path.as_str(), *expected, *written), ("/a", 5, 2)),
        other => panic!("{other:?}"),
    }
    assert!(!e.is_transport() && e.status().is_none());
    assert!(e.to_string().contains("sent 5 bytes"), "{e}");
    assert!(matches!(
        files.write_text("/a", "hello", None).await.unwrap_err(),
        Error::IncompleteWrite { .. }
    ));
    assert!(matches!(
        files
            .write_stream("/a", chunks(&["hello"]), Some(5), None)
            .await
            .unwrap_err(),
        Error::IncompleteWrite { .. }
    ));
    // Length unknown: nothing to compare.
    assert_eq!(
        files
            .write_stream("/a", chunks(&["hello"]), None, None)
            .await
            .unwrap(),
        2
    );
    // A size that contradicts in-memory data is refused before anything is sent.
    let e = files
        .write_stream("/a", "hello", Some(4), None)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::Config(m) if m.contains("size=4")),
        "{e:?}"
    );
}

#[tokio::test]
async fn write_many() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let written = sb
        .files()
        .write_many([("/a", "x"), ("/b", "yz"), ("/c", "123")], None, None)
        .await
        .unwrap();
    assert_eq!(written, [1, 2, 3]);
    let many: Vec<(String, Vec<u8>)> = (0..9).map(|i| (format!("/f{i}"), vec![b'z'; i])).collect();
    let written = sb
        .files()
        .write_many(many, Some("root"), Some(2))
        .await
        .unwrap();
    assert_eq!(written, (0..9).collect::<Vec<u64>>());
    let reqs = server.received_requests().await.unwrap();
    let stored: HashMap<String, usize> = reqs
        .iter()
        .filter(|r| below(r) == "/files/stream")
        .map(|r| {
            let p = r.url.query_pairs().find(|(k, _)| k == "path").unwrap().1;
            (p.into_owned(), r.body.len())
        })
        .collect();
    assert_eq!(stored.len(), 12);
    assert_eq!((stored["/b"], stored["/c"], stored["/f8"]), (2, 3, 8));
    assert!(reqs
        .last()
        .unwrap()
        .url
        .query()
        .unwrap()
        .contains("user=root"));
    let none: Vec<(String, Vec<u8>)> = vec![];
    assert!(sb
        .files()
        .write_many(none, None, Some(0))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn read_stream_and_download() {
    let server = api_server().await;
    let tmp = Scratch::new("download");
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let want = b"0123456789".repeat(10);
    let mut got = Vec::new();
    let mut s = sb.files().read_stream("/big", None).await.unwrap();
    while let Some(chunk) = s.next().await {
        got.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(got, want);
    let out = tmp.path("out.bin");
    assert_eq!(sb.files().download("/big", &out, None).await.unwrap(), 100);
    assert_eq!(std::fs::read(&out).unwrap(), want);
    // Refused by the sandbox: an error, and no local file.
    let e = sb
        .files()
        .read_stream("/missing", None)
        .await
        .err()
        .unwrap();
    assert!(e.is_not_found());
    let absent = tmp.path("absent.bin");
    let e = sb
        .files()
        .download("/missing", &absent, None)
        .await
        .unwrap_err();
    assert!(e.is_not_found() && !absent.exists());
    let e = sb
        .files()
        .download("/big", tmp.path("no/such/dir/out"), None)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Io(_)), "{e:?}");
}

// ---------- resources / migrate / create ----------

#[tokio::test]
async fn grow_disk() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let mut sb = c.sandboxes().get("sbx-1").await.unwrap();
    assert_eq!(sb.info().disk_size_gb, Some(20));
    let r = sb.grow_disk(40, None).await.unwrap();
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(last.method.as_str(), "PATCH");
    assert_eq!(below(last), "/resources");
    assert_eq!(
        serde_json::from_slice::<Value>(&last.body).unwrap(),
        json!({"diskSizeGB": 40})
    );
    assert!(r.done());
    assert_eq!(r.applied["diskSizeGB"], "host+guest");
    assert_eq!(r.sandbox.as_ref().unwrap().disk_size_gb, Some(40));
    assert_eq!(r.raw["applied"]["diskSizeGB"], "host+guest");
    assert_eq!(sb.info().disk_size_gb, Some(40));

    let r = c
        .sandboxes()
        .grow_disk("sbx-1", 60, Some(DiskApply::Later))
        .await
        .unwrap();
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reqs.last().unwrap().body).unwrap(),
        json!({"diskSizeGB": 60, "apply": "later"})
    );
    assert!(!r.done());
    assert_eq!(r.pending["diskSizeGB"], "next-resume");
    sb.grow_disk(80, Some(DiskApply::Now)).await.unwrap();
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reqs.last().unwrap().body).unwrap(),
        json!({"diskSizeGB": 80, "apply": "now"})
    );
}

#[tokio::test]
async fn grow_disk_errors_are_not_retried() {
    let server = MockServer::start().await;
    Mock::given(method("PATCH"))
        .and(path("/v1/sandboxes/sbx-1/resources"))
        .respond_with(ResponseTemplate::new(409).set_body_json(
            json!({"detail": {"code": "sb_box_spec_limit", "plan": "free", "limit": 20, "requested": 40}}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let c = builder(&server).build().unwrap();
    let e = c
        .sandboxes()
        .grow_disk("sbx-1", 40, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::Limit { info, .. } if info.code == "sb_box_spec_limit"),
        "{e:?}"
    );
}

#[tokio::test]
async fn migrate_waits_out_retry_after() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let mut sb = c.sandboxes().get("sbx-1").await.unwrap();
    let m = sb.migrate(&MigrateTarget::id("tpl-new")).await.unwrap();
    let reqs = server.received_requests().await.unwrap();
    let calls: Vec<_> = reqs.iter().filter(|r| below(r) == "/migrate").collect();
    assert_eq!(calls.len(), 2, "503 + Retry-After, then the answer");
    assert_eq!(
        serde_json::from_slice::<Value>(&calls[1].body).unwrap(),
        json!({"templateId": "tpl-new"})
    );
    assert_eq!(m.from_template_id.as_deref(), Some("tpl-1"));
    assert_eq!(m.to_template_id.as_deref(), Some("tpl-new"));
    assert_eq!(m.changed, ["guestImage", "cpuCount"]);
    assert_eq!(m.raw["migration"]["toTemplateId"], "tpl-new");
    assert_eq!(sb.info().template_id.as_deref(), Some("tpl-new"));
    assert_eq!(sb.info().cpu_count, Some(4));

    let m = c
        .sandboxes()
        .migrate("sbx-1", &MigrateTarget::name("bigger"))
        .await
        .unwrap();
    assert_eq!(m.sandbox.unwrap().template_id.as_deref(), Some("tpl-new"));
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reqs.last().unwrap().body).unwrap(),
        json!({"templateName": "bigger"})
    );
    let n = reqs.len();
    for bad in [MigrateTarget::id(""), MigrateTarget::name("")] {
        assert!(matches!(
            sb.migrate(&bad).await.unwrap_err(),
            Error::Config(_)
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), n);
}

#[tokio::test]
async fn create_sends_region() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let body = |reqs: &[Request]| serde_json::from_slice::<Value>(&reqs.last().unwrap().body);
    c.sandboxes()
        .create(&CreateSandboxRequest::template("mine").region("westus2"))
        .await
        .unwrap();
    assert_eq!(
        body(&server.received_requests().await.unwrap()).unwrap(),
        json!({"templateName": "mine", "region": "westus2"})
    );
    c.sandboxes()
        .create(&CreateSandboxRequest::base())
        .await
        .unwrap();
    assert_eq!(
        body(&server.received_requests().await.unwrap()).unwrap(),
        json!({"templateName": "base"})
    );
}

// ---------- commands ----------

#[tokio::test]
async fn exec_with_callbacks_streams_and_returns_the_result() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let r = sb
        .exec_with(
            &["sh", "-c", "x"],
            &ExecOptions::default(),
            |d| out.push(d.to_owned()),
            |d| err.push(d.to_owned()),
        )
        .await
        .unwrap();
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(below(last), "/sse/exec");
    assert_eq!(
        serde_json::from_slice::<Value>(&last.body).unwrap(),
        json!({"command": ["sh", "-c", "x"], "timeout": 60})
    );
    assert_eq!(
        (r.stdout.as_str(), r.stderr.as_str(), r.exit_code),
        ("hi\n", "warn", 3)
    );
    assert!(!r.success());
    assert_eq!(
        (out, err),
        (vec!["hi\n".to_owned()], vec!["warn".to_owned()])
    );
}

#[tokio::test]
async fn exec_with_callbacks_maps_stream_errors() {
    let server = MockServer::start().await;
    let cases = [
        (
            "slow",
            "event: stdout\ndata: {\"data\":\"a\"}\n\nevent: error\ndata: {\"error\":\"timed out\",\"stage\":\"timeout\"}\n\n",
        ),
        (
            "gone",
            "event: error\ndata: {\"error\":\"agent gone gsk-secret.1\",\"stage\":\"exec\"}\n\n",
        ),
        ("cut", "event: stdout\ndata: {\"data\":\"a\"}\n\n"),
    ];
    for (cmd, body) in cases {
        Mock::given(method("POST"))
            .and(path("/v1/sandboxes/sbx-1/sse/exec"))
            .and(body_partial_json(
                json!({"command": ["/bin/sh", "-c", cmd]}),
            ))
            .respond_with(sse(body))
            .with_priority(1)
            .mount(&server)
            .await;
    }
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let o = ExecOptions::default();

    let mut seen = String::new();
    let e = sb
        .exec_with("slow", &o, |d| seen.push_str(d), |_| {})
        .await
        .unwrap_err();
    match &e {
        Error::CommandTimeout { body, .. } => {
            assert_eq!(body.status, 408);
            assert_eq!(body.message, "timed out");
            assert_eq!(body.detail["stage"], "timeout");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(seen, "a");

    let e = sb.exec_with("gone", &o, |_| {}, |_| {}).await.unwrap_err();
    match &e {
        Error::Command { message, stage } => {
            assert_eq!(message, "agent gone gsk-REDACTED");
            assert_eq!(stage.as_deref(), Some("exec"));
        }
        other => panic!("{other:?}"),
    }
    assert!(e.to_string().contains("agent gone") && !e.is_transport());

    let e = sb.exec_with("cut", &o, |_| {}, |_| {}).await.unwrap_err();
    assert!(
        matches!(&e, Error::ResultUnknown(m) if m.contains("exit status")),
        "{e:?}"
    );
}

#[tokio::test]
async fn background_result_collects_output_and_exit_code() {
    let server = api_server().await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let bg = sb
        .commands()
        .start("job", &ExecOptions::default())
        .await
        .unwrap();
    assert_eq!((bg.stdout(), bg.stderr()), (String::new(), String::new()));
    let mut seen = Vec::new();
    let r = bg
        .result(|d| seen.push(d.to_owned()), |_| {})
        .await
        .unwrap();
    assert_eq!(
        (r.stdout.as_str(), r.stderr.as_str(), r.exit_code),
        ("bg", "warn", 7)
    );
    assert_eq!(seen, ["bg"]);
    assert_eq!((bg.stdout(), bg.stderr()), ("bg".into(), "warn".into()));
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(below(reqs.last().unwrap()), "/commands/bg1/wait");

    // What `connect` sees lands on the handle too (clones share it).
    let other = sb
        .commands()
        .start("job", &ExecOptions::default())
        .await
        .unwrap();
    let twin = other.clone();
    other.connect().await.unwrap().count().await;
    assert_eq!((twin.stdout(), twin.stderr()), ("bg".into(), "warn".into()));
}

#[tokio::test]
async fn background_result_of_a_reaped_command_still_asks_for_the_exit_code() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/sandboxes/sbx-1/commands/bg1/connect"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({"detail": "not found"})))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(wiremock::matchers::any())
        .respond_with(Api::default())
        .mount(&server)
        .await;
    let c = builder(&server).build().unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let bg = sb
        .commands()
        .start("job", &ExecOptions::default())
        .await
        .unwrap();
    let r = bg.result(|_| {}, |_| {}).await.unwrap();
    assert_eq!((r.stdout.as_str(), r.exit_code), ("", 7));
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_v03_surface() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(api_server());
    let tmp = Scratch::new("blocking");
    let c = sbbox::blocking::Client::build(builder(&server).default_header("X-Trace", "t"))
        .unwrap()
        .with_request_timeout(Duration::from_secs(30));
    let mut sb = c
        .create_sandbox(&CreateSandboxRequest::base().region("westus2"))
        .unwrap();
    let o = ExecOptions::default();

    let mut out = String::new();
    let r = sb.exec_with("x", &o, |d| out.push_str(d), |_| {}).unwrap();
    assert_eq!(
        (r.stdout.as_str(), r.exit_code, out.as_str()),
        ("hi\n", 3, "hi\n")
    );
    let r = sb.exec_argv_with(&["x"], &o, |_| {}, |_| {}).unwrap();
    assert_eq!(r.stderr, "warn");

    assert!(sb.grow_disk(40, None).unwrap().done());
    assert_eq!(sb.info().disk_size_gb, Some(40));
    assert!(!c
        .grow_sandbox_disk("sbx-1", 60, Some(DiskApply::Later))
        .unwrap()
        .done());
    let m = sb.migrate(&MigrateTarget::id("tpl-new")).unwrap();
    assert_eq!(m.to_template_id.as_deref(), Some("tpl-new"));
    assert_eq!(sb.info().template_id.as_deref(), Some("tpl-new"));
    c.migrate_sandbox("sbx-1", &MigrateTarget::name("bigger"))
        .unwrap();

    let src = tmp.path("src.bin");
    std::fs::write(&src, b"hello").unwrap();
    assert_eq!(sb.upload_file("/data/src.bin", &src).unwrap(), 5);
    let dest = tmp.path("out.bin");
    assert_eq!(sb.download_file("/big", &dest).unwrap(), 100);
    assert_eq!(std::fs::read(&dest).unwrap().len(), 100);
    let mut got = Vec::new();
    let n = sb
        .read_file_stream("/big", |chunk| got.extend_from_slice(&chunk))
        .unwrap();
    assert_eq!((n, got.len()), (100, 100));
    assert_eq!(
        sb.write_files([("/a", "x"), ("/b", "yz")], None).unwrap(),
        [1, 2]
    );

    let reqs = rt.block_on(server.received_requests()).unwrap();
    assert!(reqs
        .iter()
        .all(|r| header_of(r, "x-trace").as_deref() == Some("t")));
    assert_eq!(
        serde_json::from_slice::<Value>(&reqs[0].body).unwrap()["region"],
        "westus2"
    );
}

// ---------------------------------------------------------------------------------------
// Keyless access (OIDC): a token is exchanged for a short-lived key.
// ---------------------------------------------------------------------------------------

/// What the mock of the API and of its exchange endpoint has seen and may do.
struct KeylessState {
    /// Tokens the exchange accepts.
    accepted: Vec<&'static str>,
    /// Keys issued so far (`gsk-key-1`, `gsk-key-2`, …).
    issued: Vec<String>,
    revoked: Vec<String>,
    expires_in: Value,
    /// Status of the exchange endpoint when it is not 201.
    status: u16,
    /// `Authorization` of every exchange, in order.
    exchanges: Vec<String>,
    /// Path of every exchange.
    exchange_paths: Vec<String>,
    /// `X-Api-Key` of every API request, in order.
    calls: Vec<String>,
}

#[derive(Clone)]
struct Keyless(Arc<std::sync::Mutex<KeylessState>>);

impl Keyless {
    fn new() -> Self {
        Self(Arc::new(std::sync::Mutex::new(KeylessState {
            accepted: vec!["tok-1", "tok-2", "tok-3"],
            issued: Vec::new(),
            revoked: Vec::new(),
            expires_in: json!(3600),
            status: 201,
            exchanges: Vec::new(),
            exchange_paths: Vec::new(),
            calls: Vec::new(),
        })))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, KeylessState> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn exchanges(&self) -> Vec<String> {
        self.state().exchanges.clone()
    }

    fn calls(&self) -> Vec<String> {
        self.state().calls.clone()
    }

    fn revoke(&self, key: &str) {
        self.state().revoked.push(key.to_owned());
    }

    async fn serve(&self) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(self.clone())
            .mount(&server)
            .await;
        server
    }

    /// A keyless client of the mock.
    fn client(&self, server: &MockServer, token: impl Into<sbbox::OidcToken>) -> Client {
        Client::builder()
            .oidc_token(token)
            .base_url(keyless_base(server))
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
    }
}

fn keyless_base(server: &MockServer) -> String {
    format!("{}/api/sb-box/v1", server.uri())
}

/// A token source that hands out `tokens` one after the other.
fn tokens(tokens: &'static [&'static str]) -> sbbox::OidcToken {
    let next = AtomicUsize::new(0);
    sbbox::OidcToken::provider_sync(move || {
        tokens
            .get(next.fetch_add(1, Ordering::SeqCst))
            .map(|t| (*t).to_owned())
            .ok_or_else(|| Error::Oidc("no more tokens".into()))
    })
}

impl Respond for Keyless {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let mut s = self.state();
        if req.url.path().ends_with("/oidc/exchange") {
            let auth = header_of(req, "authorization").unwrap_or_default();
            s.exchanges.push(auth.clone());
            s.exchange_paths
                .push(format!("{} {}", req.method, req.url.path()));
            assert!(req.body.is_empty(), "the exchange has no body");
            if s.status != 201 {
                return ResponseTemplate::new(s.status)
                    .insert_header("Retry-After", "5")
                    .set_body_json(json!({"detail": "come back"}));
            }
            let token = auth.strip_prefix("Bearer ").unwrap_or_default();
            if !s.accepted.contains(&token) {
                return ResponseTemplate::new(401)
                    .set_body_json(json!({"detail": "token refused"}));
            }
            let key = format!("gsk-key-{}", s.issued.len() + 1);
            s.issued.push(key.clone());
            return ResponseTemplate::new(201)
                // Long enough for requests started together to overlap the exchange.
                .set_delay(Duration::from_millis(50))
                .set_body_json(json!({"status": "ok", "data": {
                    "api_key": key, "key_id": format!("k{}", s.issued.len()),
                    "expires_in": s.expires_in, "scopes": ["gsk:sb-box"], "rule": "ci"}}));
        }
        let key = header_of(req, "x-api-key").unwrap_or_default();
        s.calls.push(key.clone());
        if !s.issued.contains(&key) || s.revoked.contains(&key) {
            return ResponseTemplate::new(401).set_body_json(json!({"detail": "invalid api key"}));
        }
        if req.url.path().ends_with("/files/stream") {
            return ResponseTemplate::new(200).set_body_json(json!({"written": req.body.len()}));
        }
        ResponseTemplate::new(200).set_body_json(record("sbx-1", "running"))
    }
}

#[tokio::test]
async fn keyless_the_token_is_exchanged_on_first_use_and_the_key_reused() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, "tok-1");
    assert!(ex.exchanges().is_empty()); // nothing until the first request
    assert_eq!(c.sandboxes().get("sbx-1").await.unwrap().id(), "sbx-1");
    c.sandboxes().get("sbx-1").await.unwrap();
    assert_eq!(ex.exchanges(), ["Bearer tok-1"]);
    assert_eq!(ex.state().exchange_paths, ["POST /api/oidc/exchange"]);
    assert_eq!(ex.calls(), ["gsk-key-1", "gsk-key-1"]);
    // `Client::from_oidc` is the same client with default settings.
    assert!(Client::from_oidc("tok-1").is_ok());
}

#[tokio::test]
async fn keyless_a_provider_gives_a_fresh_token_for_each_exchange_and_the_key_is_renewed() {
    let ex = Keyless::new();
    ex.state().expires_in = json!(2);
    let server = ex.serve().await;
    let c = ex.client(&server, tokens(&["tok-1", "tok-2"]));
    c.sandboxes().get("sbx-1").await.unwrap();
    c.sandboxes().get("sbx-1").await.unwrap();
    // The key nears its end (the last tenth of its life): the next request exchanges first.
    tokio::time::sleep(Duration::from_millis(1850)).await;
    c.sandboxes().get("sbx-1").await.unwrap();
    assert_eq!(ex.exchanges(), ["Bearer tok-1", "Bearer tok-2"]);
    assert_eq!(ex.calls(), ["gsk-key-1", "gsk-key-1", "gsk-key-2"]);
}

#[tokio::test]
async fn keyless_a_key_refused_early_is_replaced_once() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, tokens(&["tok-1", "tok-2", "tok-3"]));
    c.sandboxes().get("sbx-1").await.unwrap();
    ex.revoke("gsk-key-1");
    assert_eq!(c.sandboxes().get("sbx-1").await.unwrap().id(), "sbx-1");
    assert_eq!(ex.calls(), ["gsk-key-1", "gsk-key-1", "gsk-key-2"]);
    // Once only: a new key that is refused as well is the caller's to see.
    ex.revoke("gsk-key-2");
    ex.revoke("gsk-key-3");
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(matches!(e, Error::Authentication { .. }), "{e:?}");
    assert_eq!(ex.exchanges().len(), 3);
    assert_eq!(ex.calls()[3..], ["gsk-key-2", "gsk-key-3"]);
}

#[tokio::test]
async fn keyless_a_fixed_token_is_not_exchanged_again_for_a_refused_key() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, sbbox::OidcToken::fixed("tok-1"));
    c.sandboxes().get("sbx-1").await.unwrap();
    ex.revoke("gsk-key-1");
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(matches!(e, Error::Authentication { .. }), "{e:?}");
    assert_eq!(ex.exchanges().len(), 1);
}

#[tokio::test]
async fn keyless_a_fixed_token_cannot_renew_and_says_so() {
    let ex = Keyless::new();
    ex.state().expires_in = json!(2);
    let server = ex.serve().await;
    let c = ex.client(&server, "tok-1");
    c.sandboxes().get("sbx-1").await.unwrap();
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(matches!(e, Error::Oidc(_)), "{e:?}");
    assert!(e.to_string().contains("provider"), "{e}");
    assert!(!e.is_transport() && e.status().is_none());
    assert_eq!(ex.exchanges().len(), 1);
    assert_eq!(ex.calls().len(), 1);
}

#[tokio::test]
async fn keyless_a_refused_token_is_an_authentication_error_that_says_what_to_check() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, "not-trusted");
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(matches!(e, Error::Authentication { .. }), "{e:?}");
    assert_eq!(e.status(), Some(401));
    let shown = format!("{e} {e:?}");
    assert!(shown.contains("trust rule") && shown.contains("audience"));
    assert!(!shown.contains("not-trusted"), "{shown}");
    assert!(ex.calls().is_empty());
}

#[tokio::test]
async fn keyless_an_exchange_that_cannot_decide_carries_retry_after() {
    for status in [503, 429] {
        let ex = Keyless::new();
        ex.state().status = status;
        let server = ex.serve().await;
        let e = ex
            .client(&server, "tok-1")
            .sandboxes()
            .get("sbx-1")
            .await
            .unwrap_err();
        assert!(e.body().is_some() && !e.is_transport(), "{e:?}");
        assert_eq!(e.status(), Some(status));
        assert_eq!(e.retry_after(), Some(Duration::from_secs(5)));
        assert_eq!(ex.exchanges().len(), 1); // the exchange itself is not retried
    }
}

#[tokio::test]
async fn keyless_an_exchange_that_cannot_connect_is_a_transport_error() {
    // Nothing listens on the port.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/api/sb-box/v1", listener.local_addr().unwrap());
    drop(listener);
    let e = sbbox::exchange_oidc_token("tok-secret", Some(&base))
        .await
        .unwrap_err();
    assert!(
        matches!(e, Error::Transport(_)) && e.is_transport(),
        "{e:?}"
    );
    assert!(!format!("{e} {e:?}").contains("tok-secret"));
}

#[tokio::test]
async fn keyless_the_key_never_shows_in_debug() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let key = sbbox::exchange_oidc_token("tok-1", Some(&keyless_base(&server)))
        .await
        .unwrap();
    assert_eq!(key.api_key, "gsk-key-1");
    assert_eq!(key.key_id.as_deref(), Some("k1"));
    assert_eq!(key.scopes, ["gsk:sb-box"]);
    assert_eq!(key.rule.as_deref(), Some("ci"));
    assert_eq!(key.expires_in, Duration::from_secs(3600));
    let shown = format!("{key:?}");
    assert!(
        shown.contains("<hidden>") && !shown.contains("gsk-key-1"),
        "{shown}"
    );
    assert!(key.raw.get("api_key").is_none() && !key.raw.to_string().contains("gsk-key-1"));
    assert_eq!(key.raw["rule"], "ci");

    // Neither the token nor the key shows in the client, the builder or the source.
    let source = sbbox::OidcToken::fixed("tok-1");
    let builder = Client::builder()
        .oidc_token(source.clone())
        .base_url(keyless_base(&server));
    let before = format!("{source:?} {builder:?}");
    let c = builder.build().unwrap();
    c.sandboxes().get("sbx-1").await.unwrap();
    let shown = format!("{before} {c:?}");
    assert!(
        !shown.contains("tok-1") && !shown.contains("gsk-key-"),
        "{shown}"
    );

    // An answer without a key is an error that does not quote the answer.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/oidc/exchange"))
        .respond_with(
            ResponseTemplate::new(201)
                .set_body_json(json!({"status": "ok", "data": {"key": "gsk-elsewhere"}})),
        )
        .mount(&server)
        .await;
    let e = sbbox::exchange_oidc_token("tok-1", Some(&keyless_base(&server)))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Oidc(_)), "{e:?}");
    assert!(!e.to_string().contains("elsewhere"), "{e}");
}

#[test]
fn keyless_the_exchange_lives_on_the_apis_origin() {
    use sbbox::oidc::exchange_url;
    assert_eq!(
        exchange_url("https://www.example.com/api/sb-box/v1").unwrap(),
        "https://www.example.com/api/oidc/exchange"
    );
    assert_eq!(
        exchange_url("http://127.0.0.1:8080/api/sb-box/v1/").unwrap(),
        "http://127.0.0.1:8080/api/oidc/exchange"
    );
    for bad in ["api.test/v1", "ftp://api.test/v1", ""] {
        let e = exchange_url(bad).unwrap_err();
        assert!(matches!(e, Error::Config(_)), "{bad}: {e:?}");
    }
}

#[test]
fn keyless_builder_needs_no_key_and_takes_only_one_credential() {
    let _env = EnvGuard::clear();
    // No key anywhere: a keyless client still builds, and nothing is sent at build.
    assert!(Client::from_oidc("tok-1").is_ok());
    assert!(Client::builder()
        .oidc_token(sbbox::OidcToken::github_actions("gsk/tr-abc"))
        .build()
        .is_ok());
    let e = Client::builder()
        .api_key(KEY)
        .oidc_token("tok-1")
        .build()
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)), "{e:?}");
    assert!(!e.to_string().contains("tok-1") && !e.to_string().contains(KEY));
    let e = Client::builder()
        .oidc_token("tok-1")
        .base_url("api.test/v1")
        .build()
        .unwrap_err();
    assert!(matches!(e, Error::Config(_)), "{e:?}");
}

#[test]
fn keyless_github_actions_token() {
    let _env = EnvGuard::clear();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let server = rt.block_on(async {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/token"))
            .and(header("authorization", "Bearer runner-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"value": "gh-oidc-token"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/denied"))
            .respond_with(ResponseTemplate::new(403).set_body_string("runner-token"))
            .mount(&server)
            .await;
        server
    });

    let e = rt
        .block_on(sbbox::github_actions_token("gsk/tr-abc"))
        .unwrap_err();
    assert!(matches!(e, Error::Oidc(_)), "{e:?}");
    assert!(e.to_string().contains("id-token: write"), "{e}");

    // A URL that already has a query: the audience is appended to it, percent-encoded.
    std::env::set_var(
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        format!("{}/token?api-version=2", server.uri()),
    );
    std::env::set_var("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "runner-token");
    let token = rt
        .block_on(sbbox::github_actions_token("gsk/tr-abc"))
        .unwrap();
    assert_eq!(token, "gh-oidc-token");
    // A URL without one.
    std::env::set_var(
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        format!("{}/token", server.uri()),
    );
    rt.block_on(sbbox::github_actions_token("gsk/tr abc"))
        .unwrap();
    let seen = rt.block_on(server.received_requests()).unwrap();
    let queries: Vec<_> = seen.iter().map(|r| r.url.query().unwrap_or("")).collect();
    assert_eq!(
        queries,
        [
            "api-version=2&audience=gsk%2Ftr-abc",
            "audience=gsk%2Ftr%20abc"
        ]
    );

    // Refused by GitHub: says so, without the request token.
    std::env::set_var(
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        format!("{}/denied", server.uri()),
    );
    let e = rt
        .block_on(sbbox::github_actions_token("gsk/tr-abc"))
        .unwrap_err();
    assert!(matches!(e, Error::Oidc(_)), "{e:?}");
    assert!(e.to_string().contains("403") && !e.to_string().contains("runner-token"));

    // As the token source of a client: one job token per exchange.
    std::env::set_var(
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        format!("{}/token", server.uri()),
    );
    let ex = Keyless::new();
    ex.state().accepted.push("gh-oidc-token");
    let api = rt.block_on(ex.serve());
    let c = ex.client(&api, sbbox::OidcToken::github_actions("gsk/tr-abc"));
    rt.block_on(c.sandboxes().get("sbx-1")).unwrap();
    assert_eq!(ex.exchanges(), ["Bearer gh-oidc-token"]);
}

#[tokio::test]
async fn keyless_async_provider_exchanges_renews_and_replaces() {
    let ex = Keyless::new();
    ex.state().expires_in = json!(2);
    let server = ex.serve().await;
    let next = Arc::new(AtomicUsize::new(0));
    let source = sbbox::OidcToken::provider(move || {
        let next = next.clone();
        async move {
            tokio::task::yield_now().await;
            Ok(format!("tok-{}", next.fetch_add(1, Ordering::SeqCst) + 1))
        }
    });
    let c = ex.client(&server, source);
    assert_eq!(c.sandboxes().get("sbx-1").await.unwrap().id(), "sbx-1");
    tokio::time::sleep(Duration::from_millis(1850)).await;
    c.sandboxes().get("sbx-1").await.unwrap();
    ex.revoke("gsk-key-2");
    c.sandboxes().get("sbx-1").await.unwrap();
    assert_eq!(
        ex.calls(),
        ["gsk-key-1", "gsk-key-2", "gsk-key-2", "gsk-key-3"]
    );
    assert_eq!(
        ex.exchanges(),
        ["Bearer tok-1", "Bearer tok-2", "Bearer tok-3"]
    );
}

#[tokio::test]
async fn keyless_a_token_source_that_fails_fails_the_call() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(
        &server,
        sbbox::OidcToken::provider_sync(|| Err(Error::Oidc("no token file".into()))),
    );
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(
        matches!(&e, Error::Oidc(m) if m == "no token file"),
        "{e:?}"
    );
    let c = ex.client(&server, sbbox::OidcToken::provider_sync(|| Ok("  ".into())));
    let e = c.sandboxes().get("sbx-1").await.unwrap_err();
    assert!(matches!(e, Error::Oidc(_)), "{e:?}");
    assert!(ex.exchanges().is_empty() && ex.calls().is_empty());
}

#[tokio::test]
async fn keyless_concurrent_first_requests_share_one_exchange() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, tokens(&["tok-1", "tok-2", "tok-3"]));
    let sandboxes = c.sandboxes();
    let results = futures_util::future::join_all((0..20).map(|_| sandboxes.get("sbx-1"))).await;
    assert!(results.iter().all(|r| r.is_ok()));
    assert_eq!(ex.exchanges(), ["Bearer tok-1"]);
    assert_eq!(ex.calls().len(), 20);
    assert!(ex.calls().iter().all(|k| k == "gsk-key-1"));

    // The same when the key they all hold is refused: one more exchange, not twenty.
    ex.revoke("gsk-key-1");
    let results = futures_util::future::join_all((0..20).map(|_| sandboxes.get("sbx-1"))).await;
    assert!(results.iter().all(|r| r.is_ok()));
    assert_eq!(ex.exchanges(), ["Bearer tok-1", "Bearer tok-2"]);
}

#[tokio::test]
async fn keyless_file_writes_after_a_refused_key() {
    let ex = Keyless::new();
    let server = ex.serve().await;
    let c = ex.client(&server, tokens(&["tok-1", "tok-2", "tok-3"]));
    let sb = c.sandboxes().get("sbx-1").await.unwrap();

    // Bytes in memory go out again with the new key.
    ex.revoke("gsk-key-1");
    assert_eq!(sb.files().write("/a", "hello", None).await.unwrap(), 5);
    assert_eq!(ex.calls()[1..], ["gsk-key-1", "gsk-key-2"]);

    // A stream can be sent only once: this call fails, the next one has a new key.
    ex.revoke("gsk-key-2");
    let e = sb
        .files()
        .write_stream("/b", chunks(&["hel", "lo"]), Some(5), None)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Authentication { .. }), "{e:?}");
    let n = sb
        .files()
        .write_stream("/b", chunks(&["hel", "lo"]), Some(5), None)
        .await
        .unwrap();
    assert_eq!(n, 5);
    assert_eq!(ex.calls()[3..], ["gsk-key-2", "gsk-key-3"]);
}

#[cfg(feature = "blocking")]
#[test]
fn keyless_blocking_client() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ex = Keyless::new();
    let server = rt.block_on(ex.serve());
    let c = sbbox::blocking::Client::build(
        Client::builder()
            .oidc_token(tokens(&["tok-1", "tok-2"]))
            .base_url(keyless_base(&server)),
    )
    .unwrap();
    assert_eq!(c.get_sandbox("sbx-1").unwrap().id(), "sbx-1");
    ex.revoke("gsk-key-1");
    assert_eq!(c.get_sandbox("sbx-1").unwrap().id(), "sbx-1");
    assert_eq!(ex.exchanges(), ["Bearer tok-1", "Bearer tok-2"]);
    assert_eq!(ex.calls(), ["gsk-key-1", "gsk-key-1", "gsk-key-2"]);
    assert!(sbbox::blocking::Client::from_oidc("tok-1").is_ok());
}

/// The WebSocket PTY of a keyless client: the key goes on the handshake, and a handshake
/// answered `401` is tried once more with a new key.
#[cfg(feature = "ws")]
#[tokio::test]
async fn keyless_ws_pty() {
    use futures_util::SinkExt;
    use tokio::io::AsyncWriteExt;
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
    use tokio_tungstenite::tungstenite::Message;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api/sb-box/v1", listener.local_addr().unwrap());
    let issued = Arc::new(AtomicUsize::new(0));
    let ws_keys = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen = ws_keys.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let (issued, seen) = (issued.clone(), seen.clone());
            tokio::spawn(async move {
                // Look at the request head without taking it off the socket.
                let mut buf = [0u8; 8192];
                let head = loop {
                    let n = sock.peek(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let head = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                    if head.contains("\r\n\r\n") {
                        break head;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                if head.contains("upgrade: websocket") {
                    // The handshake callback's error type is the WebSocket library's.
                    #[allow(clippy::result_large_err)]
                    let check = |req: &Request, resp: Response| {
                        let key = req
                            .headers()
                            .get("x-api-key")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_owned();
                        seen.lock().unwrap().push(key.clone());
                        if key == "gsk-key-2" {
                            return Ok(resp);
                        }
                        let mut refused = ErrorResponse::new(Some("invalid api key".into()));
                        *refused.status_mut() = reqwest::StatusCode::UNAUTHORIZED;
                        Err(refused)
                    };
                    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(sock, check).await else {
                        return;
                    };
                    let _first = ws.next().await;
                    let _ = ws
                        .send(Message::Text(r#"{"type":"exit","exitCode":0}"#.into()))
                        .await;
                    return;
                }
                let body = if head.starts_with("post /api/oidc/exchange ") {
                    let n = issued.fetch_add(1, Ordering::SeqCst) + 1;
                    json!({"status": "ok", "data": {"api_key": format!("gsk-key-{n}"), "expires_in": 3600}})
                } else {
                    record("sbx-1", "running")
                }
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let c = Client::builder()
        .oidc_token(tokens(&["tok-1", "tok-2"]))
        .base_url(base)
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let sb = c.sandboxes().get("sbx-1").await.unwrap();
    let mut pty = sb.pty().connect_ws(&PtyOptions::default()).await.unwrap();
    assert!(matches!(
        pty.next().await,
        Some(Ok(ExecEvent::Exit { exit_code: 0 }))
    ));
    assert_eq!(*ws_keys.lock().unwrap(), ["gsk-key-1", "gsk-key-2"]);
}
