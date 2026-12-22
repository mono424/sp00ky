//! A record written several times in one transaction, read off a real feed.
//!
//! SurrealDB lists the changes an event made before the write that fired it,
//! and all of them share the one ledger version the transaction ended on. The
//! tail has to deliver the row once, as it ended, with that version (see the
//! module docs of `maintenance::changefeed`).
//!
//! Requires Docker. Run with, for either server line:
//!   SPKY_TEST_SURREALDB_IMAGE=surrealdb/surrealdb:v4.0.1 \
//!     cargo test -p maintenance --test changefeed_repeats -- --ignored

use std::sync::{Arc, Mutex};
use std::time::Duration;

use maintenance::changefeed::{
    run_tailer, ChangeOp, ChangeRecord, ChangeSink, ChangeSource, ReconnectingSource, SinkError, TailerConfig,
    TailerStats,
};
use maintenance::db::{DbConfig, ReconnectingDb};
use serde_json::Value;

const CONTAINER: &str = "spky-changefeed-repeats-test";
const PORT: u16 = 18097;

fn docker(args: &[&str]) -> std::process::Output {
    std::process::Command::new("docker").args(args).output().expect("docker not runnable")
}

#[derive(Default)]
struct Delivered(Mutex<Vec<ChangeRecord>>);

#[async_trait::async_trait]
impl ChangeSink for Delivered {
    fn ready(&self) -> bool {
        true
    }
    async fn before_image(&self, _table: &str, _id: &str) -> Option<Value> {
        None
    }
    async fn deliver(&self, record: ChangeRecord) -> Result<(), SinkError> {
        self.0.lock().unwrap().push(record);
        Ok(())
    }
    async fn on_gap(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// The shape of WhitePawn's `scene_template`: a client writes `next`, an event
/// moves it to `text` in two steps. The ledger event is the generated one.
const SCHEMA: &str = r#"
DEFINE TABLE _00_version SCHEMALESS CHANGEFEED 1d;
DEFINE TABLE tpl SCHEMALESS CHANGEFEED 1d INCLUDE ORIGINAL;
DEFINE EVENT ledger ON TABLE tpl WHEN $event != "DELETE" THEN {
    UPSERT type::record('_00_version', [$after.id]) SET record_id = $after.id, version += 1 RETURN NONE
};
DEFINE EVENT move ON TABLE tpl WHEN ($after.next ?? "") != "" THEN {
    LET $next = $after.next;
    UPDATE $after.id SET text = NONE, next = "" RETURN NONE;
    UPDATE $after.id SET text = $next RETURN NONE;
};
"#;

#[tokio::test]
#[ignore = "requires docker"]
async fn a_row_an_event_wrote_again_arrives_once_as_it_ended() {
    let image = std::env::var("SPKY_TEST_SURREALDB_IMAGE").unwrap_or_else(|_| "surrealdb/surrealdb:v4.0.1".into());
    let _ = docker(&["rm", "-f", CONTAINER]);
    let run = docker(&[
        "run", "-d", "--rm", "--name", CONTAINER, "-p", &format!("{PORT}:8000"), &image,
        "start", "--user", "root", "--pass", "root", "--allow-all", "memory",
    ]);
    assert!(run.status.success(), "docker run failed: {}", String::from_utf8_lossy(&run.stderr));
    let url = format!("http://127.0.0.1:{PORT}");
    for _ in 0..120 {
        if matches!(reqwest::get(format!("{url}/health")).await, Ok(r) if r.status().is_success()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let db = ReconnectingDb::connect(&DbConfig {
        url,
        namespace: "test".into(),
        database: "test".into(),
        username: "root".into(),
        password: "root".into(),
    })
    .await
    .expect("connect");
    let query = |sql: &'static str| {
        let db = Arc::clone(&db);
        async move { db.handle().query(sql).await.unwrap().check().unwrap() }
    };
    query(SCHEMA).await;

    let sink = Arc::new(Delivered::default());
    let stats = TailerStats::new();
    let tail = tokio::spawn(run_tailer(
        Arc::new(ReconnectingSource { db: Arc::clone(&db) }) as Arc<dyn ChangeSource>,
        Arc::clone(&sink) as Arc<dyn ChangeSink>,
        TailerConfig {
            fallback: Duration::from_millis(50),
            fallback_down: Duration::from_millis(50),
            ..TailerConfig::default()
        },
        stats,
        Arc::new(tokio::sync::Notify::new()),
    ));
    let until = |n: usize| {
        let sink = Arc::clone(&sink);
        async move {
            for _ in 0..200 {
                if sink.0.lock().unwrap().len() >= n {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            // Nothing more comes.
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    };

    // An escaped key: the read back must find it whatever way it is spelled.
    query("CREATE tpl:⟨a-b⟩ SET text = 'one', next = ''").await;
    until(1).await;
    query("UPDATE tpl:⟨a-b⟩ MERGE { next: 'two' }").await;
    until(2).await;
    query("UPDATE tpl:⟨a-b⟩ MERGE { text: 'three' }").await;
    until(3).await;
    query("CREATE tpl:born SET next = 'moved at once'").await;
    until(4).await;
    tail.abort();

    let got: Vec<(ChangeOp, String, String, Option<i64>)> = sink
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|r| {
            let row = r.record.as_ref().unwrap();
            assert_eq!(row["_00_rv"].as_i64(), r.rv);
            let field = |k: &str| row[k].as_str().unwrap_or("-").to_string();
            (r.op, field("text"), field("next"), r.rv)
        })
        .collect();
    let _ = docker(&["rm", "-f", CONTAINER]);
    let row = |op, text: &str, rv| (op, text.to_string(), String::new(), Some(rv));
    assert_eq!(
        got,
        vec![
            row(ChangeOp::Create, "one", 1),
            row(ChangeOp::Update, "two", 4),
            row(ChangeOp::Update, "three", 5),
            row(ChangeOp::Create, "moved at once", 3),
        ]
    );
}
