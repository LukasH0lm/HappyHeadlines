mod telemetry;

use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::env;
use std::sync::Arc;
use tokio::time::{sleep, Duration};
use tracing::info;
use tracing::Instrument;
use warp::Filter;
use warp::Reply;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Draft {
    id: u64,
    title: String,
    content: String,
}

struct DraftRepository {
    pool: PgPool,
}

impl DraftRepository {
    async fn new(pool: PgPool) -> Self {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS drafts (
                id      BIGINT PRIMARY KEY,
                title   TEXT   NOT NULL,
                content TEXT   NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .expect("Failed to create drafts table");
        DraftRepository { pool }
    }

    async fn create(&self, draft: &Draft) {
        let _ = sqlx::query(
            "INSERT INTO drafts (id, title, content)
             VALUES ($1, $2, $3)
             ON CONFLICT (id) DO UPDATE SET title = $2, content = $3",
        )
        .bind(draft.id as i64)
        .bind(&draft.title)
        .bind(&draft.content)
        .execute(&self.pool)
        .await;
        info!("Draft created: id={}", draft.id);
    }

    async fn read(&self, id: u64) -> Option<Draft> {
        sqlx::query("SELECT id, title, content FROM drafts WHERE id = $1")
            .bind(id as i64)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()
            .map(|r| Draft {
                id: r.get::<i64, _>("id") as u64,
                title: r.get("title"),
                content: r.get("content"),
            })
    }
}

fn with<T: Clone + Send + Sync + 'static>(
    val: T,
) -> impl Filter<Extract = (T,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || val.clone())
}

fn trace_context_filter() -> impl warp::Filter<Extract = (opentelemetry::Context,), Error = std::convert::Infallible> + Clone {
    warp::filters::header::headers_cloned().map(|headers: warp::http::HeaderMap| {
        use opentelemetry::propagation::TextMapPropagator;
        use opentelemetry_sdk::propagation::TraceContextPropagator;
        match headers.get("traceparent").and_then(|v| v.to_str().ok()) {
            Some(val) => {
                let mut map = std::collections::HashMap::new();
                map.insert("traceparent".to_string(), val.to_string());
                TraceContextPropagator::new().extract(&map)
            }
            None => opentelemetry::Context::current(),
        }
    })
}

async fn connect_postgres(database_url: &str) -> PgPool {
    loop {
        match PgPool::connect(database_url).await {
            Ok(pool) => {
                println!("Connected to Postgres.");
                return pool;
            }
            Err(e) => {
                eprintln!("Postgres not ready: {e} — retrying in 2s");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let _guard = telemetry::init_tracer("draft_service");

    let port: u16 = env::var("DRAFT_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(7070);

    let database_url =
        env::var("DATABASE_URL").expect("DATABASE_URL must be set for draft_service");
    let pool = connect_postgres(&database_url).await;
    let repo = Arc::new(DraftRepository::new(pool).await);

    // POST /drafts
    let create_route = warp::path("drafts")
        .and(warp::post())
        .and(with(repo.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(|repo: Arc<DraftRepository>, draft: Draft, _cx: opentelemetry::Context| {
            async move {
                repo.create(&draft).await;
                Ok::<_, warp::Rejection>(
                    warp::reply::with_status("Draft created", warp::http::StatusCode::CREATED)
                        .into_response(),
                )
            }
            .instrument(tracing::info_span!("create_draft", otel.kind = "server"))
        });

    // GET /drafts/{id}
    let read_route = warp::path!("drafts" / u64)
        .and(warp::get())
        .and(with(repo.clone()))
        .and(trace_context_filter())
        .and_then(|id: u64, repo: Arc<DraftRepository>, _cx: opentelemetry::Context| {
            async move {
                match repo.read(id).await {
                    Some(draft) => {
                        Ok::<_, warp::Rejection>(warp::reply::json(&draft).into_response())
                    }
                    None => Ok(
                        warp::reply::with_status("Not found", warp::http::StatusCode::NOT_FOUND)
                            .into_response(),
                    ),
                }
            }
            .instrument(tracing::info_span!("get_draft", otel.kind = "server"))
        });

    let routes = create_route.or(read_route);

    println!("Draft Service running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
