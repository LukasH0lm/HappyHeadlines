mod telemetry;

use lru::LruCache;
use prometheus::{Counter, Encoder, Registry, TextEncoder};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::env;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout, Duration};
use warp::Filter;
use warp::Reply;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Comment {
    id: u64,
    article_id: u64,
    content: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckRequest {
    text: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckResponse {
    contains_profanity: bool,
}

// Postgres-backed comment storage
struct CommentRepository {
    pool: PgPool,
}

impl CommentRepository {
    async fn new(pool: PgPool) -> Self {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS comments (
                id         BIGSERIAL PRIMARY KEY,
                article_id BIGINT NOT NULL,
                content    TEXT   NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .expect("Failed to create comments table");
        CommentRepository { pool }
    }

    async fn add(&self, article_id: u64, content: &str) -> Option<Comment> {
        let row = sqlx::query(
            "INSERT INTO comments (article_id, content) VALUES ($1, $2) RETURNING id",
        )
        .bind(article_id as i64)
        .bind(content)
        .fetch_one(&self.pool)
        .await
        .ok()?;

        Some(Comment {
            id: row.get::<i64, _>("id") as u64,
            article_id,
            content: content.to_string(),
        })
    }

    async fn get_for_article(&self, article_id: u64) -> Vec<Comment> {
        sqlx::query(
            "SELECT id, article_id, content FROM comments WHERE article_id = $1 ORDER BY id",
        )
        .bind(article_id as i64)
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|r| Comment {
            id: r.get::<i64, _>("id") as u64,
            article_id: r.get::<i64, _>("article_id") as u64,
            content: r.get("content"),
        })
        .collect()
    }
}

// LRU cache, capacity 30 articles; cache-miss hits Postgres
struct CommentCache {
    cache: Arc<Mutex<LruCache<u64, Vec<Comment>>>>,
    hits: Counter,
    misses: Counter,
}

impl CommentCache {
    fn new(capacity: usize, hits: Counter, misses: Counter) -> Self {
        CommentCache {
            cache: Arc::new(Mutex::new(LruCache::new(
                NonZeroUsize::new(capacity).unwrap(),
            ))),
            hits,
            misses,
        }
    }

    async fn get(&self, article_id: u64, repo: &CommentRepository) -> Vec<Comment> {
        {
            let mut cache = self.cache.lock().await;
            if let Some(comments) = cache.get(&article_id) {
                self.hits.inc();
                return comments.clone();
            }
        }
        self.misses.inc();
        let comments = repo.get_for_article(article_id).await;
        self.cache.lock().await.put(article_id, comments.clone());
        comments
    }

    async fn invalidate(&self, article_id: u64) {
        self.cache.lock().await.pop(&article_id);
    }
}

struct CommentService {
    http_client: Client,
    profanity_url: String,
    profanity_timeout_secs: u64,
    repo: Arc<CommentRepository>,
    cache: Arc<CommentCache>,
}

impl CommentService {
    fn new(
        profanity_url: String,
        profanity_timeout_secs: u64,
        repo: Arc<CommentRepository>,
        cache: Arc<CommentCache>,
    ) -> Self {
        CommentService {
            http_client: Client::new(),
            profanity_url,
            profanity_timeout_secs,
            repo,
            cache,
        }
    }

    async fn add_comment(&self, article_id: u64, content: String) -> Result<Comment, String> {
        // Swimlane isolation: 2s timeout on profanity check, fail open on timeout or error
        let result = timeout(
            Duration::from_secs(self.profanity_timeout_secs),
            inject_trace_headers(
                self.http_client
                    .post(&self.profanity_url)
                    .json(&ProfanityCheckRequest {
                        text: content.clone(),
                    }),
            )
            .send(),
        )
        .await;

        match result {
            Ok(Ok(resp)) => {
                if let Ok(check) = resp.json::<ProfanityCheckResponse>().await {
                    if check.contains_profanity {
                        return Err("Comment contains profanity".into());
                    }
                }
            }
            Ok(Err(e)) => eprintln!("ProfanityService error (fail open): {e}"),
            Err(_) => eprintln!(
                "ProfanityService timeout after {}s (fail open)",
                self.profanity_timeout_secs
            ),
        }

        self.cache.invalidate(article_id).await;
        self.repo
            .add(article_id, &content)
            .await
            .ok_or_else(|| "Failed to save comment".to_string())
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

fn inject_trace_headers(builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    use opentelemetry::trace::TraceContextExt;
    let cx = opentelemetry::Context::current();
    let sc = cx.span().span_context().clone();
    if sc.is_valid() {
        let header = format!(
            "00-{}-{}-{:02x}",
            sc.trace_id(),
            sc.span_id(),
            sc.trace_flags().to_u8()
        );
        builder.header("traceparent", header)
    } else {
        builder
    }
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
    let _guard = telemetry::init_tracer("comment_service");

    let port: u16 = env::var("COMMENT_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6060);

    let profanity_url = env::var("PROFANITY_SERVICE_URL")
        .unwrap_or_else(|_| "http://profanity_service:5050/profanity".to_string());
    let profanity_timeout_secs: u64 = env::var("PROFANITY_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2);
    let database_url =
        env::var("DATABASE_URL").expect("DATABASE_URL must be set for comment_service");

    let pool = connect_postgres(&database_url).await;

    let registry = Arc::new(Registry::new());
    let cache_hits =
        Counter::new("comment_cache_hits_total", "Total comment cache hits").unwrap();
    let cache_misses =
        Counter::new("comment_cache_misses_total", "Total comment cache misses").unwrap();
    registry.register(Box::new(cache_hits.clone())).unwrap();
    registry.register(Box::new(cache_misses.clone())).unwrap();

    let repo = Arc::new(CommentRepository::new(pool).await);
    let cache = Arc::new(CommentCache::new(30, cache_hits, cache_misses));
    let service = Arc::new(CommentService::new(
        profanity_url,
        profanity_timeout_secs,
        repo.clone(),
        cache.clone(),
    ));

    // POST /articles/{id}/comments
    let add_route = warp::path!("articles" / u64 / "comments")
        .and(warp::post())
        .and(with(service.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(
            |article_id: u64,
             service: Arc<CommentService>,
             body: Comment,
             _cx: opentelemetry::Context| {
                use tracing::Instrument;
                async move {
                    match service.add_comment(article_id, body.content).await {
                        Ok(comment) => {
                            Ok::<_, warp::Rejection>(warp::reply::json(&comment).into_response())
                        }
                        Err(e) => Ok(
                            warp::reply::with_status(e, warp::http::StatusCode::BAD_REQUEST)
                                .into_response(),
                        ),
                    }
                }
                .instrument(tracing::info_span!("post_comment", otel.kind = "server"))
            },
        );

    // GET /articles/{id}/comments — served from LRU cache, falls back to Postgres
    let get_route = warp::path!("articles" / u64 / "comments")
        .and(warp::get())
        .and(with(cache.clone()))
        .and(with(repo.clone()))
        .and_then(
            |article_id: u64,
             cache: Arc<CommentCache>,
             repo: Arc<CommentRepository>| async move {
                let comments = cache.get(article_id, &repo).await;
                Ok::<_, warp::Rejection>(warp::reply::json(&comments).into_response())
            },
        );

    // GET /metrics
    let metrics_route = warp::path("metrics")
        .and(warp::get())
        .and(with(registry.clone()))
        .and_then(|registry: Arc<Registry>| async move {
            let encoder = TextEncoder::new();
            let mut buffer = Vec::new();
            encoder.encode(&registry.gather(), &mut buffer).unwrap();
            Ok::<_, warp::Rejection>(
                warp::reply::with_header(
                    String::from_utf8(buffer).unwrap(),
                    "Content-Type",
                    encoder.format_type(),
                )
                .into_response(),
            )
        });

    let routes = add_route.or(get_route).or(metrics_route);

    println!("Comment Service running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
