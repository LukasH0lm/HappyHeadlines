mod telemetry;

use futures_lite::StreamExt;
use lapin::{
    options::{BasicAckOptions, BasicConsumeOptions, QueueDeclareOptions},
    types::FieldTable,
    Connection, ConnectionProperties,
};
use prometheus::{Counter, Encoder, Registry, TextEncoder};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::env;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};
use warp::Filter;
use warp::Reply;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Article {
    id: u64,
    title: String,
    content: String,
    continent: String,
    created_at: u64,
}

// --- Postgres-backed storage (shard mode only) ---
struct ArticleDatabase {
    pool: PgPool,
    continent: String,
}

impl ArticleDatabase {
    async fn new(pool: PgPool, continent: String) -> Self {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS articles (
                id          BIGINT PRIMARY KEY,
                title       TEXT   NOT NULL,
                content     TEXT   NOT NULL,
                continent   TEXT   NOT NULL,
                created_at  BIGINT NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .expect("Failed to create articles table");
        ArticleDatabase { pool, continent }
    }

    async fn create(&self, article: &Article) {
        if article.continent != self.continent {
            eprintln!(
                "Rejected: continent '{}', this shard handles '{}'",
                article.continent, self.continent
            );
            return;
        }
        let _ = sqlx::query(
            "INSERT INTO articles (id, title, content, continent, created_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(article.id as i64)
        .bind(&article.title)
        .bind(&article.content)
        .bind(&article.continent)
        .bind(article.created_at as i64)
        .execute(&self.pool)
        .await;
    }

    async fn read(&self, id: u64) -> Option<Article> {
        sqlx::query(
            "SELECT id, title, content, continent, created_at FROM articles WHERE id = $1",
        )
        .bind(id as i64)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten()
        .map(|r| Article {
            id: r.get::<i64, _>("id") as u64,
            title: r.get("title"),
            content: r.get("content"),
            continent: r.get("continent"),
            created_at: r.get::<i64, _>("created_at") as u64,
        })
    }

    async fn update(&self, id: u64, article: &Article) -> bool {
        sqlx::query(
            "UPDATE articles
             SET title=$2, content=$3, continent=$4, created_at=$5
             WHERE id=$1",
        )
        .bind(id as i64)
        .bind(&article.title)
        .bind(&article.content)
        .bind(&article.continent)
        .bind(article.created_at as i64)
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected() > 0)
        .unwrap_or(false)
    }

    async fn delete(&self, id: u64) -> bool {
        sqlx::query("DELETE FROM articles WHERE id = $1")
            .bind(id as i64)
            .execute(&self.pool)
            .await
            .map(|r| r.rows_affected() > 0)
            .unwrap_or(false)
    }

    async fn recent(&self, since: u64) -> Vec<Article> {
        sqlx::query(
            "SELECT id, title, content, continent, created_at
             FROM articles WHERE created_at >= $1",
        )
        .bind(since as i64)
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|r| Article {
            id: r.get::<i64, _>("id") as u64,
            title: r.get("title"),
            content: r.get("content"),
            continent: r.get("continent"),
            created_at: r.get::<i64, _>("created_at") as u64,
        })
        .collect()
    }
}

// --- In-memory cache refreshed every 60s ---
struct ArticleCache {
    data: Arc<RwLock<Vec<Article>>>,
    hits: Counter,
    misses: Counter,
}

impl ArticleCache {
    fn new(hits: Counter, misses: Counter) -> Self {
        ArticleCache {
            data: Arc::new(RwLock::new(Vec::new())),
            hits,
            misses,
        }
    }

    async fn get(&self, id: u64) -> Option<Article> {
        let cache = self.data.read().await;
        if let Some(article) = cache.iter().find(|a| a.id == id) {
            self.hits.inc();
            Some(article.clone())
        } else {
            self.misses.inc();
            None
        }
    }

    async fn reload(&self, articles: Vec<Article>) {
        *self.data.write().await = articles;
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn continent_shard_url(continent: &str) -> Option<String> {
    let key = format!(
        "SHARD_{}_URL",
        continent.to_uppercase().replace('-', "_").replace(' ', "_")
    );
    env::var(&key).ok()
}

const CONTINENTS: &[&str] = &[
    "global",
    "africa",
    "asia",
    "europe",
    "north_america",
    "south_america",
    "australia",
    "antarctica",
];

async fn fan_out_get(client: &Client, id: u64) -> Option<Article> {
    for continent in CONTINENTS {
        if let Some(url) = continent_shard_url(continent) {
            if let Ok(resp) = inject_trace_headers(client.get(format!("{}/articles/{}", url, id)))
                .send()
                .await
            {
                if resp.status().is_success() {
                    if let Ok(article) = resp.json::<Article>().await {
                        return Some(article);
                    }
                }
            }
        }
    }
    None
}

async fn fetch_all_recent(client: &Client) -> Vec<Article> {
    let since = now_unix().saturating_sub(14 * 24 * 3600);
    let mut result = Vec::new();
    for continent in CONTINENTS {
        if let Some(url) = continent_shard_url(continent) {
            if let Ok(resp) = client
                .get(format!("{}/articles/recent", url))
                .send()
                .await
            {
                if let Ok(mut articles) = resp.json::<Vec<Article>>().await {
                    articles.retain(|a| a.created_at >= since);
                    result.extend(articles);
                }
            }
        }
    }
    result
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
    let _guard = telemetry::init_tracer("article_service");

    let port: u16 = env::var("ARTICLE_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3030);

    let shard_mode = env::var("SHARD_MODE").unwrap_or_default() == "true";
    let continent = env::var("CONTINENT").unwrap_or_else(|_| "global".to_string());

    let registry = Arc::new(Registry::new());
    let cache_hits =
        Counter::new("article_cache_hits_total", "Total article cache hits").unwrap();
    let cache_misses =
        Counter::new("article_cache_misses_total", "Total article cache misses").unwrap();
    registry.register(Box::new(cache_hits.clone())).unwrap();
    registry.register(Box::new(cache_misses.clone())).unwrap();

    let cache = Arc::new(ArticleCache::new(cache_hits, cache_misses));

    let db: Option<Arc<ArticleDatabase>> = if shard_mode {
        let database_url =
            env::var("DATABASE_URL").expect("DATABASE_URL must be set in shard mode");
        let pool = connect_postgres(&database_url).await;
        let db = Arc::new(ArticleDatabase::new(pool, continent.clone()).await);
        // Background cache refresh from own Postgres (14-day window)
        {
            let db_clone = db.clone();
            let cache_clone = cache.clone();
            tokio::spawn(async move {
                loop {
                    let since = now_unix().saturating_sub(14 * 24 * 3600);
                    cache_clone.reload(db_clone.recent(since).await).await;
                    sleep(Duration::from_secs(60)).await;
                }
            });
        }
        Some(db)
    } else {
        // API mode: refresh cache by fanning out to all shard /articles/recent endpoints
        {
            let cache_clone = cache.clone();
            let refresh_client = Client::new();
            tokio::spawn(async move {
                loop {
                    cache_clone.reload(fetch_all_recent(&refresh_client).await).await;
                    sleep(Duration::from_secs(60)).await;
                }
            });
        }
        // RabbitMQ consumer: route incoming articles to the correct shard via HTTP
        {
            let rabbitmq_url = env::var("RABBITMQ_URL")
                .unwrap_or_else(|_| "amqp://guest:guest@rabbitmq:5672/%2f".to_string());
            let route_client = Client::new();
            tokio::spawn(async move {
                loop {
                    match Connection::connect(&rabbitmq_url, ConnectionProperties::default()).await
                    {
                        Ok(conn) => {
                            if let Ok(channel) = conn.create_channel().await {
                                let _ = channel
                                    .queue_declare(
                                        "articles",
                                        QueueDeclareOptions::default(),
                                        FieldTable::default(),
                                    )
                                    .await;
                                if let Ok(mut consumer) = channel
                                    .basic_consume(
                                        "articles",
                                        "article_api_consumer",
                                        BasicConsumeOptions::default(),
                                        FieldTable::default(),
                                    )
                                    .await
                                {
                                    while let Some(delivery) = consumer.next().await {
                                        if let Ok(delivery) = delivery {
                                            if let Ok(article) =
                                                serde_json::from_slice::<Article>(&delivery.data)
                                            {
                                                if let Some(url) =
                                                    continent_shard_url(&article.continent)
                                                {
                                                    let _ = route_client
                                                        .post(format!("{}/articles", url))
                                                        .json(&article)
                                                        .send()
                                                        .await;
                                                }
                                            }
                                            let _ =
                                                delivery.ack(BasicAckOptions::default()).await;
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => eprintln!("RabbitMQ error: {e}"),
                    }
                    sleep(Duration::from_secs(5)).await;
                }
            });
        }
        None
    };

    let http_client = Client::new();

    // POST /articles
    let create_route = warp::path("articles")
        .and(warp::post())
        .and(with(db.clone()))
        .and(with(shard_mode))
        .and(with(http_client.clone()))
        .and(warp::body::json())
        .and_then(
            |db: Option<Arc<ArticleDatabase>>,
             is_shard: bool,
             client: Client,
             article: Article| async move {
                if is_shard {
                    if let Some(db) = db {
                        db.create(&article).await;
                    }
                } else if let Some(url) = continent_shard_url(&article.continent) {
                    let _ = client
                        .post(format!("{}/articles", url))
                        .json(&article)
                        .send()
                        .await;
                }
                Ok::<_, warp::Rejection>(
                    warp::reply::with_status(
                        "Article created",
                        warp::http::StatusCode::CREATED,
                    )
                    .into_response(),
                )
            },
        );

    // GET /articles/recent — used by newsletter_service and cache refresh
    let recent_route = warp::path!("articles" / "recent")
        .and(warp::get())
        .and(with(db.clone()))
        .and(trace_context_filter())
        .and_then(
            |db: Option<Arc<ArticleDatabase>>, _cx: opentelemetry::Context| {
                use tracing::Instrument;
                async move {
                    let since = now_unix().saturating_sub(14 * 24 * 3600);
                    let articles = if let Some(db) = db {
                        db.recent(since).await
                    } else {
                        Vec::new()
                    };
                    Ok::<_, warp::Rejection>(warp::reply::json(&articles).into_response())
                }
                .instrument(tracing::info_span!("get_recent_articles", otel.kind = "server"))
            },
        );

    // GET /articles/{id} — cache-first, then shard lookup
    let read_route = warp::path!("articles" / u64)
        .and(warp::get())
        .and(with(db.clone()))
        .and(with(cache.clone()))
        .and(with(shard_mode))
        .and(with(http_client.clone()))
        .and(trace_context_filter())
        .and_then(
            |id: u64,
             db: Option<Arc<ArticleDatabase>>,
             cache: Arc<ArticleCache>,
             is_shard: bool,
             client: Client,
             _cx: opentelemetry::Context| {
                use tracing::Instrument;
                async move {
                    if let Some(article) = cache.get(id).await {
                        return Ok::<_, warp::Rejection>(
                            warp::reply::json(&article).into_response(),
                        );
                    }
                    let article = if is_shard {
                        if let Some(db) = db {
                            db.read(id).await
                        } else {
                            None
                        }
                    } else {
                        fan_out_get(&client, id).await
                    };
                    match article {
                        Some(a) => Ok(warp::reply::json(&a).into_response()),
                        None => Ok(warp::reply::with_status(
                            "Not found",
                            warp::http::StatusCode::NOT_FOUND,
                        )
                        .into_response()),
                    }
                }
                .instrument(tracing::info_span!("get_article", otel.kind = "server"))
            },
        );

    // PUT /articles/{id}
    let update_route = warp::path!("articles" / u64)
        .and(warp::put())
        .and(with(db.clone()))
        .and(warp::body::json())
        .and_then(
            |id: u64, db: Option<Arc<ArticleDatabase>>, updated: Article| async move {
                let ok = if let Some(db) = db {
                    db.update(id, &updated).await
                } else {
                    false
                };
                if ok {
                    Ok::<_, warp::Rejection>(
                        warp::reply::with_status("Article updated", warp::http::StatusCode::OK)
                            .into_response(),
                    )
                } else {
                    Ok(warp::reply::with_status(
                        "Not found",
                        warp::http::StatusCode::NOT_FOUND,
                    )
                    .into_response())
                }
            },
        );

    // DELETE /articles/{id}
    let delete_route = warp::path!("articles" / u64)
        .and(warp::delete())
        .and(with(db.clone()))
        .and_then(|id: u64, db: Option<Arc<ArticleDatabase>>| async move {
            let ok = if let Some(db) = db {
                db.delete(id).await
            } else {
                false
            };
            if ok {
                Ok::<_, warp::Rejection>(
                    warp::reply::with_status("Article deleted", warp::http::StatusCode::OK)
                        .into_response(),
                )
            } else {
                Ok(warp::reply::with_status(
                    "Not found",
                    warp::http::StatusCode::NOT_FOUND,
                )
                .into_response())
            }
        });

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

    let routes = create_route
        .or(recent_route)
        .or(read_route)
        .or(update_route)
        .or(delete_route)
        .or(metrics_route);

    println!(
        "Article Service on port {port} (shard_mode={shard_mode}, continent={continent})"
    );
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
