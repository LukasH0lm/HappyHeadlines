mod telemetry;

use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::collections::HashSet;
use std::env;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};
use warp::Filter;

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckRequest {
    text: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckResponse {
    contains_profanity: bool,
}

#[derive(Debug, Deserialize)]
struct WordRequest {
    word: String,
}

struct ProfanityDatabase {
    pool: PgPool,
    words: RwLock<HashSet<String>>,
}

impl ProfanityDatabase {
    fn new(pool: PgPool, words: HashSet<String>) -> Self {
        ProfanityDatabase {
            pool,
            words: RwLock::new(words),
        }
    }

    async fn contains_profanity(&self, text: &str) -> bool {
        let words = self.words.read().await;
        text.split_whitespace()
            .any(|word| words.contains(&word.to_lowercase()))
    }
}

async fn check_profanity(
    profanity_db: Arc<ProfanityDatabase>,
    body: ProfanityCheckRequest,
) -> Result<impl warp::Reply, warp::Rejection> {
    let contains_profanity = profanity_db.contains_profanity(&body.text).await;
    Ok(warp::reply::json(&ProfanityCheckResponse {
        contains_profanity,
    }))
}

async fn list_words(db: Arc<ProfanityDatabase>) -> Result<impl warp::Reply, warp::Rejection> {
    let mut words: Vec<String> = db.words.read().await.iter().cloned().collect();
    words.sort();
    Ok(warp::reply::json(&words))
}

async fn add_word(
    db: Arc<ProfanityDatabase>,
    body: WordRequest,
) -> Result<impl warp::Reply, warp::Rejection> {
    let w = body.word.to_lowercase();
    match sqlx::query("INSERT INTO profanity_words (word) VALUES ($1) ON CONFLICT DO NOTHING")
        .bind(&w)
        .execute(&db.pool)
        .await
    {
        Ok(_) => {
            db.words.write().await.insert(w);
            Ok(warp::reply::with_status("", warp::http::StatusCode::CREATED))
        }
        Err(e) => {
            eprintln!("Failed to insert profanity word '{w}': {e}");
            Ok(warp::reply::with_status(
                "",
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

async fn remove_word(
    db: Arc<ProfanityDatabase>,
    word: String,
) -> Result<impl warp::Reply, warp::Rejection> {
    let w = word.to_lowercase();
    match sqlx::query("DELETE FROM profanity_words WHERE word = $1")
        .bind(&w)
        .execute(&db.pool)
        .await
    {
        Ok(result) if result.rows_affected() == 0 => Ok(warp::reply::with_status(
            "",
            warp::http::StatusCode::NOT_FOUND,
        )),
        Ok(_) => {
            db.words.write().await.remove(&w);
            Ok(warp::reply::with_status(
                "",
                warp::http::StatusCode::NO_CONTENT,
            ))
        }
        Err(e) => {
            eprintln!("Failed to delete profanity word '{w}': {e}");
            Ok(warp::reply::with_status(
                "",
                warp::http::StatusCode::INTERNAL_SERVER_ERROR,
            ))
        }
    }
}

fn with_db(
    db: Arc<ProfanityDatabase>,
) -> impl Filter<Extract = (Arc<ProfanityDatabase>,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || db.clone())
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

async fn connect_postgres(url: &str) -> PgPool {
    loop {
        match PgPool::connect(url).await {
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

const SEED_WORDS: &[&str] = &[
    "damn", "hell", "crap", "ass", "bastard", "bitch", "shit", "fuck", "piss", "cunt",
];

#[tokio::main]
async fn main() {
    let _guard = telemetry::init_tracer("profanity_service");

    let port: u16 = env::var("PROFANITY_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5050);

    let database_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@postgres_profanity:5432/profanity".to_string());

    let pool = connect_postgres(&database_url).await;

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS profanity_words (word TEXT PRIMARY KEY)",
    )
    .execute(&pool)
    .await
    .expect("Failed to create profanity_words table");

    for word in SEED_WORDS {
        sqlx::query(
            "INSERT INTO profanity_words (word) VALUES ($1) ON CONFLICT DO NOTHING",
        )
        .bind(word)
        .execute(&pool)
        .await
        .expect("Failed to seed profanity word");
    }

    let words: HashSet<String> = sqlx::query("SELECT word FROM profanity_words")
        .fetch_all(&pool)
        .await
        .expect("Failed to load profanity words")
        .into_iter()
        .map(|r| r.get::<String, _>("word"))
        .collect();

    println!("Loaded {} profanity words from DB.", words.len());
    let profanity_db = Arc::new(ProfanityDatabase::new(pool, words));

    let check_profanity_route = warp::path("profanity")
        .and(warp::post())
        .and(with_db(profanity_db.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(
            |profanity_db: Arc<ProfanityDatabase>,
             body: ProfanityCheckRequest,
             _cx: opentelemetry::Context| {
                use tracing::Instrument;
                check_profanity(profanity_db, body)
                    .instrument(tracing::info_span!("check_profanity", otel.kind = "server"))
            },
        );

    let list_route = warp::path!("profanity" / "words")
        .and(warp::get())
        .and(with_db(profanity_db.clone()))
        .and(trace_context_filter())
        .and_then(
            |db: Arc<ProfanityDatabase>, _cx: opentelemetry::Context| {
                use tracing::Instrument;
                list_words(db)
                    .instrument(tracing::info_span!("list_words", otel.kind = "server"))
            },
        );

    let add_route = warp::path!("profanity" / "words")
        .and(warp::post())
        .and(with_db(profanity_db.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(
            |db: Arc<ProfanityDatabase>,
             body: WordRequest,
             _cx: opentelemetry::Context| {
                use tracing::Instrument;
                add_word(db, body)
                    .instrument(tracing::info_span!("add_word", otel.kind = "server"))
            },
        );

    let delete_route = warp::path!("profanity" / "words" / String)
        .and(warp::delete())
        .and(with_db(profanity_db.clone()))
        .and(trace_context_filter())
        .and_then(
            |word: String, db: Arc<ProfanityDatabase>, _cx: opentelemetry::Context| {
                use tracing::Instrument;
                remove_word(db, word)
                    .instrument(tracing::info_span!("remove_word", otel.kind = "server"))
            },
        );

    let routes = check_profanity_route
        .or(list_route)
        .or(add_route)
        .or(delete_route);

    println!("Profanity Service running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
