mod telemetry;

use lapin::{
    options::{BasicPublishOptions, QueueDeclareOptions},
    types::FieldTable,
    BasicProperties, Channel, Connection, ConnectionProperties,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::env;
use std::sync::Arc;
use tokio::time::{sleep, Duration};
use tracing::Instrument;
use warp::Filter;
use warp::Reply;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Subscriber {
    id: u64,
    email: String,
    active: bool,
    continent: String,
}

#[derive(Debug, Deserialize)]
struct AddSubscriberRequest {
    email: String,
    #[serde(default = "default_continent")]
    continent: String,
}

fn default_continent() -> String {
    "global".to_string()
}

struct SubscriberRepository {
    pool: PgPool,
}

impl SubscriberRepository {
    async fn new(pool: PgPool) -> Self {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS subscribers (
                id        BIGSERIAL PRIMARY KEY,
                email     TEXT    NOT NULL UNIQUE,
                active    BOOLEAN NOT NULL DEFAULT TRUE,
                continent TEXT    NOT NULL DEFAULT 'global'
            )",
        )
        .execute(&pool)
        .await
        .expect("Failed to create subscribers table");
        SubscriberRepository { pool }
    }

    async fn add(&self, email: &str, continent: &str) -> Option<Subscriber> {
        let row = sqlx::query(
            "INSERT INTO subscribers (email, continent) VALUES ($1, $2)
             ON CONFLICT (email) DO UPDATE SET active = TRUE
             RETURNING id, email, active, continent",
        )
        .bind(email)
        .bind(continent)
        .fetch_one(&self.pool)
        .await
        .ok()?;

        Some(Subscriber {
            id: row.get::<i64, _>("id") as u64,
            email: row.get("email"),
            active: row.get("active"),
            continent: row.get("continent"),
        })
    }

    async fn list_active(&self) -> Vec<Subscriber> {
        sqlx::query(
            "SELECT id, email, active, continent FROM subscribers WHERE active = TRUE ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|r| Subscriber {
            id: r.get::<i64, _>("id") as u64,
            email: r.get("email"),
            active: r.get("active"),
            continent: r.get("continent"),
        })
        .collect()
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

async fn connect_rabbitmq(url: &str) -> Channel {
    loop {
        match Connection::connect(url, ConnectionProperties::default()).await {
            Ok(conn) => match conn.create_channel().await {
                Ok(channel) => {
                    channel
                        .queue_declare(
                            "subscribers",
                            QueueDeclareOptions::default(),
                            FieldTable::default(),
                        )
                        .await
                        .expect("Failed to declare subscribers queue");
                    println!("Connected to RabbitMQ.");
                    return channel;
                }
                Err(e) => {
                    eprintln!("Failed to create RabbitMQ channel: {e} — retrying in 2s");
                    sleep(Duration::from_secs(2)).await;
                }
            },
            Err(e) => {
                eprintln!("RabbitMQ not ready: {e} — retrying in 2s");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let _guard = telemetry::init_tracer("subscriber_service");

    let port: u16 = env::var("SUBSCRIBER_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9191);

    let database_url =
        env::var("DATABASE_URL").expect("DATABASE_URL must be set for subscriber_service");
    let pool = connect_postgres(&database_url).await;
    let repo = Arc::new(SubscriberRepository::new(pool).await);

    let rabbitmq_url = env::var("RABBITMQ_URL")
        .unwrap_or_else(|_| "amqp://guest:guest@rabbitmq:5672/%2f".to_string());
    let channel = Arc::new(connect_rabbitmq(&rabbitmq_url).await);

    // POST /subscribers
    let add_route = warp::path("subscribers")
        .and(warp::post())
        .and(with(repo.clone()))
        .and(with(channel.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(
            |repo: Arc<SubscriberRepository>,
             channel: Arc<Channel>,
             req: AddSubscriberRequest,
             _cx: opentelemetry::Context| {
                async move {
                    match repo.add(&req.email, &req.continent).await {
                        Some(s) => {
                            let payload = serde_json::to_vec(&s).unwrap_or_default();
                            let _ = channel
                                .basic_publish(
                                    "",
                                    "subscribers",
                                    BasicPublishOptions::default(),
                                    &payload,
                                    BasicProperties::default(),
                                )
                                .await;
                            Ok::<_, warp::Rejection>(
                                warp::reply::with_status(
                                    warp::reply::json(&s),
                                    warp::http::StatusCode::CREATED,
                                )
                                .into_response(),
                            )
                        }
                        None => Ok(warp::reply::with_status(
                            "Failed to add subscriber",
                            warp::http::StatusCode::INTERNAL_SERVER_ERROR,
                        )
                        .into_response()),
                    }
                }
                .instrument(tracing::info_span!("subscribe", otel.kind = "server"))
            },
        );

    // GET /subscribers — active only
    let list_route = warp::path("subscribers")
        .and(warp::get())
        .and(with(repo.clone()))
        .and_then(|repo: Arc<SubscriberRepository>| async move {
            Ok::<_, warp::Rejection>(
                warp::reply::json(&repo.list_active().await).into_response(),
            )
        });

    let routes = add_route.or(list_route);

    println!("Subscriber Service running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
