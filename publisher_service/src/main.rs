mod telemetry;

use lapin::{
    options::{BasicPublishOptions, QueueDeclareOptions},
    types::FieldTable,
    BasicProperties, Connection, ConnectionProperties,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::env;
use std::sync::Arc;
use tracing::Instrument;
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

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckRequest {
    text: String,
}

#[derive(Debug, Deserialize, Serialize)]
struct ProfanityCheckResponse {
    contains_profanity: bool,
}

struct PublisherService {
    http_client: Client,
    profanity_service_url: String,
    rabbitmq_url: String,
}

impl PublisherService {
    fn new(profanity_service_url: String, rabbitmq_url: String) -> Self {
        PublisherService {
            http_client: Client::new(),
            profanity_service_url,
            rabbitmq_url,
        }
    }

    async fn publish(&self, article: Article) -> Result<(), String> {
        // Check profanity on combined title + content
        let text = format!("{} {}", article.title, article.content);
        let resp = inject_trace_headers(
            self.http_client
                .post(&self.profanity_service_url)
                .json(&ProfanityCheckRequest { text }),
        )
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json::<ProfanityCheckResponse>()
        .await
        .map_err(|e| e.to_string())?;

        if resp.contains_profanity {
            return Err("Article contains profanity".into());
        }

        // Publish clean article to RabbitMQ articles queue
        let conn = Connection::connect(&self.rabbitmq_url, ConnectionProperties::default())
            .await
            .map_err(|e| e.to_string())?;
        let channel = conn.create_channel().await.map_err(|e| e.to_string())?;
        channel
            .queue_declare(
                "articles",
                QueueDeclareOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|e| e.to_string())?;

        let payload = serde_json::to_vec(&article).map_err(|e| e.to_string())?;
        channel
            .basic_publish(
                "",
                "articles",
                BasicPublishOptions::default(),
                &payload,
                BasicProperties::default(),
            )
            .await
            .map_err(|e| e.to_string())?;

        Ok(())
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

#[tokio::main]
async fn main() {
    let _guard = telemetry::init_tracer("publisher_service");

    let port: u16 = env::var("PUBLISHER_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8080);

    let profanity_service_url = env::var("PROFANITY_SERVICE_URL")
        .unwrap_or_else(|_| "http://profanity_service:5050/profanity".to_string());
    let rabbitmq_url = env::var("RABBITMQ_URL")
        .unwrap_or_else(|_| "amqp://guest:guest@rabbitmq:5672/%2f".to_string());

    let service = Arc::new(PublisherService::new(profanity_service_url, rabbitmq_url));

    // POST /publish — profanity-check then enqueue to RabbitMQ
    let publish_route = warp::path("publish")
        .and(warp::post())
        .and(with(service.clone()))
        .and(warp::body::json())
        .and(trace_context_filter())
        .and_then(|service: Arc<PublisherService>, article: Article, _cx: opentelemetry::Context| {
            async move {
                match service.publish(article).await {
                    Ok(()) => Ok::<_, warp::Rejection>(
                        warp::reply::with_status(
                            "Article published",
                            warp::http::StatusCode::CREATED,
                        )
                        .into_response(),
                    ),
                    Err(e) => Ok::<_, warp::Rejection>(
                        warp::reply::with_status(e, warp::http::StatusCode::BAD_REQUEST)
                            .into_response(),
                    ),
                }
            }
            .instrument(tracing::info_span!("publish", otel.kind = "server"))
        });

    println!("Publisher Service running on port {port}");
    warp::serve(publish_route).run(([0, 0, 0, 0], port)).await;
}
