mod telemetry;

use futures_lite::stream::StreamExt;
use lapin::{
    options::{BasicAckOptions, BasicConsumeOptions, QueueDeclareOptions},
    types::FieldTable,
    Connection, ConnectionProperties,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::env;
use tokio::time::{sleep, Duration};
use tracing::Instrument;
use warp::Filter;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Article {
    id: u64,
    title: String,
    content: String,
    continent: String,
    created_at: u64,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Subscriber {
    id: u64,
    email: String,
    active: bool,
    #[serde(default = "default_continent")]
    continent: String,
}

fn default_continent() -> String {
    "global".to_string()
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

async fn send_newsletter(
    client: &Client,
    article_service_url: &str,
    subscriber_service_url: &str,
) {
    let articles: Vec<Article> = match inject_trace_headers(
        client.get(format!("{}/articles/recent", article_service_url)),
    )
    .send()
    .await
    {
        Ok(resp) => resp.json().await.unwrap_or_default(),
        Err(e) => {
            eprintln!("Failed to fetch articles: {e}");
            return;
        }
    };

    let subscribers: Vec<Subscriber> = match inject_trace_headers(
        client.get(format!("{}/subscribers", subscriber_service_url)),
    )
    .send()
    .await
    {
        Ok(resp) => resp.json().await.unwrap_or_default(),
        Err(e) => {
            eprintln!("Failed to fetch subscribers: {e}");
            return;
        }
    };

    if articles.is_empty() {
        println!("No recent articles to send in newsletter.");
        return;
    }

    for sub in &subscribers {
        let relevant: Vec<&Article> = articles
            .iter()
            .filter(|a| sub.continent == "global" || a.continent == sub.continent)
            .collect();

        if relevant.is_empty() {
            println!("No relevant articles for {} (continent={})", sub.email, sub.continent);
            continue;
        }

        let titles: Vec<&str> = relevant.iter().map(|a| a.title.as_str()).collect();
        println!(
            "Sending newsletter to {} (continent={}): {}",
            sub.email,
            sub.continent,
            titles.join(", ")
        );
    }
}

async fn connect_rabbitmq(url: &str) -> lapin::Channel {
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
    let _guard = telemetry::init_tracer("newsletter_service");

    let port: u16 = env::var("NEWSLETTER_SERVICE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9090);

    let article_service_url = env::var("ARTICLE_SERVICE_URL")
        .unwrap_or_else(|_| "http://nginx:3030".to_string());
    let subscriber_service_url = env::var("SUBSCRIBER_SERVICE_URL")
        .unwrap_or_else(|_| "http://subscriber_service:9191".to_string());

    let interval_secs: u64 = env::var("NEWSLETTER_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(86400);

    let rabbitmq_url = env::var("RABBITMQ_URL")
        .unwrap_or_else(|_| "amqp://guest:guest@rabbitmq:5672/%2f".to_string());

    let channel = connect_rabbitmq(&rabbitmq_url).await;

    // Background task: consume from subscribers queue and log new subscriber events
    tokio::spawn(async move {
        let mut consumer = channel
            .basic_consume(
                "subscribers",
                "newsletter_service",
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await
            .expect("Failed to start subscriber queue consumer");

        while let Some(delivery) = consumer.next().await {
            match delivery {
                Ok(delivery) => {
                    if let Ok(sub) = serde_json::from_slice::<Subscriber>(&delivery.data) {
                        println!(
                            "new subscriber event: email={} continent={}",
                            sub.email, sub.continent
                        );
                    }
                    let _ = delivery.ack(BasicAckOptions::default()).await;
                }
                Err(e) => eprintln!("Error consuming subscriber message: {e}"),
            }
        }
    });

    let client = Client::new();

    // Background task: send newsletters on the configured interval
    tokio::spawn(async move {
        loop {
            send_newsletter(&client, &article_service_url, &subscriber_service_url)
                .instrument(tracing::info_span!("newsletter_send", otel.kind = "consumer"))
                .await;
            sleep(Duration::from_secs(interval_secs)).await;
        }
    });

    let health_route = warp::path("health").and(warp::get()).map(|| "OK");

    println!("Newsletter Service running on port {port} (interval={interval_secs}s)");
    warp::serve(health_route).run(([0, 0, 0, 0], port)).await;
}
