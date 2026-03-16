mod telemetry;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Comment {
    id: u64,
    article_id: u64,
    content: String,
}

#[derive(Clone)]
struct State {
    client: Client,
    article_url: String,
    comment_url: String,
    subscriber_url: String,
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

const CSS: &str = r#"body{font-family:sans-serif;max-width:960px;margin:0 auto;padding:20px;background:#fafafa;color:#222}
h1{color:#c00;border-bottom:3px solid #c00;padding-bottom:8px}a{color:#c00;text-decoration:none}a:hover{text-decoration:underline}
.banner{background:#d4edda;border:1px solid #c3e6cb;padding:10px 16px;border-radius:4px;margin-bottom:20px}
.focus{background:#fff;border-left:5px solid #c00;padding:20px;margin-bottom:30px;box-shadow:0 2px 6px rgba(0,0,0,.08)}
.focus h2{margin-top:0}.meta{color:#888;font-size:.9em}
.articles{list-style:none;padding:0}.articles li{padding:10px 0;border-bottom:1px solid #eee}
.subscribe-box{background:#fff;padding:20px;margin-top:30px;box-shadow:0 2px 6px rgba(0,0,0,.08)}
input[type=email],input[type=text],textarea{padding:8px;border:1px solid #ddd;border-radius:4px;font-size:1em}
input[type=email]{width:280px}textarea{width:100%;box-sizing:border-box;min-height:80px}
button{padding:8px 18px;background:#c00;color:#fff;border:none;border-radius:4px;cursor:pointer;font-size:1em}
button:hover{background:#900}.comment{background:#fff;border-left:3px solid #ddd;padding:10px 14px;margin-bottom:10px}
nav{margin-bottom:20px}"#;

fn page_home(articles: &[Article], subscribed: bool) -> String {
    let banner = if subscribed {
        r#"<div class="banner">You are now subscribed to the newsletter!</div>"#
    } else {
        ""
    };
    let focus = articles.first().map_or_else(
        || "<p>No articles published yet.</p>".to_string(),
        |a| {
            format!(
                r#"<div class="focus"><h2><a href="/articles/{id}">{title}</a></h2>
<p class="meta">Continent: {continent}</p><p>{content}</p>
<a href="/articles/{id}">Read more &rarr;</a></div>"#,
                id = a.id,
                title = html_escape(&a.title),
                continent = html_escape(&a.continent),
                content = html_escape(&a.content),
            )
        },
    );
    let list: String = articles
        .iter()
        .skip(1)
        .take(9)
        .map(|a| {
            format!(
                r#"<li><a href="/articles/{id}">{title}</a> <span class="meta">({continent})</span></li>"#,
                id = a.id,
                title = html_escape(&a.title),
                continent = html_escape(&a.continent),
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>HappyHeadlines</title>
<style>{CSS}</style></head><body>
<h1>HappyHeadlines</h1>{banner}{focus}
<h3>More Headlines</h3><ul class="articles">{list}</ul>
<div class="subscribe-box"><h3>Subscribe to Newsletter</h3>
<form method="post" action="/subscribe">
<input type="email" name="email" placeholder="your@email.com" required>
&nbsp;<button type="submit">Subscribe</button></form></div>
</body></html>"#
    )
}

fn page_article(article: &Article, comments: &[Comment]) -> String {
    let comments_html: String = if comments.is_empty() {
        r#"<p class="meta">No comments yet.</p>"#.to_string()
    } else {
        comments
            .iter()
            .map(|c| {
                format!(
                    r#"<div class="comment"><p>{}</p></div>"#,
                    html_escape(&c.content)
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<title>{title} - HappyHeadlines</title><style>{CSS}</style></head><body>
<nav><a href="/">&larr; All Headlines</a></nav>
<h1>{title}</h1><p class="meta">Continent: {continent}</p>
<p>{content}</p><hr>
<h3>Comments</h3>{comments_html}
<h4>Post a Comment</h4>
<form method="post" action="/articles/{id}/comments">
<textarea name="content" placeholder="Write your comment..." required></textarea><br><br>
<button type="submit">Submit Comment</button></form>
</body></html>"#,
        title = html_escape(&article.title),
        continent = html_escape(&article.continent),
        content = html_escape(&article.content),
        id = article.id,
    )
}

fn with<T: Clone + Send + Sync + 'static>(
    val: T,
) -> impl Filter<Extract = (T,), Error = std::convert::Infallible> + Clone {
    warp::any().map(move || val.clone())
}

fn redirect(location: &str) -> impl Reply {
    warp::http::Response::builder()
        .status(303)
        .header("location", location.to_owned())
        .body(String::new())
        .unwrap()
}

fn trace_context_filter() -> impl warp::Filter<Extract = (opentelemetry::Context,), Error = warp::Rejection> + Clone {
    warp::header::optional::<String>("traceparent").map(|h: Option<String>| {
        use opentelemetry::propagation::TextMapPropagator;
        use opentelemetry_sdk::propagation::TraceContextPropagator;
        match h {
            Some(val) => {
                let mut map = std::collections::HashMap::new();
                map.insert("traceparent".to_string(), val);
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
    let _guard = telemetry::init_tracer("website");

    let port: u16 = env::var("WEBSITE_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8000);

    let state = Arc::new(State {
        client: Client::new(),
        article_url: env::var("ARTICLE_SERVICE_URL")
            .unwrap_or_else(|_| "http://nginx:3030".to_string()),
        comment_url: env::var("COMMENT_SERVICE_URL")
            .unwrap_or_else(|_| "http://comment_service:6060".to_string()),
        subscriber_url: env::var("SUBSCRIBER_SERVICE_URL")
            .unwrap_or_else(|_| "http://subscriber_service:9191".to_string()),
    });

    // GET / — homepage
    let home = warp::path::end()
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with(state.clone()))
        .and(trace_context_filter())
        .and_then(|params: HashMap<String, String>, s: Arc<State>, _cx: opentelemetry::Context| {
            async move {
                let subscribed = params.get("subscribed").map(|v| v == "1").unwrap_or(false);
                let articles: Vec<Article> = match inject_trace_headers(
                    s.client.get(format!("{}/articles/recent", s.article_url))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.unwrap_or_default(),
                    Err(_) => vec![],
                };
                let html = page_home(&articles, subscribed);
                Ok::<_, warp::Rejection>(
                    warp::reply::with_header(html, "content-type", "text/html; charset=utf-8")
                        .into_response(),
                )
            }
            .instrument(tracing::info_span!("home", otel.kind = "server"))
        });

    // GET /articles/{id}
    let article = warp::path!("articles" / u64)
        .and(warp::get())
        .and(with(state.clone()))
        .and(trace_context_filter())
        .and_then(|id: u64, s: Arc<State>, _cx: opentelemetry::Context| {
            async move {
                let article: Option<Article> = match inject_trace_headers(
                    s.client.get(format!("{}/articles/{}", s.article_url, id))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.ok(),
                    Err(_) => None,
                };
                let comments: Vec<Comment> = match inject_trace_headers(
                    s.client.get(format!("{}/articles/{}/comments", s.comment_url, id))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.unwrap_or_default(),
                    Err(_) => vec![],
                };
                let html = match &article {
                    Some(a) => page_article(a, &comments),
                    None => r#"<!DOCTYPE html><html><head><title>Not Found</title></head>
<body><h1>Article not found</h1><a href="/">Back to home</a></body></html>"#
                        .to_string(),
                };
                Ok::<_, warp::Rejection>(
                    warp::reply::with_header(html, "content-type", "text/html; charset=utf-8")
                        .into_response(),
                )
            }
            .instrument(tracing::info_span!("get_article", otel.kind = "server"))
        });

    // POST /articles/{id}/comments
    let post_comment = warp::path!("articles" / u64 / "comments")
        .and(warp::post())
        .and(with(state.clone()))
        .and(warp::body::form::<HashMap<String, String>>())
        .and(trace_context_filter())
        .and_then(|id: u64, s: Arc<State>, form: HashMap<String, String>, _cx: opentelemetry::Context| {
            async move {
                let content = form.get("content").cloned().unwrap_or_default();
                let _ = inject_trace_headers(
                    s.client
                        .post(format!("{}/articles/{}/comments", s.comment_url, id))
                        .json(&serde_json::json!({"id": 0u64, "article_id": id, "content": content}))
                )
                    .send()
                    .await;
                Ok::<_, warp::Rejection>(redirect(&format!("/articles/{}", id)).into_response())
            }
            .instrument(tracing::info_span!("post_comment", otel.kind = "server"))
        });

    // POST /subscribe
    let subscribe = warp::path("subscribe")
        .and(warp::post())
        .and(with(state.clone()))
        .and(warp::body::form::<HashMap<String, String>>())
        .and(trace_context_filter())
        .and_then(|s: Arc<State>, form: HashMap<String, String>, _cx: opentelemetry::Context| {
            async move {
                let email = form.get("email").cloned().unwrap_or_default();
                let _ = inject_trace_headers(
                    s.client
                        .post(format!("{}/subscribers", s.subscriber_url))
                        .json(&serde_json::json!({"email": email}))
                )
                    .send()
                    .await;
                Ok::<_, warp::Rejection>(redirect("/?subscribed=1").into_response())
            }
            .instrument(tracing::info_span!("subscribe", otel.kind = "server"))
        });

    let routes = home.or(article).or(post_comment).or(subscribe);

    println!("Website running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
