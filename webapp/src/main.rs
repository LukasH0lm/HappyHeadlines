mod telemetry;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::Instrument;
use warp::Filter;
use warp::Reply;

#[derive(Debug, Deserialize, Serialize, Clone)]
struct Draft {
    id: u64,
    title: String,
    content: String,
    continent: String,
}

#[derive(Clone)]
struct State {
    client: Client,
    draft_url: String,
    publisher_url: String,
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

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

const CSS: &str = r#"body{font-family:sans-serif;max-width:960px;margin:0 auto;padding:20px;background:#fafafa;color:#222}
h1{color:#1a1a6e;border-bottom:3px solid #1a1a6e;padding-bottom:8px}a{color:#1a1a6e;text-decoration:none}a:hover{text-decoration:underline}
.banner{background:#d4edda;border:1px solid #c3e6cb;padding:10px 16px;border-radius:4px;margin-bottom:20px}
.error{background:#f8d7da;border:1px solid #f5c6cb;padding:10px 16px;border-radius:4px;margin-bottom:20px}
table{width:100%;border-collapse:collapse;background:#fff;box-shadow:0 2px 6px rgba(0,0,0,.08)}
th{background:#1a1a6e;color:#fff;padding:10px 14px;text-align:left}
td{padding:10px 14px;border-bottom:1px solid #eee}tr:hover td{background:#f0f4ff}
input[type=text],textarea,select{padding:8px;border:1px solid #ddd;border-radius:4px;font-size:1em;width:100%;box-sizing:border-box}
textarea{min-height:120px}label{display:block;margin:12px 0 4px;font-weight:bold}
button,.btn{padding:8px 18px;background:#1a1a6e;color:#fff;border:none;border-radius:4px;cursor:pointer;font-size:1em;margin-right:6px}
button:hover,.btn:hover{background:#0d0d4a}.btn-danger{background:#c00}.btn-danger:hover{background:#900}
.btn-success{background:#28a745}.btn-success:hover{background:#1e7e34}
.form-box{background:#fff;padding:24px;box-shadow:0 2px 6px rgba(0,0,0,.08)}
nav{margin-bottom:20px}"#;

fn continent_options(selected: &str) -> String {
    CONTINENTS
        .iter()
        .map(|c| {
            let sel = if *c == selected { " selected" } else { "" };
            format!(r#"<option value="{c}"{sel}>{c}</option>"#)
        })
        .collect()
}

fn page_draft_list(drafts: &[Draft], notice: Option<&str>) -> String {
    let banner = match notice {
        Some("published") => r#"<div class="banner">Article published successfully!</div>"#,
        Some("rejected") => r#"<div class="error">Article was rejected (contains profanity).</div>"#,
        _ => "",
    };
    let rows: String = if drafts.is_empty() {
        r#"<tr><td colspan="4" style="text-align:center;color:#888">No drafts yet.</td></tr>"#
            .to_string()
    } else {
        drafts
            .iter()
            .map(|d| {
                format!(
                    r#"<tr>
<td>{id}</td>
<td><a href="/drafts/{id}/edit">{title}</a></td>
<td>{continent}</td>
<td>
  <form method="post" action="/drafts/{id}/publish" style="display:inline">
    <button type="submit" class="btn-success">Publish</button>
  </form>
  &nbsp;<a href="/drafts/{id}/edit" class="btn">Edit</a>
</td></tr>"#,
                    id = d.id,
                    title = html_escape(&d.title),
                    continent = html_escape(&d.continent),
                )
            })
            .collect()
    };
    format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Webapp - Drafts</title>
<style>{CSS}</style></head><body>
<h1>HappyHeadlines Publisher</h1>{banner}
<p><a href="/drafts/new" class="btn">+ New Draft</a></p>
<table><thead><tr><th>ID</th><th>Title</th><th>Continent</th><th>Actions</th></tr></thead>
<tbody>{rows}</tbody></table>
</body></html>"#
    )
}

fn page_draft_form(draft: Option<&Draft>, action: &str, title: &str) -> String {
    let (title_val, content_val, continent_val) = draft.map_or(
        (String::new(), String::new(), "global".to_string()),
        |d| (html_escape(&d.title), html_escape(&d.content), d.continent.clone()),
    );
    format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>{title} - Webapp</title>
<style>{CSS}</style></head><body>
<nav><a href="/">&larr; Back to Drafts</a></nav>
<h1>{title}</h1>
<div class="form-box">
<form method="post" action="{action}">
<label>Title</label><input type="text" name="title" value="{title_val}" required>
<label>Continent</label>
<select name="continent">{continent_options}</select>
<label>Content</label><textarea name="content" required>{content_val}</textarea>
<br><br>
<button type="submit">Save Draft</button>
<a href="/" class="btn btn-danger">Cancel</a>
</form></div>
</body></html>"#,
        continent_options = continent_options(&continent_val),
        title_val = title_val,
        content_val = content_val,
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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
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
    let _guard = telemetry::init_tracer("webapp");

    let port: u16 = env::var("WEBAPP_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8001);

    let state = Arc::new(State {
        client: Client::new(),
        draft_url: env::var("DRAFT_SERVICE_URL")
            .unwrap_or_else(|_| "http://draft_service:7070".to_string()),
        publisher_url: env::var("PUBLISHER_SERVICE_URL")
            .unwrap_or_else(|_| "http://publisher_service:8080".to_string()),
    });

    // GET / — draft list
    let list = warp::path::end()
        .and(warp::get())
        .and(warp::query::<HashMap<String, String>>())
        .and(with(state.clone()))
        .and(trace_context_filter())
        .and_then(|params: HashMap<String, String>, s: Arc<State>, _cx: opentelemetry::Context| {
            async move {
                let notice = params.get("notice").map(|v| v.as_str()).and_then(|v| {
                    if v == "published" || v == "rejected" {
                        Some(v)
                    } else {
                        None
                    }
                });
                let drafts: Vec<Draft> = match inject_trace_headers(
                    s.client.get(format!("{}/drafts", s.draft_url))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.unwrap_or_default(),
                    Err(_) => vec![],
                };
                let html = page_draft_list(&drafts, notice);
                Ok::<_, warp::Rejection>(
                    warp::reply::with_header(html, "content-type", "text/html; charset=utf-8")
                        .into_response(),
                )
            }
            .instrument(tracing::info_span!("list_drafts", otel.kind = "server"))
        });

    // GET /drafts/new
    let new_form = warp::path!("drafts" / "new")
        .and(warp::get())
        .map(|| {
            let html = page_draft_form(None, "/drafts", "New Draft");
            warp::reply::with_header(html, "content-type", "text/html; charset=utf-8")
                .into_response()
        });

    // POST /drafts — create draft
    let create = warp::path("drafts")
        .and(warp::path::end())
        .and(warp::post())
        .and(with(state.clone()))
        .and(warp::body::form::<HashMap<String, String>>())
        .and(trace_context_filter())
        .and_then(|s: Arc<State>, form: HashMap<String, String>, _cx: opentelemetry::Context| {
            async move {
                let id = now_secs();
                let draft = Draft {
                    id,
                    title: form.get("title").cloned().unwrap_or_default(),
                    content: form.get("content").cloned().unwrap_or_default(),
                    continent: form
                        .get("continent")
                        .cloned()
                        .unwrap_or_else(|| "global".to_string()),
                };
                let _ = inject_trace_headers(
                    s.client
                        .post(format!("{}/drafts", s.draft_url))
                        .json(&draft)
                )
                    .send()
                    .await;
                Ok::<_, warp::Rejection>(redirect("/").into_response())
            }
            .instrument(tracing::info_span!("create_draft", otel.kind = "server"))
        });

    // GET /drafts/{id}/edit
    let edit_form = warp::path!("drafts" / u64 / "edit")
        .and(warp::get())
        .and(with(state.clone()))
        .and(trace_context_filter())
        .and_then(|id: u64, s: Arc<State>, _cx: opentelemetry::Context| {
            async move {
                let draft: Option<Draft> = match inject_trace_headers(
                    s.client.get(format!("{}/drafts/{}", s.draft_url, id))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.ok(),
                    Err(_) => None,
                };
                let html = match &draft {
                    Some(d) => page_draft_form(
                        Some(d),
                        &format!("/drafts/{}/update", id),
                        "Edit Draft",
                    ),
                    None => r#"<!DOCTYPE html><html><body><h1>Draft not found</h1>
<a href="/">Back</a></body></html>"#
                        .to_string(),
                };
                Ok::<_, warp::Rejection>(
                    warp::reply::with_header(html, "content-type", "text/html; charset=utf-8")
                        .into_response(),
                )
            }
            .instrument(tracing::info_span!("edit_draft", otel.kind = "server"))
        });

    // POST /drafts/{id}/update
    let update = warp::path!("drafts" / u64 / "update")
        .and(warp::post())
        .and(with(state.clone()))
        .and(warp::body::form::<HashMap<String, String>>())
        .and(trace_context_filter())
        .and_then(|id: u64, s: Arc<State>, form: HashMap<String, String>, _cx: opentelemetry::Context| {
            async move {
                let body = serde_json::json!({
                    "title": form.get("title").cloned().unwrap_or_default(),
                    "content": form.get("content").cloned().unwrap_or_default(),
                    "continent": form.get("continent").cloned().unwrap_or_else(|| "global".to_string()),
                });
                let _ = inject_trace_headers(
                    s.client
                        .put(format!("{}/drafts/{}", s.draft_url, id))
                        .json(&body)
                )
                    .send()
                    .await;
                Ok::<_, warp::Rejection>(redirect("/").into_response())
            }
            .instrument(tracing::info_span!("update_draft", otel.kind = "server"))
        });

    // POST /drafts/{id}/publish
    let publish = warp::path!("drafts" / u64 / "publish")
        .and(warp::post())
        .and(with(state.clone()))
        .and(trace_context_filter())
        .and_then(|id: u64, s: Arc<State>, _cx: opentelemetry::Context| {
            async move {
                let draft: Option<Draft> = match inject_trace_headers(
                    s.client.get(format!("{}/drafts/{}", s.draft_url, id))
                )
                    .send()
                    .await
                {
                    Ok(r) => r.json().await.ok(),
                    Err(_) => None,
                };
                let location = match draft {
                    None => "/?notice=rejected".to_string(),
                    Some(d) => {
                        let article = serde_json::json!({
                            "id": d.id,
                            "title": d.title,
                            "content": d.content,
                            "continent": d.continent,
                            "created_at": now_secs(),
                        });
                        let result = inject_trace_headers(
                            s.client
                                .post(format!("{}/publish", s.publisher_url))
                                .json(&article)
                        )
                            .send()
                            .await;
                        match result {
                            Ok(r) if r.status().is_success() => "/?notice=published".to_string(),
                            _ => "/?notice=rejected".to_string(),
                        }
                    }
                };
                Ok::<_, warp::Rejection>(redirect(&location).into_response())
            }
            .instrument(tracing::info_span!("publish_draft", otel.kind = "server"))
        });

    let routes = list
        .or(new_form)
        .or(create)
        .or(edit_form)
        .or(update)
        .or(publish);

    println!("Webapp running on port {port}");
    warp::serve(routes).run(([0, 0, 0, 0], port)).await;
}
