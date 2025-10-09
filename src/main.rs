use futures::stream::{self, StreamExt};
use serde::Serialize;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;
use warp::{Filter, Reply, http::StatusCode};

#[derive(Serialize)]
struct Summary {
    total: usize,
    success: usize,
    throttled: usize,
    errors: usize,
    elapsed_ms: u128,
}

#[tokio::main]
async fn main() {
    let backend_capacity = 5usize;
    let backend_sema = Arc::new(Semaphore::new(backend_capacity));

    let backend_filter = {
        let sema = backend_sema.clone();
        warp::path("backend")
            .and(warp::get())
            .and_then(move || handle_backend(sema.clone()))
    };

    let proxy = warp::path("proxy").and(warp::get()).and_then(handle_proxy);

    let flood = warp::path("flood")
        .and(warp::get())
        .and(warp::query::<std::collections::HashMap<String, String>>())
        .and_then(handle_flood);

    let routes = backend_filter.or(proxy).or(flood);

    println!("Server running at http://127.0.0.1:3030");
    warp::serve(routes).run(([127, 0, 0, 1], 3030)).await;
}

async fn handle_backend(sema: Arc<Semaphore>) -> Result<Box<dyn Reply>, Infallible> {
    match sema.try_acquire() {
        Ok(permit) => {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            drop(permit);
            let r = warp::reply::with_status("OK", StatusCode::OK);
            Ok(Box::new(r))
        }
        Err(_) => {
            let r = warp::reply::with_status("Throttled", StatusCode::TOO_MANY_REQUESTS);
            let r = warp::reply::with_header(r, "Retry-After", "1");
            Ok(Box::new(r))
        }
    }
}

async fn handle_proxy() -> Result<Box<dyn Reply>, Infallible> {
    let client = reqwest::Client::new();
    let res = client.get("http://127.0.0.1:3030/backend").send().await;

    match res {
        Ok(resp) => {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let reply = warp::reply::with_status(body, status);
            Ok(Box::new(reply))
        }
        Err(e) => {
            eprintln!("proxy: request error: {}", e);
            let reply =
                warp::reply::with_status("Proxy error contacting backend", StatusCode::BAD_GATEWAY);
            Ok(Box::new(reply))
        }
    }
}

async fn handle_flood(
    q: std::collections::HashMap<String, String>,
) -> Result<impl warp::Reply, Infallible> {
    let n: usize = q.get("n").and_then(|s| s.parse().ok()).unwrap_or(100);
    let concurrency: usize = q
        .get("concurrency")
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    let target = q.get("target").map(|s| s.as_str()).unwrap_or("proxy");

    let client = reqwest::Client::new();
    let url = match target {
        "backend" => "http://127.0.0.1:3030/backend",
        _ => "http://127.0.0.1:3030/proxy",
    }
    .to_string();

    let start = Instant::now();

    let results = stream::iter(0..n)
        .map(|_| {
            let client = client.clone();
            let url = url.clone();
            async move {
                match client.get(&url).send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        if status == StatusCode::OK {
                            Ok::<_, reqwest::Error>(("ok", status))
                        } else if status == StatusCode::TOO_MANY_REQUESTS {
                            Ok(("throttled", status))
                        } else {
                            Ok(("error_status", status))
                        }
                    }
                    Err(e) => Err(e),
                }
            }
        })
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;

    let elapsed_ms = start.elapsed().as_millis();
    let mut success = 0usize;
    let mut throttled = 0usize;
    let mut errors = 0usize;

    for r in results {
        match r {
            Ok(("ok", _)) => success += 1,
            Ok(("throttled", _)) => throttled += 1,
            Ok(("error_status", _)) => errors += 1,
            Err(_) => errors += 1,
            _ => errors += 1,
        }
    }

    let summary = Summary {
        total: n,
        success,
        throttled,
        errors,
        elapsed_ms,
    };

    Ok(warp::reply::json(&summary))
}
