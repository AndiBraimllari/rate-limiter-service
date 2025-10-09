## Rate Limiter Service - Async Rust

A very simple microservice that throttles incoming requests based on arrival time. It utilizes Semaphores for managing which
requests will make it through. Additionally, it can also simulate such throttling itself, simply run locally after
building and running with cargo:

```
curl "http://127.0.0.1:3030/flood?n=100&concurrency=30&target=proxy"
```
