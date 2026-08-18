# Solution

## What was broken and why

The service had a concurrency issue in the in-memory statistics cache.

The cache stored per-account statistics in a Go map. Multiple webhook requests can be processed concurrently, so `Record()` could modify the map while another goroutine was reading or modifying it. Go maps are not safe for concurrent access, which could result in race detector failures or runtime failures such as concurrent map writes.

I fixed this by protecting the cache with a `sync.RWMutex`. Read operations use `RLock()`/`RUnlock()`, while updates use `Lock()`/`Unlock()`.

The cache also originally started empty after every process restart. Although the durable statistics were stored in PostgreSQL in the `account_stats` table, those values were not automatically restored into the in-memory cache.

I added startup hydration so the service loads the durable account statistics from PostgreSQL before the HTTP server starts. This ensures that restarting the service does not reset the statistics visible through the in-memory cache.

I also added tests covering normal accumulation, unknown accounts, concurrent updates, and restoring statistics into the cache.

## Deduplication strategy

The service uses the webhook event ID as the idempotency key.

The event is persisted using a unique event ID, with the database enforcing uniqueness. The insert uses conflict handling so that the same event cannot be persisted multiple times.

This makes deduplication safe even when multiple requests containing the same webhook arrive concurrently. The database constraint is the final source of truth rather than relying only on an in-memory check.

The durable event record therefore prevents duplicate webhook deliveries from being processed as separate events.

## Scaling to 10,000 webhooks/second

To scale the service to 10,000 webhooks per second, I would keep the HTTP ingestion path lightweight and avoid performing unnecessary synchronous work during the request.

The service can accept and validate the webhook, persist the required event information, and move heavier processing to asynchronous workers.

PostgreSQL connection pooling should be configured appropriately and the database should be monitored for connection, CPU, I/O, and query latency bottlenecks. Redis can be used for workloads that benefit from fast shared state or coordination.

The HTTP service itself should be horizontally scalable by running multiple instances behind a load balancer. Since deduplication is backed by durable database constraints rather than process-local state, multiple instances can safely process requests concurrently.

For sustained 10,000-webhook/second traffic, I would also consider a durable message broker such as Kafka between ingestion and downstream processing. This would allow the HTTP layer to absorb traffic spikes while independent consumers process events at a controlled rate.

I would additionally monitor request latency, throughput, error rates, database utilization, queue/consumer lag, and duplicate delivery rates.

If the service needed further hardening, I would next add load testing at the target throughput, more detailed observability/metrics, failure recovery tests, and capacity testing to determine the appropriate PostgreSQL, Redis, worker, and application-instance configuration.
