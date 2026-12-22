# Distributed LSM database

A distributed key-value store.

## Features

- **Storage** - memtable, SSTables, background flush and compaction
- **Sharding** - consistent hashing with Murmur3 and 256 virtual nodes per server
- **Replication** - any node coordinates a request, `ack` / `from` quorums, last write wins by timestamp, tombstones
- **Async node-to-node calls** - JDK `HttpClient` with a per-node in-flight limit and an optional circuit breaker
- **Range streaming** - chunked responses with backpressure, the result is never held in memory as a whole
- **Failure handling** - heartbeats, a failure detector and hinted handoff for replicas that missed writes

## API

| request                                  | result                                         |
|------------------------------------------|------------------------------------------------|
| `PUT /v0/entity?id=<id>`                 | `201`, stores the request body                 |
| `GET /v0/entity?id=<id>`                 | `200` with the value, or `404`                 |
| `DELETE /v0/entity?id=<id>`              | `202`                                          |
| `GET /v0/entities?start=<id>[&end=<id>]` | `200`, streams `key\nvalue` for `[start, end)` |
