# Keyspace

Keyspace is an in-memory key-value store I built in Go to learn how Redis works. It implements a subset of Redis commands and works with `redis-cli`.

It supports strings, lists, streams, sorted sets, bitmaps and geospatial queries. I've also implemented transactions, Pub/Sub, basic replication, persistence and password authentication for the default user.

## Run locally

With Go 1.27 installed, start the server from the project root.

```sh
go run ./app
```

In another terminal, try a few commands with `redis-cli`.

```sh
redis-cli SET visits 0
redis-cli INCR visits
redis-cli GET visits
```

The default port is `6379`. To use another port, run `go run ./app --port 6380` and connect with `redis-cli -p 6380`.

See the [roadmap](ROADMAP.md) for known limitations and planned improvements.
