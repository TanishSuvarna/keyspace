# Redis in Go

An in-memory Redis server written in Go. It listens on TCP port `6379` by default and handles each connection in its own goroutine.

## Run locally

Use the Go version in [go.mod](go.mod).

```sh
go run ./app
```

You can also run `./your_program.sh` from a Unix shell.

To start a second instance, open another terminal and choose a different port.

```sh
go run ./app --port 6380
```

To configure the second instance as a replica, specify the upstream address.

```sh
go run ./app --port 6380 --replicaof "localhost 6379"
```

`INFO replication` reports `role:slave` for that instance. It opens an upstream connection and sends `PING`, two `REPLCONF` commands, and `PSYNC ? -1`. The primary replies with `PONG`, `OK` for each `REPLCONF`, and `FULLRESYNC` with its replication ID and offset, followed by an empty RDB snapshot. The replica consumes the empty snapshot and applies streamed `SET` commands over the same connection. When a client calls `WAIT` and needs more acknowledgements, the primary can request replica offsets with `REPLCONF GETACK *`.

## Backlog

- Cancel blocked reads and remove their waiters when a client disconnects, including `XREAD BLOCK 0`.

## Implemented commands

| Feature | Commands |
| --- | --- |
| Connection | `PING`, `ECHO` |
| RDB configuration | `--dir` and `--dbfilename` set the snapshot location. Use `CONFIG GET dir` or `CONFIG GET dbfilename` to inspect it. |
| RDB loading | Startup loads string records from an RDB v11 snapshot in database 0. `KEYS *` lists the loaded keys and keys written since startup. |
| Server information | `INFO replication` reports the server's role and, on a primary, its replication ID and offset. |
| Replication | `WAIT replicas milliseconds` reports how many replicas have acknowledged the client's latest replicated `SET`. |
| Strings | `SET` with optional `EX` or `PX`, `GET`, and `INCR` for integer values. `INCR` initializes missing keys to `1` and rejects invalid values. |
| Transactions | `MULTI` starts queueing commands. `EXEC` runs the queue and `DISCARD` drops it. `WATCH` makes `EXEC` conditional on keys staying unchanged, and `UNWATCH` clears the current connection's watches. |
| Key inspection | `TYPE` returns `string`, `stream`, or `none`. |
| Streams | `XADD` accepts explicit or generated IDs. `XRANGE` reads entries between inclusive bounds, including `-` and `+`. `XREAD [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` reads entries strictly after each stream's ID. With `BLOCK`, use `$` to wait for entries added after the read starts. |
| Lists | `LPUSH`, `RPUSH`, `LRANGE`, `LLEN`, `LPOP` with optional count |
| Blocking list reads | `BLPOP` with one or more keys and a timeout in seconds. Zero waits indefinitely. |

## High-level design

```mermaid
flowchart LR
    Client["Redis client"] <-->|TCP| Handler["Connection handler<br/>One goroutine per connection"]
    Listener["TCP listener"] -->|starts| Handler
    Handler -->|reads commands and writes replies| RESP["RESP codec"]
    Handler -->|store requests| Store["Store loop<br/>One shared goroutine"]
    Store -->|replies on request channels| Handler
    Store --> State["In-memory state<br/>Strings, lists, waiting clients"]
```

The connection handler reads commands sequentially on its socket. Separate handlers can run concurrently. The store loop alone reads and mutates the maps and wait queue, so the store can check a list and register a waiter in the same turn.

## Low-level design

| File | Responsibility |
| --- | --- |
| [app/main.go](app/main.go) | Starts the listener and shared store, then launches a handler for each accepted connection. |
| [app/server.go](app/server.go) | Reads parsed commands, dispatches them, validates arguments, and chooses the response shape. |
| [app/resp.go](app/resp.go) | Parses RESP arrays of bulk strings and accepts inline commands. Encodes bulk strings, arrays, integers, and errors. |
| [app/store.go](app/store.go) | Defines the channel-based store API and the internal state. Handles expiry, list operations, and waiting clients. |

```mermaid
classDiagram
    class Store {
        cmds chan command
        +Set()
        +Get()
        +Type()
        +LPush()
        +RPush()
        +LRange()
        +LLen()
        +LPop()
        +BLPop()
        -loop()
    }
    class storeState {
        strings map
        lists map
        blocked slice
        execute()
        expireStrings()
        finishPush()
        expireListWaiter()
    }
    class command {
        kind cmdKind
        reply chan reply
    }
    class reply {
        val string
        length int
        values slice
        ok bool
    }
    Store --> command : sends
    Store --> storeState : loop owns
    storeState --> command : executes or queues
    command --> reply : result channel
```

The `Store` methods translate calls into commands and give each request its own buffered reply channel. The buffer lets the store publish the result and move on even if the client goroutine is still waking up. The store copies list results before returning them across the channel. String expiry is checked on `GET` and swept periodically by the store loop.

### How a blocking list read resolves

```mermaid
sequenceDiagram
    participant A as Client A handler
    participant S as Store loop
    participant B as Client B handler
    A->>S: BLPOP urgent normal 0.5
    alt A list already has items
        S-->>A: Pop first item from first nonempty key
    else Both lists are empty
        Note over A,S: Store queues the request, A waits on reply or timer
        alt Push resolves the request
            B->>S: RPUSH normal job
            S-->>B: List length before serving waiters
            S-->>A: [normal, job]
        else Timeout resolves the request
            A->>S: Remove waiter using its reply channel
            S-->>A: Empty result, encoded as a RESP null array
        end
    end
```

For an immediate pop, key order determines which list wins. When clients are already waiting on a list, the store serves matching clients in arrival order as long as items are available. Pushes and timeout requests are processed by the same store loop, so each waiter is resolved once. A request with a zero timeout has no timer.

### Keeping the design current

Add new commands to the table as they land. Update the high-level diagram when a feature introduces a component or changes who owns state. Update the low-level diagram and add a short sequence diagram when a feature changes how components communicate, especially across goroutines.
