# Redis in Go

An in-memory Redis server written in Go. It listens on TCP port `6379` and handles each connection in its own goroutine.

## Run locally

Use the Go version in [go.mod](go.mod).

```sh
go run ./app
```

You can also run `./your_program.sh` from a Unix shell.

## Implemented commands

| Feature | Commands |
| --- | --- |
| Connection | `PING`, `ECHO` |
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
