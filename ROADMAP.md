# Keyspace roadmap

The eight default-user authentication stages are complete. The geospatial commands use the existing sorted sets. Indexed radius searches remain planned under P04.

## Features

| ID | Feature | Status |
| --- | --- | --- |
| F01 | Nine bitmap stages | Implemented locally. Submission results unverified. |
| F02 | Inclusive byte ranges for `BITCOUNT` | Complete |
| F03 | `BITOP XOR` and `BITOP NOT` | Pending. Only AND and OR are supported. |
| F04 | Geospatial commands | Complete for the CodeCrafters stages. See supported operations below. |
| F05 | Default-user authentication | Complete. Supports `ACL WHOAMI`, `ACL GETUSER`, password setup with `ACL SETUSER`, and per-connection `AUTH`. |

### Completed geospatial commands

| Command | Supported operations |
| --- | --- |
| `GEOADD` | Store or update locations as geohash scores, with `NX`, `XX` and `CH` options. |
| `GEOPOS` | Decode coordinates for multiple members in request order. Return null for missing members. |
| `GEODIST` | Calculate great-circle distance in meters, kilometers, miles or feet. |
| `GEOSEARCH` | Find members within a radius using `FROMLONLAT` and `BYRADIUS`. The current implementation scans all members. |

## Architecture and correctness

| ID | Planned work |
| --- | --- |
| A01 | Propagate original writes such as `SETBIT`, `INCR`, `LPUSH` and `ZADD` consistently through replication and AOF. Verify replay restores the same state. |
| A02 | Send a snapshot of the current database during full replica synchronization. The handshake currently sends an empty RDB. |
| A03 | Persist absolute expiration deadlines with `PXAT` so replay cannot restart a key's lifetime. |

## Performance

| ID | Planned work |
| --- | --- |
| P01 | Compare each command's data structures, algorithms, time complexity and space complexity with Redis. |
| P02 | Evaluate mutable byte storage to avoid copying the entire string on each `SETBIT`. |
| P03 | Combine a member lookup map with a skip list that tracks spans for rank and range queries. |
| P04 | After P03, use geohash score ranges to narrow spatial searches before checking exact distances. |
| P05 | Compare throughput, latency, memory use, replication lag and recovery time against Redis and earlier Keyspace versions. |
| P06 | Benchmark mask-based bit spreading (Approach B) against the 26-iteration GEOADD loop. Verify identical scores, including coordinate boundaries, before switching. |

### Sorted set targets for P03

N is the number of members in the set and M is the number returned.

| Operation | Target time |
| --- | --- |
| `ZADD` and `ZREM` per member | Expected O(log N) |
| `ZSCORE` | Average O(1) |
| `ZRANK` | Expected O(log N) |
| `ZRANGE` and score range queries | Expected O(log N + M) |

## Learning

| ID | Planned work |
| --- | --- |
| L01 | Trace RDB startup loading through the file format, opcodes, length encoding, parsing and expiration checks. |
| L02 | Review Go concepts beyond goroutines and channels using Keyspace examples. |
| L03 | Study how Redis implements each supported data type and command. |
| L04 | Collect technical questions and answers in a revision guide for interview preparation. |
| L05 | Walk through `geoDistance` using Palermo and Catania. Explain how the Haversine formula converts coordinates to a central angle and why multiplying by Earth's radius gives the distance along the surface. |

## Documentation and deployment

| ID | Planned work |
| --- | --- |
| D01 | Explain struct fields, complex algorithms and important control flow in code comments. |
| D02 | Review README command coverage and setup instructions. Document architecture with diagrams, design decisions and limitations. |
| D03 | Package Keyspace with Docker for reproducible setup and deployment. |
| D04 | Publish benchmark comparisons and optimization results in the repository. |

## Execution order

1. Completed geospatial commands using existing sorted sets.
2. Completed default-user authentication. Verify bitmap submissions and finish remaining bitmap operations.
3. Fix replication and persistence limitations.
4. Review command performance and complexity.
5. Optimize sorted sets, bitmap updates and geospatial searches.
6. Benchmark against Redis and earlier Keyspace versions, then publish the results.
7. Complete code comments and learning notes.
8. Finalize the README, architecture diagrams and Docker setup.
