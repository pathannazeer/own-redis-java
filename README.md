# Build Your Own Redis in Java

A small Redis-inspired in-memory key-value server written in Java 17. It uses TCP sockets, a thread per client task, a concurrent map, and a RESP2-compatible subset of the Redis protocol.

## Features
- TCP server accepting multiple clients concurrently
- RESP2 array/bulk-string command parsing
- `PING`, `SET`, `GET`, `DEL`, `EXISTS`, `EXPIRE`, and `TTL`
- Optional key expiration with `SET key value EX seconds`
- Thread-safe in-memory storage using `ConcurrentHashMap`

## Requirements
- Java 17+
- Maven 3.8+
- Optional: `redis-cli` for testing

## Run
```bash
mvn clean package
java -jar target/build-your-own-redis-java-1.0.0.jar
```

If you run from source:
```bash
mvn compile
java -cp target/classes com.example.miniredis.MiniRedisServer
```

Use a custom port:
```bash
java -cp target/classes com.example.miniredis.MiniRedisServer 6380
```

## Test with redis-cli
Start the server in one terminal, then in another:
```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET language Java
redis-cli -p 6379 GET language
redis-cli -p 6379 SET session active EX 10
redis-cli -p 6379 TTL session
redis-cli -p 6379 EXISTS language
redis-cli -p 6379 DEL language
```

## Example output
```text
PONG
OK
"Java"
OK
(integer) 10
(integer) 1
(integer) 1
```

## Design overview
1. `ServerSocket` listens for incoming TCP connections.
2. Each accepted socket is handled by an executor task.
3. The RESP2 parser reads command arrays from the client.
4. Commands operate on a `ConcurrentHashMap`.
5. Expiration is checked lazily when a key is accessed.

## Current limitations
This is an educational project, not a production Redis replacement. Data is stored only in memory and is lost when the process stops. It does not implement persistence, replication, clustering, authentication, transactions, or the complete Redis command set.

## Resume description
**Build Your Own Redis in Java | Java, TCP/IP, Socket Programming, Multithreading**
- Developed a Redis-inspired in-memory key-value server using Java socket programming and concurrent data structures.
- Implemented RESP2-compatible command handling for core operations, including SET, GET, DEL, and key expiration.
- Supported concurrent client connections using an ExecutorService.

Only include this project on your resume after you have run it, tested the commands, and can explain the implementation.
