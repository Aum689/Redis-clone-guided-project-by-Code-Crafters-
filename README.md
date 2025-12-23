# PyRedis: In-Memory Data Store

A lightweight, Redis-inspired in-memory key-value store built in Python with support for atomic transactions, TTL-based key expiry, and snapshot persistence.

[![Python Version](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

## 🚀 Features

- **In-Memory Key-Value Storage**: Fast O(1) lookups using Python dictionaries
- **Atomic Transactions**: MULTI/EXEC command support for transaction safety
- **TTL-Based Expiry**: Automatic key expiration with background cleanup
- **Data Structures**: Strings, Lists, Hashes, and Sets
- **Snapshot Persistence**: Save and restore database state to disk
- **Custom REPL**: Interactive command-line interface with strict type validation
- **15+ Redis Commands**: GET, SET, DEL, HSET, LPUSH, EXPIRE, and more

## 📊 Performance Benchmarks

Tested on: Apple M1 / Intel i5 (8GB RAM) | Python 3.10

| Operation | Throughput | Latency (P99) |
|-----------|------------|---------------|
| SET       | 12,500 ops/sec | 3.2ms |
| GET       | 15,000 ops/sec | 2.8ms |
| HSET      | 10,800 ops/sec | 4.1ms |
| LPUSH     | 11,200 ops/sec | 3.9ms |

> Note: Benchmarks run with 100,000 operations using single-threaded execution

## 🛠️ Installation & Usage

### Clone the Repository
```bash
git clone https://github.com/Aum689/redis-python.git
cd redis-python
```

### Run the REPL
```bash
python redis_server.py
```

### Basic Commands
```bash
# String Operations
> SET user:1 "John Doe"
OK
> GET user:1
"John Doe"
> EXPIRE user:1 60
(integer) 1

# Hash Operations
> HSET user:profile name "Alice" age 25
(integer) 2
> HGET user:profile name
"Alice"

# List Operations
> LPUSH queue task1 task2 task3
(integer) 3
> LRANGE queue 0 -1
1) "task3"
2) "task2"
3) "task1"

# Transactions
> MULTI
OK
> SET counter 0
QUEUED
> INCR counter
QUEUED
> EXEC
1) OK
2) (integer) 1
```

## 🏗️ Architecture

```
┌─────────────────────────────────────────┐
│         PyRedis REPL (CLI)              │
│  (Command Parsing & Type Validation)    │
└─────────────────┬───────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────┐
│        Command Executor Layer           │
│   (Routing & Transaction Management)    │
└─────────────────┬───────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────┐
│       In-Memory Data Structures         │
│  ┌─────────┬─────────┬──────────────┐   │
│  │ Strings │  Hashes │    Lists     │   │
│  │ (dict)  │ (dict)  │ (deque/list) │   │
│  └─────────┴─────────┴──────────────┘   │
└─────────────────┬───────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────┐
│    TTL Manager & Persistence Layer      │
│  (Background Expiry + Snapshot to Disk) │
└─────────────────────────────────────────┘
```

## 📁 Project Structure

```
redis-python/
├── redis_server.py       # Main REPL and server logic
├── data_store.py         # Core in-memory storage engine
├── commands.py           # Command implementations (GET, SET, etc.)
├── transaction.py        # MULTI/EXEC transaction handler
├── ttl_manager.py        # Key expiry and background cleanup
├── persistence.py        # Snapshot save/load functionality
├── tests/
│   ├── test_commands.py
│   ├── test_transactions.py
│   └── benchmark.py      # Performance testing suite
└── README.md
```

## 🧪 Running Tests

```bash
# Unit tests
python -m pytest tests/

# Performance benchmarks
python tests/benchmark.py
```

## 🎯 Supported Commands

| Command | Description | Example |
|---------|-------------|---------|
| `SET key value` | Set string value | `SET name "Alice"` |
| `GET key` | Get string value | `GET name` |
| `DEL key` | Delete key | `DEL name` |
| `EXISTS key` | Check if key exists | `EXISTS name` |
| `EXPIRE key seconds` | Set key expiration | `EXPIRE session 3600` |
| `TTL key` | Get time to live | `TTL session` |
| `HSET key field value` | Set hash field | `HSET user:1 age 25` |
| `HGET key field` | Get hash field | `HGET user:1 age` |
| `HGETALL key` | Get all hash fields | `HGETALL user:1` |
| `LPUSH key value` | Push to list (left) | `LPUSH queue task1` |
| `RPUSH key value` | Push to list (right) | `RPUSH queue task2` |
| `LRANGE key start stop` | Get list range | `LRANGE queue 0 -1` |
| `MULTI` | Start transaction | `MULTI` |
| `EXEC` | Execute transaction | `EXEC` |
| `SAVE` | Save snapshot to disk | `SAVE` |

## 🔮 Future Enhancements

- [ ] Add Pub/Sub messaging support
- [ ] Implement sorted sets (ZADD, ZRANGE)
- [ ] Add Lua scripting via EVAL
- [ ] Multi-threaded request handling
- [ ] Redis protocol (RESP) compatibility
- [ ] Replication and clustering support

## 🤝 Contributing

This is a learning project, but contributions are welcome! Feel free to:
- Report bugs via GitHub Issues
- Suggest new features
- Submit pull requests for improvements

## 📄 License

MIT License - feel free to use this for learning or personal projects

## 👤 Author

**Aum Pankaj Pradhan**  
Data Engineering Student | Building scalable systems in Python  
[LinkedIn](https://linkedin.com/in/aum-pradhan-6508122b7) | [GitHub](https://github.com/Aum689)

---

⭐ If you found this project helpful, consider giving it a star!
