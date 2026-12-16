# tiny-kv-raftlog

[![CI](https://github.com/Monellll/tiny-kv-raftlog/actions/workflows/ci.yml/badge.svg)](https://github.com/Monellll/tiny-kv-raftlog/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Node.js 24+](https://img.shields.io/badge/Node.js-24%2B-339933?logo=node.js&logoColor=white)](https://nodejs.org/)

Zero-dependency embedded persistent key-value storage engine built on **Node.js 24+ native TypeScript**, backed by an append-only Write-Ahead Log (WAL) with IEEE 802.3 CRC32 checksums, per-key TTL expiration, atomic log compaction, and torn-tail crash recovery.

## Why tiny-kv-raftlog?

- **Crash-Safe WAL**: Every mutation (`SET` / `DELETE`) is appended as a length-prefixed, CRC32-verified binary frame and `fsync`ed before acknowledgment.
- **Torn Tail vs. Corruption Detection**: Sequential log replay safely truncates incomplete tail writes left by power loss while rejecting mid-log bit flips with `CorruptWalError`.
- **Per-Key TTL**: Millisecond expiration timestamps are stored directly inside WAL frames so TTL semantics survive process restarts and compaction.
- **Atomic Compaction**: Live, unexpired entries are written to a temporary WAL file, `fsync`ed, atomically swapped via `rename`, and reloaded to reclaim dead overwrites, tombstones, and expired keys.
- **Zero External Dependencies**: Pure Node.js 24 standard library (`node:fs/promises`, `node:buffer`, `node:test`).

## Architecture & Compaction Flow

```mermaid
flowchart LR
    W["set() / delete()"] -->|"encode frame + CRC32"| WAL["Append-Only WAL"]
    W -->|"update index"| MEM["In-Memory Index (Map)"]
    WAL -->|"open(): sequential replay"| CHK{"Frame Complete & CRC Valid?"}
    CHK -->|"Yes"| MEM
    CHK -->|"Torn tail at EOF"| TRUNC["Truncate & fsync tail"] --> MEM
    CHK -->|"Mid-log mismatch"| ERR["Throw CorruptWalError"]
    MEM -->|"compact(): filter live entries"| TMP["Write + fsync temp WAL"]
    TMP -->|"atomic rename"| WAL
```

## Binary WAL Frame Layout

Each log entry uses big-endian framing:

```text
+---------------+---------------+--------+------------------+---------------+-----------+-----------+
| payloadLen    | crc32         | op     | expiresAtMs      | keyLen        | keyBytes  | valBytes  |
| 4 bytes (u32) | 4 bytes (u32) | 1 byte | 8 bytes (u64)    | 4 bytes (u32) | keyLen B  | remainder |
+---------------+---------------+--------+------------------+---------------+-----------+-----------+
|<------- Frame Header (8B) --->|<----------------------- CRC32-covered payload ----------------------->|
```

- `op`: `1` = `SET`, `2` = `DELETE` (tombstone, 0 value bytes)
- `expiresAtMs`: `0` indicates no expiration; otherwise Unix epoch timestamp in milliseconds
- `crc32`: IEEE 802.3 CRC32 computed over `[1B op][8B expiresAtMs][4B keyLen][keyBytes][valBytes]`

## Quick Start

```bash
# Run the built-in write / delete / compact / reopen demo
npm run demo

# Run the full test suite
npm test
```

## CLI Usage

```bash
node src/cli.ts set user:1 '{"name":"Ada"}' --db ./data.wal
node src/cli.ts set session:abc token-123 --ttl 30000 --db ./data.wal
node src/cli.ts get user:1 --db ./data.wal
node src/cli.ts keys user: --db ./data.wal
node src/cli.ts del session:abc --db ./data.wal
node src/cli.ts stats --db ./data.wal
node src/cli.ts compact --db ./data.wal
```

## Programmatic API

```ts
import { KvStorageEngine } from "./src/index.ts";

const db = new KvStorageEngine("./data/store.wal");
await db.open();

await db.set("user:1", "alice");
await db.set("otp:42", "918273", 5_000);

console.log(await db.get("user:1")); // "alice"
console.log(await db.keys("user:")); // ["user:1"]

await db.delete("user:1");
const compaction = await db.compact();
console.log(compaction.reclaimedBytes);

await db.close();
```

### API Surface

| Symbol | Description |
| --- | --- |
| `KvStorageEngine` | Persistent engine (`open`, `set`, `get`, `getBuffer`, `has`, `delete`, `keys`, `compact`, `stats`, `close`) |
| `encodeWalRecord` / `decodeWalBuffer` | Low-level binary WAL frame encoder and sequential crash-recovery decoder |
| `CorruptWalError` | Error class carrying `offset`, `reason`, `expectedCrc`, and `actualCrc` |
| `crc32` | IEEE 802.3 lookup-table checksum function supporting incremental seeds |

## Project Layout

```text
tiny-kv-raftlog/
├── .github/workflows/ci.yml
├── src/
│   ├── crc32.ts      # IEEE 802.3 CRC32 table & checksum function
│   ├── wal.ts        # Binary frame encoder, decoder & CorruptWalError
│   ├── engine.ts     # KvStorageEngine with TTL, compaction & recovery
│   ├── cli.ts        # Interactive CLI & demo command
│   └── index.ts      # Public module exports
├── tests/
│   └── kv.test.ts    # Unit & integration test suite (node:test)
├── package.json
└── tsconfig.json
```

## Testing

```bash
npm test
```
