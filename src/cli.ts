#!/usr/bin/env node
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { pathToFileURL } from "node:url";
import { KvStorageEngine } from "./engine.ts";

interface ParsedArgs {
  command: string;
  positionals: string[];
  dbPath: string;
  ttlMs: number | undefined;
}

function printHelp(): void {
  console.log(`tiny-kv-raftlog CLI

Usage:
  node src/cli.ts demo
  node src/cli.ts set <key> <value> [--ttl <ms>] [--db <wal-path>]
  node src/cli.ts get <key> [--db <wal-path>]
  node src/cli.ts del <key> [--db <wal-path>]
  node src/cli.ts keys [prefix] [--db <wal-path>]
  node src/cli.ts compact [--db <wal-path>]
  node src/cli.ts stats [--db <wal-path>]

Options:
  --db <path>    Path to WAL file (default: $TINY_KV_WAL or ./tiny-kv.wal)
  --ttl <ms>     Optional TTL in milliseconds for 'set'
  -h, --help     Show this help text`);
}

function parseArgs(argv: string[]): ParsedArgs {
  let dbPath = process.env.TINY_KV_WAL ?? "./tiny-kv.wal";
  let ttlMs: number | undefined;
  const positionals: string[] = [];

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i]!;
    if (token === "--help" || token === "-h") {
      return { command: "help", positionals: [], dbPath, ttlMs };
    }
    if (token === "--db") {
      const next = argv[++i];
      if (!next) {
        throw new Error("--db requires a path argument");
      }
      dbPath = next;
      continue;
    }
    if (token === "--ttl") {
      const next = argv[++i];
      if (!next) {
        throw new Error("--ttl requires a numeric millisecond argument");
      }
      const parsed = Number(next);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        throw new Error(`Invalid --ttl value: ${next}`);
      }
      ttlMs = parsed;
      continue;
    }
    positionals.push(token);
  }

  const command = positionals.shift() ?? "help";
  return { command, positionals, dbPath, ttlMs };
}

async function runDemo(): Promise<void> {
  const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), "tiny-kv-demo-"));
  const walPath = path.join(tempDir, "demo.wal");

  try {
    console.log(`[1/6] Opening WAL at ${walPath}`);
    let engine = new KvStorageEngine(walPath);
    await engine.open();

    console.log("[2/6] Writing keys (overwriting user:1, setting ephemeral token with 40ms TTL)...");
    await engine.set("user:1", JSON.stringify({ name: "Ada", role: "member" }));
    await engine.set("user:1", JSON.stringify({ name: "Ada", role: "admin" }));
    await engine.set("user:2", JSON.stringify({ name: "Grace", role: "architect" }));
    await engine.set("user:3", JSON.stringify({ name: "Linus", role: "kernel" }));
    await engine.set("session:tmp", "ephemeral-token", 40);

    console.log("[3/6] Deleting user:3 (appending tombstone)...");
    await engine.delete("user:3");

    await new Promise((resolve) => setTimeout(resolve, 60));

    const beforeStats = engine.stats();
    console.log("[4/6] Stats before compaction:", JSON.stringify(beforeStats));

    console.log("[5/6] Running atomic compaction...");
    const compaction = await engine.compact();
    console.log("      Compaction result:", JSON.stringify(compaction));
    await engine.close();

    console.log("[6/6] Reopening WAL from disk and verifying persisted state...");
    engine = new KvStorageEngine(walPath);
    const recovery = await engine.open();
    const activeKeys = await engine.keys("user:");
    const user1 = await engine.get("user:1");
    const deletedUser3 = await engine.get("user:3");
    const expiredSession = await engine.get("session:tmp");

    console.log("      Recovery report:", JSON.stringify(recovery));
    console.log("      Active user:* keys:", activeKeys);
    console.log("      user:1 ->", user1);
    console.log("      user:3 ->", deletedUser3);
    console.log("      session:tmp (expired) ->", expiredSession);

    await engine.close();
  } finally {
    await fs.rm(tempDir, { recursive: true, force: true });
  }
}

async function main(): Promise<void> {
  const parsed = parseArgs(process.argv.slice(2));
  if (parsed.command === "help") {
    printHelp();
    return;
  }

  if (parsed.command === "demo") {
    await runDemo();
    return;
  }

  const engine = new KvStorageEngine(parsed.dbPath);
  await engine.open();

  try {
    switch (parsed.command) {
      case "set": {
        const [key, value] = parsed.positionals;
        if (!key || value === undefined) {
          throw new Error("Usage: set <key> <value> [--ttl <ms>]");
        }
        await engine.set(key, value, parsed.ttlMs);
        console.log(`OK (${key})`);
        break;
      }
      case "get": {
        const [key] = parsed.positionals;
        if (!key) {
          throw new Error("Usage: get <key>");
        }
        const value = await engine.get(key);
        if (value === null) {
          console.log("(nil)");
          process.exitCode = 1;
        } else {
          console.log(value);
        }
        break;
      }
      case "del": {
        const [key] = parsed.positionals;
        if (!key) {
          throw new Error("Usage: del <key>");
        }
        const deleted = await engine.delete(key);
        console.log(deleted ? "1" : "0");
        break;
      }
      case "keys": {
        const prefix = parsed.positionals[0] ?? "";
        const matched = await engine.keys(prefix);
        for (const key of matched) {
          console.log(key);
        }
        break;
      }
      case "compact": {
        const result = await engine.compact();
        console.log(JSON.stringify(result, null, 2));
        break;
      }
      case "stats": {
        console.log(JSON.stringify(engine.stats(), null, 2));
        break;
      }
      default:
        throw new Error(`Unknown command: ${parsed.command}`);
    }
  } finally {
    await engine.close();
  }
}

const isMain =
  process.argv[1] !== undefined &&
  import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;

if (isMain) {
  main().catch((error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    console.error(`Error: ${message}`);
    process.exitCode = 1;
  });
}
