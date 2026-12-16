import { afterEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import {
  CorruptWalError,
  KvStorageEngine,
  WAL_OP,
  crc32,
  decodeWalBuffer,
  encodeWalRecord,
} from "../src/index.ts";

const tempDirs: string[] = [];

async function makeTempWalPath(name = "test.wal"): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "tiny-kv-test-"));
  tempDirs.push(dir);
  return path.join(dir, name);
}

afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await fs.rm(dir, { recursive: true, force: true });
  }
});

describe("crc32", () => {
  it("matches standard IEEE 802.3 check value for '123456789'", () => {
    const digest = crc32(Buffer.from("123456789", "utf8"));
    assert.equal(digest, 0xcbf43926);
  });

  it("returns 0 for empty input and supports incremental updates", () => {
    assert.equal(crc32(new Uint8Array(0)), 0x00000000);

    const part1 = crc32(Buffer.from("1234", "utf8"));
    const combined = crc32(Buffer.from("56789", "utf8"), part1);
    assert.equal(combined, 0xcbf43926);
  });

  it("changes checksum on single-bit mutation", () => {
    const data = Buffer.from("wal-record-payload", "utf8");
    const original = crc32(data);
    data[5] = data[5]! ^ 0x01;
    assert.notEqual(crc32(data), original);
  });
});

describe("WAL binary codec", () => {
  it("round-trips SET and DELETE frames with UTF-8 and binary payloads", () => {
    const binary = new Uint8Array([0x00, 0xff, 0x10, 0x7f]);
    const frames = Buffer.concat([
      encodeWalRecord({
        op: WAL_OP.SET,
        expiresAtMs: null,
        key: "greeting:jp",
        value: Buffer.from("こんにちは", "utf8"),
      }),
      encodeWalRecord({
        op: WAL_OP.SET,
        expiresAtMs: 1_900_000_000_123,
        key: "bin:blob",
        value: binary,
      }),
      encodeWalRecord({
        op: WAL_OP.SET,
        expiresAtMs: null,
        key: "empty:val",
        value: new Uint8Array(0),
      }),
      encodeWalRecord({
        op: WAL_OP.DELETE,
        expiresAtMs: null,
        key: "greeting:jp",
        value: new Uint8Array(0),
      }),
    ]);

    const decoded = decodeWalBuffer(frames);
    assert.equal(decoded.truncatedTailBytes, 0);
    assert.equal(decoded.validEndOffset, frames.length);
    assert.equal(decoded.records.length, 4);

    assert.equal(decoded.records[0]!.op, WAL_OP.SET);
    assert.equal(decoded.records[0]!.expiresAtMs, null);
    assert.equal(decoded.records[0]!.key, "greeting:jp");
    assert.equal(Buffer.from(decoded.records[0]!.value).toString("utf8"), "こんにちは");

    assert.equal(decoded.records[1]!.expiresAtMs, 1_900_000_000_123);
    assert.deepEqual(decoded.records[1]!.value, binary);

    assert.equal(decoded.records[2]!.value.length, 0);

    assert.equal(decoded.records[3]!.op, WAL_OP.DELETE);
    assert.equal(decoded.records[3]!.key, "greeting:jp");
    assert.equal(decoded.records[3]!.value.length, 0);
  });

  it("rejects partial tail frames when allowPartialTail is false", () => {
    const frame = encodeWalRecord({
      op: WAL_OP.SET,
      expiresAtMs: null,
      key: "k1",
      value: Buffer.from("v1", "utf8"),
    });

    assert.throws(
      () => decodeWalBuffer(frame.subarray(0, 5), { allowPartialTail: false }),
      (err: unknown) => err instanceof CorruptWalError && err.reason === "truncated-header",
    );

    assert.throws(
      () => decodeWalBuffer(frame.subarray(0, frame.length - 2), { allowPartialTail: false }),
      (err: unknown) => err instanceof CorruptWalError && err.reason === "truncated-payload",
    );
  });
});

describe("KvStorageEngine", () => {
  it("persists writes, overwrites, and binary buffers across close and reopen", async () => {
    const walPath = await makeTempWalPath();

    let engine = new KvStorageEngine(walPath);
    await engine.open();

    await engine.set("alpha", "one");
    await engine.set("alpha", "two");
    await engine.set("empty", "");
    await engine.set("raw", new Uint8Array([1, 2, 3, 255]));

    assert.equal(await engine.get("alpha"), "two");
    assert.equal(await engine.get("empty"), "");
    assert.equal(await engine.has("alpha"), true);
    assert.equal(await engine.has("missing"), false);
    assert.equal(await engine.get("missing"), null);
    assert.deepEqual(await engine.getBuffer("raw"), new Uint8Array([1, 2, 3, 255]));

    await engine.close();

    engine = new KvStorageEngine(walPath);
    const report = await engine.open();
    assert.equal(report.recordsReplayed, 4);
    assert.equal(report.truncatedTailBytes, 0);
    assert.equal(await engine.get("alpha"), "two");
    assert.equal(await engine.get("empty"), "");
    assert.deepEqual(await engine.getBuffer("raw"), new Uint8Array([1, 2, 3, 255]));

    await engine.close();
  });

  it("expires TTL keys both before and after reload without resurrecting old values", async () => {
    const walPath = await makeTempWalPath();
    let now = 1_700_000_000_000;

    let engine = new KvStorageEngine(walPath, { clock: () => now });
    await engine.open();

    await engine.set("session", "v1");
    await engine.set("session", "v2-ephemeral", 1_000);
    await engine.set("longer", "still-alive", 5_000);

    assert.equal(await engine.get("session"), "v2-ephemeral");

    now += 1_000;
    assert.equal(await engine.has("session"), false);
    assert.equal(await engine.get("session"), null);
    assert.equal(await engine.get("longer"), "still-alive");

    await engine.close();

    // Advance wall clock further and reopen from disk.
    now += 1_000;
    engine = new KvStorageEngine(walPath, { clock: () => now });
    await engine.open();

    assert.equal(await engine.get("session"), null);
    assert.equal(await engine.has("session"), false);
    assert.equal(await engine.get("longer"), "still-alive");

    // Advance past longer TTL and confirm lazy expiry.
    now += 4_000;
    assert.equal(await engine.get("longer"), null);
    await engine.close();
  });

  it("expires real-time TTL keys cleanly", async () => {
    const walPath = await makeTempWalPath();
    const engine = new KvStorageEngine(walPath);
    await engine.open();

    await engine.set("short", "ephemeral", 25);
    assert.equal(await engine.get("short"), "ephemeral");

    await new Promise((resolve) => setTimeout(resolve, 60));
    assert.equal(await engine.get("short"), null);
    await engine.close();
  });

  it("persists deletes and shrinks WAL footprint via atomic compaction", async () => {
    const walPath = await makeTempWalPath();
    let now = 1_700_000_000_000;

    let engine = new KvStorageEngine(walPath, { clock: () => now });
    await engine.open();

    for (let i = 0; i < 20; i += 1) {
      await engine.set("hot:key", `value-iteration-${i}`);
    }
    await engine.set("user:1", "alice");
    await engine.set("user:2", "bob");
    await engine.set("temp:1", "gone-soon", 500);

    assert.equal(await engine.delete("user:2"), true);
    assert.equal(await engine.delete("user:2"), false);
    assert.equal(await engine.delete("never-existed"), false);

    now += 600;
    const before = engine.stats();
    assert.equal(before.liveKeys, 2);
    assert.ok(before.deadRecordsInWal > 0);

    const compaction = await engine.compact();
    assert.ok(compaction.afterBytes < compaction.beforeBytes);
    assert.equal(compaction.reclaimedBytes, compaction.beforeBytes - compaction.afterBytes);
    assert.equal(compaction.survivingKeys, 2);
    assert.ok(compaction.droppedRecords >= 21);

    const after = engine.stats();
    assert.equal(after.walBytes, compaction.afterBytes);
    assert.equal(after.deadRecordsInWal, 0);
    assert.equal(after.compactionCount, 1);

    const diskStat = await fs.stat(walPath);
    assert.equal(diskStat.size, compaction.afterBytes);

    await engine.close();

    // Reopen compacted WAL and confirm deleted/expired keys stay absent.
    engine = new KvStorageEngine(walPath, { clock: () => now });
    await engine.open();
    assert.equal(await engine.get("hot:key"), "value-iteration-19");
    assert.equal(await engine.get("user:1"), "alice");
    assert.equal(await engine.get("user:2"), null);
    assert.equal(await engine.get("temp:1"), null);
    await engine.close();
  });

  it("supports sorted prefix queries excluding deleted and expired keys", async () => {
    const walPath = await makeTempWalPath();
    let now = 1_700_000_000_000;
    const engine = new KvStorageEngine(walPath, { clock: () => now });
    await engine.open();

    await engine.set("user:30", "c");
    await engine.set("user:10", "a");
    await engine.set("user:20", "b");
    await engine.set("user:99", "tmp", 100);
    await engine.set("order:1", "o1");
    await engine.delete("user:20");

    now += 200;

    assert.deepEqual(await engine.keys("user:"), ["user:10", "user:30"]);
    assert.deepEqual(await engine.keys(), ["order:1", "user:10", "user:30"]);
    await engine.close();
  });

  it("tolerates and repairs crash-truncated tail writes on open", async () => {
    const walPath = await makeTempWalPath();

    let engine = new KvStorageEngine(walPath);
    await engine.open();
    await engine.set("k1", "first");
    await engine.set("k2", "second");
    const sizeAfterTwo = engine.stats().walBytes;
    await engine.set("k3", "third-record-with-longer-payload");
    const sizeAfterThree = engine.stats().walBytes;
    await engine.close();

    // Simulate crash halfway through writing the 3rd record payload.
    const truncatedSize = sizeAfterTwo + Math.floor((sizeAfterThree - sizeAfterTwo) / 2);
    await fs.truncate(walPath, truncatedSize);

    engine = new KvStorageEngine(walPath);
    const report = await engine.open();
    assert.equal(report.recordsReplayed, 2);
    assert.equal(report.validBytes, sizeAfterTwo);
    assert.equal(report.truncatedTailBytes, truncatedSize - sizeAfterTwo);
    assert.equal(await engine.get("k1"), "first");
    assert.equal(await engine.get("k2"), "second");
    assert.equal(await engine.get("k3"), null);

    // Ensure repaired WAL accepts subsequent writes and reopens cleanly.
    await engine.set("k4", "fourth");
    await engine.close();

    const reopened = new KvStorageEngine(walPath);
    const secondReport = await reopened.open();
    assert.equal(secondReport.truncatedTailBytes, 0);
    assert.equal(await reopened.get("k4"), "fourth");
    await reopened.close();
  });

  it("detects mid-log CRC32 corruption with CorruptWalError", async () => {
    const walPath = await makeTempWalPath();

    const engine = new KvStorageEngine(walPath);
    await engine.open();
    await engine.set("rec:1", "intact-one");
    const firstEnd = engine.stats().walBytes;
    await engine.set("rec:2", "intact-two");
    await engine.close();

    // Flip a byte inside the first record's value payload (near end of first frame).
    const raw = await fs.readFile(walPath);
    raw[firstEnd - 2] = raw[firstEnd - 2]! ^ 0xff;
    await fs.writeFile(walPath, raw);

    const corrupted = new KvStorageEngine(walPath);
    await assert.rejects(
      () => corrupted.open(),
      (err: unknown) =>
        err instanceof CorruptWalError &&
        err.offset === 0 &&
        err.reason === "crc-mismatch" &&
        err.expectedCrc !== undefined &&
        err.actualCrc !== undefined &&
        err.expectedCrc !== err.actualCrc,
    );
  });

  it("rejects invalid frame payload lengths and invalid API usage", async () => {
    const walPath = await makeTempWalPath();
    const engine = new KvStorageEngine(walPath);

    await assert.rejects(() => engine.get("x"), /not open/i);
    await assert.rejects(() => engine.set("x", "1"), /not open/i);
    await assert.rejects(() => engine.compact(), /not open/i);

    await engine.open();
    await assert.rejects(() => engine.set("", "val"), TypeError);
    await assert.rejects(() => engine.set("k", "val", 0), RangeError);
    await assert.rejects(() => engine.set("k", "val", -10), RangeError);
    await assert.rejects(() => engine.set("k", "val", Number.NaN), RangeError);

    // Concurrent writes should serialize cleanly without corrupting WAL offsets.
    await Promise.all(
      Array.from({ length: 15 }, (_, idx) => engine.set(`c:${idx}`, `v:${idx}`)),
    );
    await engine.close();

    const reopened = new KvStorageEngine(walPath);
    const report = await reopened.open();
    assert.equal(report.recordsReplayed, 15);
    assert.equal(await reopened.get("c:14"), "v:14");
    await reopened.close();

    // Verify invalid payload length (< 13) triggers CorruptWalError.
    const badHeader = Buffer.alloc(12, 0);
    badHeader.writeUInt32BE(4, 0); // invalid payloadLen < 13
    await fs.writeFile(walPath, badHeader);

    const broken = new KvStorageEngine(walPath);
    await assert.rejects(
      () => broken.open(),
      (err: unknown) => err instanceof CorruptWalError && err.reason === "invalid-payload-length",
    );
  });
});
