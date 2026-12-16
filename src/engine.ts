import { Buffer } from "node:buffer";
import { constants as fsConstants } from "node:fs";
import * as fs from "node:fs/promises";
import * as path from "node:path";
import {
  DEFAULT_MAX_PAYLOAD_BYTES,
  WAL_OP,
  decodeWalBuffer,
  encodeWalRecord,
} from "./wal.ts";
import type { WalRecord } from "./wal.ts";

export interface KvEngineOptions {
  /** Whether each write fsyncs to disk immediately (default: true). */
  syncOnWrite?: boolean;
  /** Maximum permitted WAL payload size in bytes (default: 64 MiB). */
  maxPayloadBytes?: number;
  /** Clock provider returning epoch ms (defaults to `Date.now`). */
  clock?: () => number;
}

export interface WalRecoveryReport {
  recordsReplayed: number;
  validBytes: number;
  truncatedTailBytes: number;
  liveKeys: number;
}

export interface CompactionResult {
  beforeBytes: number;
  afterBytes: number;
  reclaimedBytes: number;
  survivingKeys: number;
  droppedRecords: number;
}

export interface EngineStats {
  walPath: string;
  isOpen: boolean;
  liveKeys: number;
  totalRecordsInWal: number;
  deadRecordsInWal: number;
  walBytes: number;
  compactionCount: number;
  truncatedTailBytesRecovered: number;
}

interface MemoryEntry {
  value: Uint8Array;
  expiresAtMs: number | null;
}

async function readEntireHandle(handle: fs.FileHandle, size: number): Promise<Buffer> {
  if (size === 0) {
    return Buffer.alloc(0);
  }
  const buffer = Buffer.allocUnsafe(size);
  let totalRead = 0;
  while (totalRead < size) {
    const { bytesRead } = await handle.read(buffer, totalRead, size - totalRead, totalRead);
    if (bytesRead === 0) {
      return buffer.subarray(0, totalRead);
    }
    totalRead += bytesRead;
  }
  return buffer;
}

async function writeAllAt(
  handle: fs.FileHandle,
  data: Uint8Array,
  position: number,
): Promise<void> {
  let writtenTotal = 0;
  while (writtenTotal < data.length) {
    const { bytesWritten } = await handle.write(
      data,
      writtenTotal,
      data.length - writtenTotal,
      position + writtenTotal,
    );
    if (bytesWritten === 0) {
      throw new Error("Short write: unable to write remaining bytes to WAL");
    }
    writtenTotal += bytesWritten;
  }
}

async function trySyncDirectory(dirPath: string): Promise<void> {
  let dirHandle: fs.FileHandle | null = null;
  try {
    dirHandle = await fs.open(dirPath, "r");
    await dirHandle.sync();
  } catch {
    // Directory fsync is unsupported on Windows and some virtual filesystems.
  } finally {
    if (dirHandle !== null) {
      await dirHandle.close().catch(() => undefined);
    }
  }
}

function validateKey(key: string): void {
  if (typeof key !== "string" || key.length === 0) {
    throw new TypeError("Key must be a non-empty string");
  }
}

function toValueBytes(value: string | Uint8Array): Uint8Array {
  if (typeof value === "string") {
    return Buffer.from(value, "utf8");
  }
  if (value instanceof Uint8Array) {
    return Uint8Array.from(value);
  }
  throw new TypeError("Value must be a string or Uint8Array");
}

/**
 * Embedded persistent key-value storage engine backed by an append-only WAL
 * with CRC32 checksum verification, per-key TTL expiration, atomic log
 * compaction, and torn-tail crash recovery.
 */
export class KvStorageEngine {
  private readonly walPath: string;
  private readonly syncOnWrite: boolean;
  private readonly maxPayloadBytes: number;
  private readonly clock: () => number;
  private readonly entries: Map<string, MemoryEntry>;

  private handle: fs.FileHandle | null = null;
  private opened = false;
  private walBytes = 0;
  private totalRecordsInWal = 0;
  private compactionCount = 0;
  private truncatedTailBytesRecovered = 0;
  private writeQueue: Promise<void> = Promise.resolve();

  constructor(walPath: string, options: KvEngineOptions = {}) {
    if (typeof walPath !== "string" || walPath.trim().length === 0) {
      throw new TypeError("walPath must be a non-empty file path");
    }
    this.walPath = path.resolve(walPath);
    this.syncOnWrite = options.syncOnWrite ?? true;
    this.maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    this.clock = options.clock ?? (() => Date.now());
    this.entries = new Map();
  }

  /**
   * Opens the WAL file, replays all valid records into memory, and repairs any
   * crash-truncated tail bytes.
   */
  async open(): Promise<WalRecoveryReport> {
    if (this.opened) {
      return {
        recordsReplayed: this.totalRecordsInWal,
        validBytes: this.walBytes,
        truncatedTailBytes: 0,
        liveKeys: this.countLiveEntries(),
      };
    }

    await fs.mkdir(path.dirname(this.walPath), { recursive: true });
    const handle = await fs.open(
      this.walPath,
      fsConstants.O_RDWR | fsConstants.O_CREAT,
      0o644,
    );

    try {
      const report = await this.loadFromHandle(handle);
      if (report.truncatedTailBytes > 0) {
        await handle.truncate(report.validBytes);
        await handle.sync();
        this.truncatedTailBytesRecovered += report.truncatedTailBytes;
      }
      this.handle = handle;
      this.opened = true;
      return report;
    } catch (error) {
      await handle.close().catch(() => undefined);
      this.entries.clear();
      this.handle = null;
      this.opened = false;
      throw error;
    }
  }

  /**
   * Stores a string or binary value under `key`, optionally expiring after `ttlMs`.
   */
  async set(key: string, value: string | Uint8Array, ttlMs?: number): Promise<void> {
    validateKey(key);
    const valBytes = toValueBytes(value);
    let expiresAtMs: number | null = null;
    if (ttlMs !== undefined) {
      if (!Number.isFinite(ttlMs) || ttlMs <= 0) {
        throw new RangeError(`ttlMs must be a positive finite number, got ${ttlMs}`);
      }
      expiresAtMs = Math.max(1, Math.trunc(this.clock() + ttlMs));
    }

    await this.enqueueWrite(async () => {
      const handle = this.requireOpenHandle();
      const frame = encodeWalRecord({
        op: WAL_OP.SET,
        expiresAtMs,
        key,
        value: valBytes,
      });

      await writeAllAt(handle, frame, this.walBytes);
      if (this.syncOnWrite) {
        await handle.sync();
      }

      this.walBytes += frame.length;
      this.totalRecordsInWal += 1;
      this.entries.set(key, { value: valBytes, expiresAtMs });
    });
  }

  /**
   * Retrieves the UTF-8 string value for `key`, or `null` if missing or expired.
   */
  async get(key: string): Promise<string | null> {
    const raw = await this.getBuffer(key);
    if (raw === null) {
      return null;
    }
    return Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString("utf8");
  }

  /**
   * Retrieves a defensive copy of the raw bytes stored for `key`, or `null` if
   * missing or expired.
   */
  async getBuffer(key: string): Promise<Uint8Array | null> {
    validateKey(key);
    this.requireOpen();

    const entry = this.entries.get(key);
    if (entry === undefined) {
      return null;
    }
    if (this.isExpired(entry)) {
      this.entries.delete(key);
      return null;
    }
    return Uint8Array.from(entry.value);
  }

  /**
   * Returns `true` if `key` currently exists and has not expired.
   */
  async has(key: string): Promise<boolean> {
    validateKey(key);
    this.requireOpen();

    const entry = this.entries.get(key);
    if (entry === undefined) {
      return false;
    }
    if (this.isExpired(entry)) {
      this.entries.delete(key);
      return false;
    }
    return true;
  }

  /**
   * Appends a tombstone record to the WAL and removes `key` from the index.
   * Returns `true` if a live key was deleted, or `false` if it was absent/expired.
   */
  async delete(key: string): Promise<boolean> {
    validateKey(key);

    return this.enqueueWrite(async () => {
      const handle = this.requireOpenHandle();
      const existing = this.entries.get(key);
      if (existing === undefined) {
        return false;
      }

      const wasAlive = !this.isExpired(existing);
      const frame = encodeWalRecord({
        op: WAL_OP.DELETE,
        expiresAtMs: null,
        key,
        value: new Uint8Array(0),
      });

      await writeAllAt(handle, frame, this.walBytes);
      if (this.syncOnWrite) {
        await handle.sync();
      }

      this.walBytes += frame.length;
      this.totalRecordsInWal += 1;
      this.entries.delete(key);
      return wasAlive;
    });
  }

  /**
   * Lists all active (non-expired) keys matching an optional prefix in sorted order.
   */
  async keys(prefix = ""): Promise<string[]> {
    this.requireOpen();
    this.pruneExpiredEntries();

    const result: string[] = [];
    for (const key of this.entries.keys()) {
      if (prefix.length === 0 || key.startsWith(prefix)) {
        result.push(key);
      }
    }
    result.sort();
    return result;
  }

  /**
   * Rewrites only live, non-expired entries to a temporary WAL file, fsyncs it,
   * atomically swaps it into place, and reloads the in-memory index.
   */
  async compact(): Promise<CompactionResult> {
    return this.enqueueWrite(async () => {
      const activeHandle = this.requireOpenHandle();
      const beforeBytes = this.walBytes;
      const beforeRecords = this.totalRecordsInWal;

      this.pruneExpiredEntries();
      const snapshotEntries = Array.from(this.entries.entries());
      const tmpPath = `${this.walPath}.compact.${process.pid}.${Date.now()}.tmp`;

      let tmpHandle: fs.FileHandle | null = null;
      let tempFileExists = false;

      try {
        tmpHandle = await fs.open(tmpPath, "w", 0o644);
        tempFileExists = true;

        let writeOffset = 0;
        for (const [key, entry] of snapshotEntries) {
          const frame = encodeWalRecord({
            op: WAL_OP.SET,
            expiresAtMs: entry.expiresAtMs,
            key,
            value: entry.value,
          });
          await writeAllAt(tmpHandle, frame, writeOffset);
          writeOffset += frame.length;
        }

        await tmpHandle.sync();
        await tmpHandle.close();
        tmpHandle = null;

        // Release the active WAL handle before renaming so atomic replacement
        // also succeeds cleanly on Windows.
        await activeHandle.close();
        this.handle = null;

        await fs.rename(tmpPath, this.walPath);
        tempFileExists = false;

        await trySyncDirectory(path.dirname(this.walPath));

        const nextHandle = await fs.open(
          this.walPath,
          fsConstants.O_RDWR | fsConstants.O_CREAT,
          0o644,
        );
        try {
          const report = await this.loadFromHandle(nextHandle);
          this.handle = nextHandle;
          this.compactionCount += 1;

          return {
            beforeBytes,
            afterBytes: report.validBytes,
            reclaimedBytes: Math.max(0, beforeBytes - report.validBytes),
            survivingKeys: report.liveKeys,
            droppedRecords: Math.max(0, beforeRecords - report.recordsReplayed),
          };
        } catch (error) {
          await nextHandle.close().catch(() => undefined);
          throw error;
        }
      } catch (error) {
        if (tmpHandle !== null) {
          await tmpHandle.close().catch(() => undefined);
        }
        if (tempFileExists) {
          await fs.rm(tmpPath, { force: true }).catch(() => undefined);
        }
        if (this.handle === null && this.opened) {
          this.handle = await fs
            .open(this.walPath, fsConstants.O_RDWR | fsConstants.O_CREAT, 0o644)
            .catch(() => null);
        }
        throw error;
      }
    });
  }

  /**
   * Returns a point-in-time snapshot of engine sizes and record metrics.
   */
  stats(): EngineStats {
    this.pruneExpiredEntries();
    const liveKeys = this.entries.size;
    return {
      walPath: this.walPath,
      isOpen: this.opened,
      liveKeys,
      totalRecordsInWal: this.totalRecordsInWal,
      deadRecordsInWal: Math.max(0, this.totalRecordsInWal - liveKeys),
      walBytes: this.walBytes,
      compactionCount: this.compactionCount,
      truncatedTailBytesRecovered: this.truncatedTailBytesRecovered,
    };
  }

  /**
   * Flushes pending mutations, fsyncs the WAL, and closes the underlying file handle.
   */
  async close(): Promise<void> {
    await this.enqueueWrite(async () => {
      if (!this.opened) {
        return;
      }
      if (this.handle !== null) {
        await this.handle.sync().catch(() => undefined);
        await this.handle.close();
        this.handle = null;
      }
      this.opened = false;
    });
  }

  private async loadFromHandle(handle: fs.FileHandle): Promise<WalRecoveryReport> {
    const fileStat = await handle.stat();
    const raw = await readEntireHandle(handle, fileStat.size);
    const decoded = decodeWalBuffer(raw, {
      allowPartialTail: true,
      maxPayloadBytes: this.maxPayloadBytes,
    });

    this.entries.clear();
    const now = this.clock();
    this.replayRecords(decoded.records, now);

    this.walBytes = decoded.validEndOffset;
    this.totalRecordsInWal = decoded.records.length;

    return {
      recordsReplayed: decoded.records.length,
      validBytes: decoded.validEndOffset,
      truncatedTailBytes: decoded.truncatedTailBytes,
      liveKeys: this.entries.size,
    };
  }

  private replayRecords(records: WalRecord[], now: number): void {
    for (const record of records) {
      if (record.op === WAL_OP.DELETE) {
        this.entries.delete(record.key);
        continue;
      }

      if (record.expiresAtMs !== null && record.expiresAtMs <= now) {
        // Ensure a newer expired SET also clears any earlier permanent value.
        this.entries.delete(record.key);
      } else {
        this.entries.set(record.key, {
          value: record.value,
          expiresAtMs: record.expiresAtMs,
        });
      }
    }
  }

  private isExpired(entry: MemoryEntry, now = this.clock()): boolean {
    return entry.expiresAtMs !== null && entry.expiresAtMs <= now;
  }

  private pruneExpiredEntries(): void {
    const now = this.clock();
    for (const [key, entry] of this.entries) {
      if (this.isExpired(entry, now)) {
        this.entries.delete(key);
      }
    }
  }

  private countLiveEntries(): number {
    this.pruneExpiredEntries();
    return this.entries.size;
  }

  private requireOpen(): void {
    if (!this.opened || this.handle === null) {
      throw new Error("KvStorageEngine is not open; call open() first");
    }
  }

  private requireOpenHandle(): fs.FileHandle {
    this.requireOpen();
    return this.handle!;
  }

  private enqueueWrite<T>(task: () => Promise<T>): Promise<T> {
    const run = this.writeQueue.then(task, task);
    this.writeQueue = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }
}
