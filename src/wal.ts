import { Buffer } from "node:buffer";
import { crc32 } from "./crc32.ts";

export const WAL_OP = {
  SET: 1,
  DELETE: 2,
} as const;

export type WalOp = (typeof WAL_OP)[keyof typeof WAL_OP];

/** 4B payloadLen + 4B crc32 */
export const FRAME_HEADER_BYTES = 8;

/** 1B op + 8B expiresAtMs + 4B keyLen */
export const PAYLOAD_HEADER_BYTES = 13;

export const DEFAULT_MAX_PAYLOAD_BYTES = 64 * 1024 * 1024;

export interface WalRecord {
  op: WalOp;
  expiresAtMs: number | null;
  key: string;
  value: Uint8Array;
}

export interface DecodeWalOptions {
  /**
   * When true (default), an incomplete frame at the end of the WAL is treated
   * as a crash-interrupted tail write rather than mid-log corruption.
   */
  allowPartialTail?: boolean;
  /** Maximum permitted payload length per frame (defaults to 64 MiB). */
  maxPayloadBytes?: number;
}

export interface DecodeWalResult {
  records: WalRecord[];
  validEndOffset: number;
  truncatedTailBytes: number;
}

export type WalCorruptionReason =
  | "truncated-header"
  | "truncated-payload"
  | "invalid-payload-length"
  | "payload-too-large"
  | "crc-mismatch"
  | "invalid-op"
  | "invalid-expiry"
  | "invalid-key-length"
  | "unexpected-delete-payload";

export interface CorruptWalDetails {
  offset: number;
  reason: WalCorruptionReason;
  expectedCrc?: number;
  actualCrc?: number;
}

/**
 * Error thrown when a WAL file contains structural or checksum corruption.
 */
export class CorruptWalError extends Error {
  readonly offset: number;
  readonly reason: WalCorruptionReason;
  readonly expectedCrc: number | undefined;
  readonly actualCrc: number | undefined;

  constructor(message: string, details: CorruptWalDetails) {
    super(message);
    this.name = "CorruptWalError";
    this.offset = details.offset;
    this.reason = details.reason;
    this.expectedCrc = details.expectedCrc;
    this.actualCrc = details.actualCrc;
  }
}

function formatHex32(value: number): string {
  return `0x${(value >>> 0).toString(16).padStart(8, "0")}`;
}

/**
 * Serializes a single WAL record into the binary frame layout:
 * `[4B payloadLen][4B crc32][1B op][8B expiresAtMs][4B keyLen][keyBytes][valBytes]`.
 */
export function encodeWalRecord(record: WalRecord): Buffer {
  if (record.op !== WAL_OP.SET && record.op !== WAL_OP.DELETE) {
    throw new RangeError(`Unsupported WAL op: ${String(record.op)}`);
  }
  if (record.expiresAtMs !== null) {
    if (!Number.isFinite(record.expiresAtMs) || record.expiresAtMs < 1) {
      throw new RangeError(`expiresAtMs must be null or >= 1, got ${record.expiresAtMs}`);
    }
  }

  const keyBytes = Buffer.from(record.key, "utf8");
  const valBytes =
    record.op === WAL_OP.DELETE
      ? Buffer.alloc(0)
      : Buffer.from(record.value.buffer, record.value.byteOffset, record.value.byteLength);

  const payloadLen = PAYLOAD_HEADER_BYTES + keyBytes.length + valBytes.length;
  const frame = Buffer.allocUnsafe(FRAME_HEADER_BYTES + payloadLen);

  frame.writeUInt32BE(payloadLen, 0);
  // Payload starts at byte 8
  frame.writeUInt8(record.op, FRAME_HEADER_BYTES);
  const rawExpiry =
    record.expiresAtMs === null ? 0n : BigInt(Math.trunc(record.expiresAtMs));
  frame.writeBigUInt64BE(rawExpiry, FRAME_HEADER_BYTES + 1);
  frame.writeUInt32BE(keyBytes.length, FRAME_HEADER_BYTES + 9);

  const keyOffset = FRAME_HEADER_BYTES + PAYLOAD_HEADER_BYTES;
  keyBytes.copy(frame, keyOffset);
  if (valBytes.length > 0) {
    valBytes.copy(frame, keyOffset + keyBytes.length);
  }

  const checksum = crc32(frame.subarray(FRAME_HEADER_BYTES));
  frame.writeUInt32BE(checksum, 4);

  return frame;
}

/**
 * Sequentially decodes WAL frames from a byte buffer, distinguishing torn
 * tail writes from mid-log CRC or framing corruption.
 */
export function decodeWalBuffer(
  data: Uint8Array,
  options: DecodeWalOptions = {},
): DecodeWalResult {
  const allowPartialTail = options.allowPartialTail ?? true;
  const maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;

  const buf = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  const records: WalRecord[] = [];
  let offset = 0;

  while (offset < buf.length) {
    const remaining = buf.length - offset;
    if (remaining < FRAME_HEADER_BYTES) {
      if (allowPartialTail) {
        return {
          records,
          validEndOffset: offset,
          truncatedTailBytes: remaining,
        };
      }
      throw new CorruptWalError(
        `Truncated WAL frame header at offset ${offset} (${remaining} bytes remaining)`,
        { offset, reason: "truncated-header" },
      );
    }

    const payloadLen = buf.readUInt32BE(offset);
    const expectedCrc = buf.readUInt32BE(offset + 4);

    if (payloadLen < PAYLOAD_HEADER_BYTES) {
      throw new CorruptWalError(
        `Invalid WAL payload length ${payloadLen} at offset ${offset}`,
        { offset, reason: "invalid-payload-length" },
      );
    }

    if (payloadLen > maxPayloadBytes) {
      throw new CorruptWalError(
        `WAL payload length ${payloadLen} exceeds maximum ${maxPayloadBytes} at offset ${offset}`,
        { offset, reason: "payload-too-large" },
      );
    }

    const payloadStart = offset + FRAME_HEADER_BYTES;
    const frameEnd = payloadStart + payloadLen;

    if (frameEnd > buf.length) {
      if (allowPartialTail) {
        return {
          records,
          validEndOffset: offset,
          truncatedTailBytes: remaining,
        };
      }
      throw new CorruptWalError(
        `Truncated WAL frame payload at offset ${offset} (expected ${payloadLen} payload bytes, ${remaining - FRAME_HEADER_BYTES} available)`,
        { offset, reason: "truncated-payload" },
      );
    }

    const payloadSlice = buf.subarray(payloadStart, frameEnd);
    const actualCrc = crc32(payloadSlice);
    if (actualCrc !== expectedCrc) {
      throw new CorruptWalError(
        `WAL CRC32 mismatch at offset ${offset}: expected ${formatHex32(expectedCrc)}, got ${formatHex32(actualCrc)}`,
        {
          offset,
          reason: "crc-mismatch",
          expectedCrc,
          actualCrc,
        },
      );
    }

    const op = buf.readUInt8(payloadStart);
    if (op !== WAL_OP.SET && op !== WAL_OP.DELETE) {
      throw new CorruptWalError(
        `Invalid WAL operation code ${op} at offset ${offset}`,
        { offset, reason: "invalid-op" },
      );
    }

    const rawExpiry = buf.readBigUInt64BE(payloadStart + 1);
    if (rawExpiry > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new CorruptWalError(
        `WAL expiry timestamp overflows safe integer at offset ${offset}`,
        { offset, reason: "invalid-expiry" },
      );
    }
    const expiresAtMs = rawExpiry === 0n ? null : Number(rawExpiry);

    const keyLen = buf.readUInt32BE(payloadStart + 9);
    if (PAYLOAD_HEADER_BYTES + keyLen > payloadLen) {
      throw new CorruptWalError(
        `Invalid key length ${keyLen} for payload length ${payloadLen} at offset ${offset}`,
        { offset, reason: "invalid-key-length" },
      );
    }

    const keyStart = payloadStart + PAYLOAD_HEADER_BYTES;
    const valStart = keyStart + keyLen;

    if (op === WAL_OP.DELETE && valStart !== frameEnd) {
      throw new CorruptWalError(
        `DELETE record at offset ${offset} unexpectedly contains value bytes`,
        { offset, reason: "unexpected-delete-payload" },
      );
    }

    const key = buf.subarray(keyStart, valStart).toString("utf8");
    const value = Uint8Array.from(buf.subarray(valStart, frameEnd));

    records.push({
      op,
      expiresAtMs,
      key,
      value,
    });

    offset = frameEnd;
  }

  return {
    records,
    validEndOffset: offset,
    truncatedTailBytes: 0,
  };
}
