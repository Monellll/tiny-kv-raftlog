const IEEE_POLYNOMIAL = 0xedb88320;

const CRC32_TABLE: Uint32Array = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i += 1) {
    let crc = i;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc & 1) !== 0 ? (crc >>> 1) ^ IEEE_POLYNOMIAL : crc >>> 1;
    }
    table[i] = crc >>> 0;
  }
  return table;
})();

/**
 * Computes an IEEE 802.3 CRC32 checksum over a byte slice.
 *
 * Passing a previous checksum as `initial` computes the incremental checksum
 * across multiple contiguous chunks.
 */
export function crc32(data: Uint8Array, initial = 0): number {
  let crc = (initial ^ 0xffffffff) >>> 0;
  for (let i = 0; i < data.length; i += 1) {
    const tableIndex = (crc ^ data[i]!) & 0xff;
    crc = (CRC32_TABLE[tableIndex]! ^ (crc >>> 8)) >>> 0;
  }
  return (crc ^ 0xffffffff) >>> 0;
}
