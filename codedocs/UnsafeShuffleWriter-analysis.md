# UnsafeShuffleWriter: Serialization, Deserialization & Shuffle File Writing

## Overview

`UnsafeShuffleWriter` is a specialized `ShuffleWriter` that operates on **pre-serialized (binary) data**. It serializes records eagerly up front, then sorts and spills the raw bytes—never deserializing them again. This is its key advantage over the regular `SortShuffleWriter`.

---

## 1. Serialization (Record Ingestion)

### Entry Point: `write()` → `insertRecordIntoSorter()`

Serialization happens **one record at a time** inside `insertRecordIntoSorter()`:

1. **Determine the partition**: The key is extracted from the record (`record._1()`), and the `Partitioner.getPartition(key)` computes which reduce partition the record belongs to.

2. **Serialize the key and value into an in-memory byte buffer**:
   - A reusable `MyByteArrayOutputStream` (`serBuffer`, initialized to **1 MB**) is **reset** each time.
   - A `SerializationStream` (`serOutputStream`), wrapping `serBuffer`, writes the key and value in serialized form:
     ```
     serOutputStream.writeKey(key, OBJECT_CLASS_TAG)
     serOutputStream.writeValue(record._2(), OBJECT_CLASS_TAG)
     serOutputStream.flush()
     ```
   - After the flush, `serBuffer` contains the **serialized bytes** of one key-value pair.

3. **Insert the serialized bytes into the sorter**:
   ```
   sorter.insertRecord(serBuffer.getBuf(), Platform.BYTE_ARRAY_OFFSET, serializedRecordSize, partitionId)
   ```
   - The raw byte array and its length are passed to `ShuffleExternalSorter`.
   - The sorter stores these bytes in **off-heap or on-heap pages** managed by `TaskMemoryManager`.
   - The sorter only tracks **partition ID** (encoded in a pointer/record address), not the key—there is **no key-based sorting**, only partition-based sorting.

### Key Insight — "Unsafe" Serialization
- Records are serialized **once** and never deserialized during the shuffle write process.
- The sorter operates entirely on opaque serialized byte sequences, which avoids the overhead of deserialization/re-serialization during sorting and spilling.
- `MyByteArrayOutputStream` exposes the internal `byte[] buf` directly via `getBuf()` to avoid an array copy.

---

## 2. Deserialization

**`UnsafeShuffleWriter` does NOT perform deserialization.** This is by design:

- Records are serialized in `insertRecordIntoSorter()` and remain in serialized form through sorting, spilling, and merging.
- Deserialization only happens later on the **reduce side** when a `ShuffleReader` reads the shuffle output file.
- During the **slow merge** path (`mergeSpillsWithFileStream` with a `compressionCodec`), spill data is decompressed and recompressed, but this is **codec-level decompression/compression of byte streams**, NOT object-level deserialization/serialization.

---

## 3. Spilling to Disk

When `ShuffleExternalSorter` runs out of memory (or is explicitly triggered), it:

- Sorts records **by partition ID** (not by key).
- Writes them out to a **spill file** on disk, grouped by partition.
- Each spill produces a `SpillInfo` object containing the spill `File` and an array of `partitionLengths` (bytes per partition in that spill file).

---

## 4. Writing the Final Shuffle Output File

After all records are inserted, `closeAndWriteOutput()` is called, which triggers `mergeSpills()`.

### Case A: 0 Spills (all data fit in memory)
- Creates a `ShuffleMapOutputWriter` and immediately commits with empty checksum values.
- Produces an output file with zero-length partitions.

### Case B: 1 Spill (common fast path)
- **Optimization**: If a `SingleSpillShuffleMapOutputWriter` is available, the single spill file is **directly transferred** as the final output via `transferMapSpillFile()` — no copying needed.
- Otherwise, falls through to `mergeSpillsUsingStandardWriter()`.

### Case C: Multiple Spills (merge required)
Calls `mergeSpillsUsingStandardWriter()`, which selects one of **three merge strategies**:

#### Strategy 1: `mergeSpillsWithTransferTo` (TransferTo-based Fast Merge)
- **Used when**: fast merge is enabled, the compression codec supports stream concatenation, `transferTo` is enabled, and encryption is disabled.
- Opens each spill file as a `FileChannel`.
- For each partition, uses NIO `Utils.copyFileStreamNIO()` (which uses `FileChannel.transferTo()`) to copy raw bytes from each spill file's partition segment directly to the output channel.
- **Fastest path**: zero-copy kernel-level transfer, no user-space buffering.

```
  private[spark] def supportsConcatenationOfSerializedStreams(codec: CompressionCodec): Boolean = {
    (codec.isInstanceOf[SnappyCompressionCodec] || codec.isInstanceOf[LZFCompressionCodec]
      || codec.isInstanceOf[LZ4CompressionCodec] || codec.isInstanceOf[ZStdCompressionCodec])
  }
```

#### Strategy 2: `mergeSpillsWithFileStream` (FileStream-based Fast Merge, `compressionCodec = null`)
- **Used when**: fast merge is supported but `transferTo` is disabled or encryption is enabled.
- Opens each spill file as a `NioBufferedFileInputStream`.
- For each partition, reads raw compressed bytes from each spill and writes them directly to the output, using `ByteStreams.copy()`.
- Wraps for encryption if needed, but does **not** decompress/recompress (codec is `null` → raw byte copy).

#### Strategy 3: `mergeSpillsWithFileStream` (Slow Merge, `compressionCodec != null`)
- **Used when**: the compression codec does NOT support concatenation of compressed streams (e.g., certain codecs where you can't just concatenate two compressed blocks).
- For each partition: opens a **compressed output stream** on the partition writer.
- For each spill: wraps the spill's partition segment in a **compressed input stream** (decompresses), then copies decompressed bytes into the compressed output stream (recompresses).
- This is the **slowest path** because it decompresses and recompresses all data.

### Final Commit
After merging, `mapWriter.commitAllPartitions(checksums)` is called, which:
- Finalizes the output file.
- Returns the `partitionLengths` array (bytes per partition in the final file).

A `MapStatus` is then created from `partitionLengths`, which tells the driver (and reducers) where to find each partition's data and how large it is.

---

## Summary Data Flow

```
Records (K,V)
    │
    ▼
insertRecordIntoSorter()
    │  serialize key+value → byte[]
    │  determine partitionId
    ▼
ShuffleExternalSorter (in-memory pages)
    │  sorts by partitionId
    │  spills to disk when memory pressure
    ▼
Spill Files (SpillInfo[])
    │  each file: partitions contiguous, bytes per partition tracked
    ▼
mergeSpills()
    │  0 spills → empty commit
    │  1 spill  → direct transfer (fast) or standard merge
    │  N spills → transferTo / fileStream fast / fileStream slow
    ▼
Final Shuffle Output File + MapStatus
    │  one contiguous file, partitionLengths index
    ▼
Reduce-side ShuffleReader deserializes on read
```

## Key Design Points

- **Serialization is eager and one-time**: no re-serialization ever occurs.
- **No key-based sort**: only partition-based sort (this is why `UnsafeShuffleWriter` cannot be used when map-side combine or key ordering is required).
- **Max partitions limit**: capped at `MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE` (16,777,216) because the partition ID must fit in the sort pointer encoding.
- **Three-tiered merge strategy** optimizes for the common case (NIO transferTo) while falling back gracefully for encryption or unsupported codecs.

