# ShuffleExternalSorter: Algorithm, Architecture, Pros & Cons

## 1. Overview

`ShuffleExternalSorter` is a specialized external sorter designed exclusively for Spark's **sort-based shuffle** (used by `UnsafeShuffleWriter`). It operates entirely on **serialized binary records** using Spark's Tungsten unsafe memory management, avoiding Java object overhead. It extends `MemoryConsumer`, meaning it participates in Spark's cooperative memory management framework and can be asked to spill by the `TaskMemoryManager` when other consumers need memory.

Unlike the general-purpose `ExternalSorter` (used by `SortShuffleWriter`), this sorter:
- Only sorts by **partition ID** (no key-based sorting).
- Operates on **raw bytes** (never deserializes records).
- Does **not** merge its own spill files — merging is delegated to `UnsafeShuffleWriter`.

---

## 2. Core Data Structures

### 2.1 Data Pages (`LinkedList<MemoryBlock> allocatedPages`)

Serialized records are stored in **memory pages** (large contiguous byte arrays or off-heap memory regions) allocated through `TaskMemoryManager`. Each record is stored as:

```
[ record length (4 or 8 bytes, UnsafeAlignedOffset) ][ serialized key-value bytes ]
```

- `currentPage`: the page currently being appended to.
- `pageCursor`: the write position within `currentPage`.
- When a page fills up, a new page is allocated and added to `allocatedPages`.

### 2.2 Pointer Array (`ShuffleInMemorySorter`)

A `LongArray` where each entry is a **packed 8-byte word** (`PackedRecordPointer`) encoding:

```
[24-bit partition ID][13-bit page number][27-bit offset in page]
```

This design means:
- **Max partition ID**: 2^24 - 1 = 16,777,215
- **Max page size**: 2^27 = 128 MB
- **Max addressable pages**: 2^13 = 8,192
- **Max addressable memory per task**: 8,192 × 128 MB = **1 TB**

The pointer array is the only thing that gets sorted — records in data pages are never moved. This is a **pointer-based sort** (similar to AlphaSort), which avoids the cost of moving large variable-length records during sorting.

### 2.3 Spill Metadata (`LinkedList<SpillInfo>`)

Each spill produces a `SpillInfo` containing:
- `File file`: the temporary spill file on disk.
- `long[] partitionLengths`: bytes written per partition in that spill file.
- `TempShuffleBlockId blockId`: the block ID for the spill file.

### 2.4 Partition Checksums (`Checksum[]`)

Optional per-partition checksum calculators (when shuffle checksum is enabled), used for data integrity verification.

---

## 3. Algorithm: Step by Step

### 3.1 Record Insertion (`insertRecord`)

```
insertRecord(Object recordBase, long recordOffset, int length, int partitionId)
```

1. **Spill threshold check**: If the number of records in the in-memory sorter reaches `numElementsForSpillThreshold` (default: `Integer.MAX_VALUE`, configurable via `spark.shuffle.spill.numElementsForceSpillThreshold`), trigger a spill.

2. **Grow pointer array if necessary** (`growPointerArrayIfNecessary`):
   - If `ShuffleInMemorySorter` has no room for another record, attempt to double the pointer array.
   - Doubling calls `allocateArray()` which may itself trigger a spill (via the `MemoryConsumer` framework) if memory is tight.
   - If the doubled array is too large for a single page (`TooLargePageException`), spill immediately.
   - If `SparkOutOfMemoryError` is thrown and spilling still doesn't free enough, propagate the error.

3. **Acquire a new data page if necessary** (`acquireNewPageIfNecessary`):
   - If `currentPage` is `null` or doesn't have `length + uaoSize` bytes remaining, allocate a new page.
   - The new page is added to `allocatedPages`.

4. **Copy the record into the data page**:
   - Encode the current page + cursor position into a `recordAddress` (via `TaskMemoryManager.encodePageNumberAndOffset`).
   - Write the record length at `pageCursor` using `UnsafeAlignedOffset.putSize`.
   - Copy the serialized bytes from the source buffer into the page using `Platform.copyMemory`.
   - Advance `pageCursor`.

5. **Insert the pointer into the in-memory sorter**:
   - `inMemSorter.insertRecord(recordAddress, partitionId)` packs the address and partition ID into a single `long` and appends it to the pointer array.

### 3.2 Spilling (`spill`)

Triggered by:
- The `MemoryConsumer` framework (cooperative spilling when another consumer needs memory).
- Exceeding `numElementsForSpillThreshold`.
- Failing to allocate memory for the pointer array or data pages.

Steps:
1. Call `writeSortedFile(isFinalFile = false)`.
2. Free all data pages (`freeMemory()`) — returns memory to the `TaskMemoryManager`.
3. Reset the `ShuffleInMemorySorter` (clear the pointer array but keep the allocated array).
4. Update task metrics (`memoryBytesSpilled`).

### 3.3 Writing a Sorted File (`writeSortedFile`)

This is the core spill/write algorithm:

1. **Sort the pointer array**: `inMemSorter.getSortedIterator()` sorts the packed pointers. Two sorting algorithms are supported:
   - **Radix sort** (default, enabled via `spark.shuffle.sort.useRadixSort`): Sorts the 24-bit partition ID bytes (byte indices 5–7) using `RadixSort.sort()`. O(n) time, but requires the pointer array to be 2× the used size (half for buffer).
   - **Tim sort** (fallback): Uses a comparison-based `Sorter` with `ShuffleSortDataFormat`. O(n log n) time, requires 1.5× the used size as buffer.

2. **Create a spill file**: `blockManager.diskBlockManager().createTempShuffleBlock()` creates a temporary file. A `SpillInfo` is created to track partition lengths.

3. **Write records partition by partition**:
   - Open a `DiskBlockObjectWriter` with a `DummySerializerInstance` (the writer uses raw `write()` calls, not serialization).
   - Iterate through sorted pointers. For each record:
     - Extract the partition ID. When the partition changes, commit the current segment and record its length in `spillInfo.partitionLengths[partition]`.
     - Decode the record pointer to get the page and offset.
     - Read the record length from the page header.
     - Copy the record bytes from the data page into a temporary `writeBuffer` (1 MB by default), then write the buffer to the `DiskBlockObjectWriter`. This handles records larger than the buffer by looping.
   - After the last record, commit the final segment.

4. **Update metrics**: For spill files (not the final file), record bytes written as disk spill metrics rather than shuffle write metrics.

**Key detail**: The `DiskBlockObjectWriter` internally handles buffering, compression (`spark.shuffle.compress`), and optional encryption. The serialized bytes are written through the compression/encryption stack, so spill files are compressed.

### 3.4 Closing (`closeAndGetSpills`)

1. Write any remaining in-memory records as a "final" sorted file. If there were no prior spills, this file is marked as `isFinalFile = true` (its bytes count as shuffle write bytes, not spill bytes).
2. Free all memory (data pages + in-memory sorter).
3. Return the array of `SpillInfo` objects to the caller (`UnsafeShuffleWriter`).

---

## 4. Memory Management

### 4.1 Two Pools of Memory

The sorter consumes memory in two pools:
- **Data pages**: Variable-sized `MemoryBlock` allocations holding serialized records.
- **Pointer array**: A `LongArray` (8 bytes per record) holding the packed pointers.

Total memory usage = sum of all page sizes + pointer array size.

### 4.2 Cooperative Spilling

As a `MemoryConsumer`, the sorter can be asked to spill by the `TaskMemoryManager` when other consumers (e.g., aggregation hash maps, other sorters) need memory. The `spill(long size, MemoryConsumer trigger)` method:
- Only spills if the trigger is `this` (avoids recursive spilling).
- Only spills if there are records in the in-memory sorter.
- Returns the amount of memory freed.

### 4.3 Page Size Constraints

Maximum page size is `min(PackedRecordPointer.MAXIMUM_PAGE_SIZE_BYTES, taskMemoryManager.pageSizeBytes())` = min(128 MB, configured page size). This ensures that offsets within a page fit in 27 bits.

---

## 5. Spill File Format

Each spill file is a **single contiguous file** with partitions written sequentially:

```
┌─────────────────────────────┐
│ Partition 0 records         │  ← compressed stream of serialized key-value bytes
│ (may be empty)              │
├─────────────────────────────┤
│ Partition 1 records         │
├─────────────────────────────┤
│ ...                         │
├─────────────────────────────┤
│ Partition N-1 records       │
└─────────────────────────────┘
```

- Each partition's data is a **compressed, possibly encrypted stream** of serialized records.
- The `partitionLengths` array in `SpillInfo` records the byte length of each partition's segment in the file, enabling random access.
- Within each partition, records are in **insertion order** (partition sort is stable within the same partition because records with the same partition ID maintain their relative order from insertion).

---

## 6. Interaction with UnsafeShuffleWriter

```
UnsafeShuffleWriter                     ShuffleExternalSorter
      │                                        │
      │  serialize(K,V) → byte[]               │
      │──── insertRecord(bytes, partitionId) ──►│
      │                                        │── copy to data page
      │                                        │── insert pointer to InMemorySorter
      │                                        │
      │  (memory pressure)                     │
      │                                        │── spill(): sort + writeSortedFile()
      │                                        │── freeMemory()
      │                                        │
      │  closeAndGetSpills() ─────────────────►│── writeSortedFile(final)
      │◄─── SpillInfo[] ──────────────────────│── freeMemory()
      │                                        │
      │  mergeSpills(SpillInfo[])              │
      │  → final shuffle output file           │
```

---

## 7. Pros

### 7.1 Operates on Serialized Data (No Deserialization Overhead)
- Records are serialized once by `UnsafeShuffleWriter` and never deserialized again during the shuffle write.
- Sorting, spilling, and merging all operate on raw bytes.
- This eliminates the cost of deserialization/re-serialization that `ExternalSorter` incurs during merging.

### 7.2 Compact Pointer Representation
- Each record is represented by a single 8-byte `long` in the sort array (partition ID + memory address packed together).
- This is much more cache-friendly than sorting objects with multiple pointer indirections.
- Sorting 8-byte longs is extremely fast — fits well in CPU cache lines.

### 7.3 Radix Sort for Partition IDs
- When enabled (default), radix sort provides **O(n) time complexity** for sorting by partition ID.
- Only 3 bytes (24-bit partition ID) need to be sorted, making radix sort very efficient.
- Compared to comparison-based sorts (O(n log n)), this is significantly faster for large record counts.

### 7.4 Off-Heap Memory Support
- Through Tungsten's `TaskMemoryManager`, data pages can be allocated **off-heap**, reducing GC pressure.
- This is critical for large shuffles where GC pauses can be a bottleneck.

### 7.5 Pointer-Based Sort (No Record Movement)
- Only the 8-byte pointers are shuffled during sorting; the actual variable-length records in data pages are never moved.
- This is dramatically faster than sorting variable-length records directly, especially when records are large.

### 7.6 Cooperative Memory Management
- Participates in Spark's `MemoryConsumer` framework, allowing graceful degradation under memory pressure.
- Can be triggered to spill by other consumers, enabling fair memory sharing within a task.

### 7.7 Efficient Spill File Format
- Spill files are written with records grouped by partition, so the `UnsafeShuffleWriter` can merge them efficiently using NIO `transferTo` (zero-copy) or simple stream concatenation.
- No merge-sort needed for spill files because each spill is already partitioned. Merging just concatenates same-partition segments from different spills.

### 7.8 No Merge in the Sorter Itself
- Unlike `ExternalSorter`, which performs a merge-sort across spill files, `ShuffleExternalSorter` just writes spills independently.
- Merging is done later in `UnsafeShuffleWriter` with optimized strategies (NIO transferTo, stream concatenation), which is simpler and faster.

### 7.9 Single-Spill Optimization
- If there's only one spill (very common for well-sized tasks), `UnsafeShuffleWriter` can directly transfer the spill file as the final output, avoiding any merge work.

---

## 8. Cons

### 8.1 No Key-Based Sorting
- Can only sort by **partition ID**, not by key.
- Cannot be used when the shuffle requires **sorted output within partitions** (e.g., `sortByKey`, `repartitionAndSortWithinPartitions`).
- Cannot support **map-side aggregation** (e.g., `reduceByKey`), which requires grouping records by key.

### 8.2 Maximum Partition Limit
- The 24-bit partition ID encoding limits the number of reduce partitions to **16,777,215** (about 16 million).
- While this is a large number, it's a hard architectural limit that doesn't exist in the general `ExternalSorter`.

### 8.3 Maximum Page Size of 128 MB
- The 27-bit offset encoding limits each data page to **128 MB**.
- Individual records that exceed the page size cannot be stored in normal pages (though in practice, this is rarely an issue since individual serialized records are usually much smaller).

### 8.4 Requires Serializer to Support Relocation
- The serializer must support **relocation of serialized objects** (i.e., serialized bytes can be moved/copied without invalidating them).
- `KryoSerializer` and `UnsafeRowSerializer` support this; Java's built-in `ObjectOutputStream` does not.
- This restricts which serializers can be used with `UnsafeShuffleWriter`.

### 8.5 Extra Memory Copy During Insertion
- Each record is first serialized into a `ByteArrayOutputStream` in `UnsafeShuffleWriter`, then **copied** into a data page via `Platform.copyMemory`.
- This is an extra memcpy compared to serializing directly into the data page (though it simplifies the code since the record size isn't known until serialization completes).

### 8.6 Write Amplification with Multiple Spills
- Data is written to disk once per spill, then read and written again during merge.
- With many spills, this leads to significant **write amplification** (data is written 2× or more to disk).
- The general `ExternalSorter` has the same issue, but the problem is amplified here because there's no in-sorter merge-sort to reduce the number of files.

### 8.7 No Partial Aggregation / Combiner Support
- Cannot apply a combiner function (e.g., `mapSideCombine` in `reduceByKey`) because records are opaque serialized bytes.
- This means more data may be shuffled across the network compared to a writer that supports map-side combining.

### 8.8 Pointer Array Memory Overhead
- Each record consumes 8 bytes in the pointer array, in addition to the serialized data.
- For very small records, this overhead can be proportionally significant.
- Radix sort requires the pointer array to be **2× the used portion** (half reserved as buffer), so effective capacity is only 50% of the allocated array.

### 8.9 Data Pages Not Recycled Across Spills
- When a spill occurs, all data pages are freed. New pages must be allocated for subsequent records.
- The code comments acknowledge this: *"in principle we could recycle these pages across spills"*.
- This causes more frequent allocation/deallocation churn with the `TaskMemoryManager`.

### 8.10 Spill Files Not Merged Incrementally
- All spill files are kept on disk until `closeAndGetSpills()`. With many spills, this can consume significant **temporary disk space** (the sum of all spill file sizes, before the final merge).
- An incremental merge approach could reduce peak disk usage.

---

## 9. When Is ShuffleExternalSorter Used?

`SortShuffleManager` selects `UnsafeShuffleWriter` (and thus `ShuffleExternalSorter`) when ALL of the following conditions are met:

1. **No map-side aggregation** (`mapSideCombine = false`).
2. **Serializer supports relocation** (e.g., `KryoSerializer`).
3. **Number of reduce partitions ≤ 16,777,215**.

Otherwise, the general `SortShuffleWriter` with `ExternalSorter` is used.

---

## 10. Comparison with ExternalSorter

| Feature | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| Sort criteria | Partition ID only | Partition ID + optional key ordering |
| Data format | Serialized bytes (opaque) | Deserialized Java objects |
| Combiner support | No | Yes |
| Sort algorithm | Radix sort (O(n)) / Tim sort | Tim sort (O(n log n)) |
| Memory model | Tungsten (off-heap capable) | JVM heap objects |
| Spill merge | Delegated to UnsafeShuffleWriter | Built-in merge-sort |
| Serialization cost | Once (at insertion) | Multiple times (insert, spill, merge) |
| GC pressure | Low (off-heap, binary data) | High (Java objects on heap) |
| Max partitions | 16,777,215 | Unlimited |

---

## 11. Summary

`ShuffleExternalSorter` is a highly optimized, **binary-data-only, partition-sort-only** external sorter. Its algorithm is:

1. **Append** serialized records into Tungsten memory pages.
2. **Track** each record with an 8-byte packed pointer (partition ID + address).
3. **Sort** the pointer array by partition ID using radix sort.
4. **Spill** sorted records to compressed on-disk files, grouped by partition.
5. **Repeat** steps 1–4 as needed under memory pressure.
6. **Return** all spill file metadata to `UnsafeShuffleWriter` for final merging.

Its design trades generality (no key sort, no combiner, partition limit) for **raw performance** (O(n) radix sort, zero-deserialization, cache-friendly pointer sort, off-heap memory, NIO-optimized merge paths). For the common case of a large, non-aggregated shuffle with a relocatable serializer, it delivers significantly better performance than the general-purpose `ExternalSorter`.

