# ExternalSorter: Algorithm, Architecture, Pros & Cons

## 1. Overview

`ExternalSorter[K, V, C]` is Spark's **general-purpose external sort-merge** engine used by `SortShuffleWriter` (and also by `cogroup`, `sortByKey`, etc.). It operates on **deserialized Java/Scala objects**, supports optional **map-side aggregation** (combiners), optional **key ordering**, and performs a full **merge-sort** across spill files when producing output.

It extends `Spillable`, which is a `MemoryConsumer` that participates in Spark's cooperative on-heap memory management and implements the spill-triggering logic.

---

## 2. Core Data Structures

### 2.1 In-Memory Storage (Two Modes)

The choice depends on whether an `Aggregator` is provided:

#### With Aggregator → `PartitionedAppendOnlyMap[K, C]`
- An open-addressing hash map keyed by `(partitionId, K)`, valued by `C` (combiner).
- Supports **in-place aggregation**: when a key already exists, the `mergeValue` function combines the new value into the existing combiner.
- Extends `SizeTrackingAppendOnlyMap` which periodically samples and estimates its byte size.

#### Without Aggregator → `PartitionedPairBuffer[K, C]`
- A simple growable array of `(partitionId, K, V)` tuples (stored as `AnyRef[]` with 2 slots per entry).
- Maximum capacity: ~1 billion elements.
- No deduplication or aggregation — just appends.
- Also extends `SizeTracker` for memory estimation.

### 2.2 Spill Metadata (`SpilledFile`)

Each spill produces a `SpilledFile` containing:
- `file: File` — the temporary spill file on disk.
- `blockId: BlockId` — the block identifier.
- `serializerBatchSizes: Array[Long]` — byte sizes of serialization batches (the serialization stream is periodically reset to limit reference-tracking map growth).
- `elementsPerPartition: Array[Long]` — number of elements per partition in the spill file.

### 2.3 Key Comparator

- If an explicit `Ordering[K]` is provided → use it (total ordering).
- If only an `Aggregator` is provided (no explicit ordering) → use **hash code ordering** (partial ordering: keys with the same hash are considered "equal" by the comparator, but may not actually be equal).
- If neither → no comparator (only partition-level grouping, records within a partition are unordered).

---

## 3. Algorithm: Step by Step

### 3.1 Record Insertion (`insertAll`)

```scala
def insertAll(records: Iterator[Product2[K, V]]): Unit
```

**With Aggregator (map-side combine)**:
1. For each record `(K, V)`:
   - Compute the partition ID: `getPartition(key)`.
   - Call `map.changeValue((partitionId, key), update)` where `update` either creates a new combiner or merges the value into an existing one.
   - Call `maybeSpillCollection(usingMap = true)`.

**Without Aggregator**:
1. For each record `(K, V)`:
   - Compute the partition ID.
   - Call `buffer.insert(partitionId, key, value)`.
   - Call `maybeSpillCollection(usingMap = false)`.

### 3.2 Spill Triggering (`maybeSpillCollection` → `Spillable.maybeSpill`)

The `Spillable` base class controls when to spill:

1. **Every 32 elements**, if `currentMemory >= myMemoryThreshold`:
   - Attempt to **acquire more memory** from the `TaskMemoryManager` (request 2× current - threshold).
   - If granted enough, raise the threshold and continue.
   - If not granted enough (currentMemory still ≥ threshold), **trigger a spill**.
2. **Force spill** if `elementsRead > numElementsForceSpillThreshold` (configurable, default `Integer.MAX_VALUE`).
3. The `TaskMemoryManager` can also call `spill(size, trigger)` from another `MemoryConsumer`, triggering `forceSpill()`.

After spilling, the in-memory collection (`map` or `buffer`) is replaced with a fresh empty instance.

### 3.3 Spilling to Disk (`spillMemoryIteratorToDisk`)

1. **Sort the in-memory collection**: `collection.destructiveSortedWritablePartitionedIterator(comparator)` sorts by `(partitionId, key)` using the configured comparator.

2. **Create a temporary shuffle block file** via `diskBlockManager.createTempShuffleBlock()`.

3. **Write records using `DiskBlockObjectWriter`**:
   - The writer uses the **real serializer** (`serInstance`) — records are serialized through a `SerializationStream`.
   - Records are written in **batches** of `serializerBatchSize` (default 10,000). After each batch, the serialization stream is committed, recording the batch segment length in `batchSizes`.
   - This batching bounds the size of reference-tracking maps inside Java serialization.
   - The writer also applies compression (`spark.shuffle.compress`) and optional encryption.

4. **Track per-partition element counts** in `elementsPerPartition` array.

5. Return a `SpilledFile` with the file, batch sizes, and element counts.

**Key difference from ShuffleExternalSorter**: Records are **serialized during spilling** (they exist as Java objects in memory, and get serialized when written to disk). This means each spill involves full serialization overhead.

### 3.4 Merge Phase (`merge`)

When output is requested (via `partitionedIterator` or `writePartitionedMapOutput`), all spill files and in-memory data are merged:

1. **Create a `SpillReader`** for each spill file.
2. **For each partition** (0 to numPartitions-1):
   - Collect iterators from each spill file's partition data + the in-memory data for that partition.
   - Apply one of three merge strategies:

#### Strategy A: Merge with Aggregation (`aggregator.isDefined`)
- `mergeWithAggregation(iterators, mergeCombiners, keyComparator, totalOrder)`
- **If total ordering available**: merge-sort all iterators, then linearly scan to combine adjacent equal keys.
- **If only partial ordering (hash-based)**: merge-sort, then group keys with the same hash code and compare them for actual equality using `==`. This handles hash collisions correctly but is O(n²) in the worst case for keys with the same hash.

#### Strategy B: Merge with Ordering (no aggregation)
- `mergeSort(iterators, ordering)` — standard k-way merge-sort using a priority queue (min-heap).
- Returns elements in sorted key order within each partition.

#### Strategy C: No Aggregation, No Ordering
- Simply **concatenates** all iterators (flatten). No merge-sort needed.

### 3.5 Reading Spill Files (`SpillReader`)

The `SpillReader` is a sophisticated reader that:

1. **Navigates batches**: Uses `batchOffsets` (cumulative batch sizes) to seek to the correct position in the file for each serialization batch.
2. **Deserializes records**: Opens a `DeserializationStream` per batch, reading `(K, C)` pairs.
3. **Tracks partition boundaries**: Uses `elementsPerPartition` to know when one partition ends and the next begins.
4. **Handles batch boundaries**: When a batch is exhausted, automatically opens the next batch's stream.

**Key detail**: Each batch creates a new `DeserializationStream`, which means a new deserialization context (reference-tracking map). This is why batching helps limit memory usage during deserialization.

### 3.6 Output Writing (`writePartitionedMapOutput`)

Called by `SortShuffleWriter` to produce the final shuffle output:

**If no spills** (all data in memory):
- Sort the in-memory collection.
- Write each partition's records directly through `ShufflePartitionPairsWriter` (serializes and writes).
- No merge needed.

**If spills exist**:
- Call `partitionedIterator` to get the merged iterator over all spills + in-memory data.
- For each partition, serialize and write all merged records through `ShufflePartitionPairsWriter`.
- Records are **re-serialized** during this final write (they were deserialized during merge).

---

## 4. Memory Management

### 4.1 On-Heap Only

Unlike `ShuffleExternalSorter`, `ExternalSorter` (via `Spillable`) always uses `MemoryMode.ON_HEAP`. All data structures (`PartitionedAppendOnlyMap`, `PartitionedPairBuffer`) are standard JVM objects on the Java heap.

### 4.2 Size Estimation

Memory usage is not precisely tracked. Instead, `SizeTracker` periodically **samples** the collection and estimates its size using `SizeEstimator`. This estimation:
- Samples after every power-of-2 insertions.
- Uses exponential smoothing to estimate growth rate.
- Is approximate (can over- or under-estimate).

### 4.3 Cooperative Spilling

As a `MemoryConsumer`, the `Spillable` base class can be asked to spill by other consumers. However, `forceSpill()` in `ExternalSorter`:
- Returns `false` during shuffle writes (`isShuffleSort = true`), meaning **it cannot be cooperatively spilled during shuffle**.
- Only supports force-spill during non-shuffle iteration (`isShuffleSort = false`), where it spills the `SpillableIterator`.

---

## 5. Spill File Format

```
┌──────────────────────────────────────┐
│ Batch 0                              │
│  ┌────────────────────────────────┐  │
│  │ Compressed/Encrypted stream    │  │
│  │  [key₁][value₁]               │  │
│  │  [key₂][value₂]               │  │
│  │  ... (up to serializerBatchSize)│  │
│  └────────────────────────────────┘  │
├──────────────────────────────────────┤
│ Batch 1                              │
│  ┌────────────────────────────────┐  │
│  │ Compressed/Encrypted stream    │  │
│  │  [key₃][value₃]               │  │
│  │  ...                          │  │
│  └────────────────────────────────┘  │
├──────────────────────────────────────┤
│ ...                                  │
└──────────────────────────────────────┘
```

- Records are written sorted by `(partitionId, key)` across the entire file.
- The file is divided into **serialization batches** (default 10,000 records each).
- Each batch is a separate compressed/encrypted serialization stream.
- Partition boundaries are tracked by `elementsPerPartition` counts, NOT by byte offsets per partition.
- Reading requires **deserialization** — unlike `ShuffleExternalSorter`, you cannot do byte-level random access by partition.

---

## 6. Pros

### 6.1 Full-Featured: Aggregation, Sorting, and Combining
- Supports **map-side combine** via `Aggregator` — can significantly reduce shuffle data volume for operations like `reduceByKey`, `aggregateByKey`.
- Supports **key ordering** within partitions — required for `sortByKey`, `repartitionAndSortWithinPartitions`.
- Can handle both partial ordering (hash-based) and total ordering.

### 6.2 No Partition Limit
- No architectural limit on the number of reduce partitions (unlike `ShuffleExternalSorter`'s 16M limit from 24-bit encoding).

### 6.3 Works with Any Serializer
- Does not require the serializer to support relocation.
- Works with Java serialization, Kryo, or any custom serializer.

### 6.4 Map-Side Combine Reduces Shuffle Data
- When aggregation is enabled, the `PartitionedAppendOnlyMap` combines values in-memory before spilling. This can **dramatically reduce** the amount of data written to disk and shuffled across the network (e.g., `reduceByKey` may reduce millions of records to thousands).

### 6.5 Proper Merge-Sort Across Spills
- Performs a k-way merge-sort across all spill files + in-memory data.
- Produces a single globally sorted (within each partition) output.
- Can merge combiners across spills during the merge phase.

### 6.6 Serialization Batching Bounds Memory
- By resetting the serialization stream every `serializerBatchSize` records, the reference-tracking maps used by Java serialization are bounded, preventing unbounded memory growth during spill reads.

### 6.7 Versatile Usage Beyond Shuffle
- Used by `cogroup`, `sortByKey`, `subtract`, and other operations — not just shuffle.
- The `iterator` method provides a general-purpose sorted/aggregated iterator.

---

## 7. Cons

### 7.1 High Serialization/Deserialization Overhead
- Records are stored as **deserialized Java objects** in memory.
- When spilling, records must be **serialized** to disk.
- When merging, spilled records must be **deserialized** back into objects.
- When writing the final output, records are **re-serialized**.
- Total: up to **3 serialization passes** (insert → spill → merge-deserialize → final-serialize) for spilled data, vs. only 1 for `ShuffleExternalSorter`.

### 7.2 High GC Pressure
- All records are JVM heap objects — creates significant garbage collection pressure.
- The `PartitionedAppendOnlyMap` and `PartitionedPairBuffer` hold Java object references, which the GC must trace.
- Large shuffles can cause long GC pauses.

### 7.3 No Off-Heap Support
- `Spillable` hardcodes `MemoryMode.ON_HEAP`.
- Cannot leverage off-heap memory to reduce GC pressure.

### 7.4 Approximate Memory Estimation
- `SizeTracker` uses sampling + exponential smoothing to **estimate** memory usage.
- This can be inaccurate, leading to:
  - **Under-estimation**: OOM errors before a spill is triggered.
  - **Over-estimation**: Premature/unnecessary spills.

### 7.5 O(n log n) Sorting
- Uses Tim sort (comparison-based), which is O(n log n).
- Slower than `ShuffleExternalSorter`'s O(n) radix sort for partition-only sorting.

### 7.6 Expensive Merge Phase
- The k-way merge-sort requires reading, deserializing, comparing, and re-serializing all records.
- For hash-based aggregation without total ordering, the merge phase can be O(n²) in the worst case (many hash collisions).

### 7.7 Cannot Be Cooperatively Spilled During Shuffle Writes
- `forceSpill()` returns `false` when `isShuffleSort = true`, meaning other memory consumers cannot force this sorter to spill during shuffle writes.
- This can lead to OOM situations in memory-constrained environments.

### 7.8 Object Overhead
- Each key-value pair has JVM object overhead (object headers, pointers, boxing of primitives).
- For small records, this overhead can be 2-5× the actual data size.

### 7.9 Write Amplification
- Spilled data is written to disk (serialized), then read back (deserialized), then written again in the final output (re-serialized).
- With multiple spills, data may be serialized/deserialized multiple times.

---

## 8. When Is ExternalSorter Used?

`SortShuffleManager` selects `SortShuffleWriter` (which uses `ExternalSorter`) when ANY of these conditions are true:
1. **Map-side aggregation is needed** (`mapSideCombine = true`).
2. **The serializer does NOT support relocation** (e.g., Java serialization).
3. **The number of reduce partitions > 16,777,215**.

It is also used directly (not via `SortShuffleWriter`) by:
- `cogroup`, `sortByKey`, `repartitionAndSortWithinPartitions`, `subtract`, etc.

---

---

# Comparison: ShuffleExternalSorter vs ExternalSorter

## Architecture Comparison

| Aspect | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| **Language** | Java | Scala |
| **Used by** | `UnsafeShuffleWriter` | `SortShuffleWriter`, `cogroup`, `sortByKey`, etc. |
| **Base class** | `MemoryConsumer` (direct) | `Spillable` → `MemoryConsumer` |
| **Data representation** | Serialized bytes in Tungsten pages | Deserialized Java objects on JVM heap |
| **Memory mode** | On-heap or Off-heap (Tungsten) | On-heap only |
| **In-memory structure** | `ShuffleInMemorySorter` (LongArray of packed pointers) | `PartitionedAppendOnlyMap` or `PartitionedPairBuffer` |

## Feature Comparison

| Feature | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| **Sort by partition** | ✅ Yes | ✅ Yes |
| **Sort by key** | ❌ No | ✅ Yes (optional) |
| **Map-side combine** | ❌ No | ✅ Yes (optional) |
| **Max partitions** | 16,777,215 (24-bit) | Unlimited |
| **Serializer restriction** | Must support relocation | Any serializer |
| **Merge in sorter** | ❌ No (delegated to writer) | ✅ Yes (k-way merge-sort) |
| **Checksum support** | ✅ Yes | ✅ Yes |

## Performance Comparison

| Metric | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| **Sort algorithm** | Radix sort O(n) | Tim sort O(n log n) |
| **Sort target** | 8-byte packed pointers | Full Java objects |
| **Serialization passes** | 1 (at insertion only) | Up to 3 (insert→spill→merge→output) |
| **GC pressure** | Low (off-heap, binary data) | High (JVM heap objects) |
| **Cache efficiency** | High (8-byte contiguous longs) | Low (scattered objects on heap) |
| **Memory estimation** | Exact (page sizes + array size) | Approximate (sampling-based) |
| **Merge cost** | Cheap (byte-level concatenation or NIO transferTo) | Expensive (deserialize + compare + re-serialize) |

## Spill File Comparison

| Aspect | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| **Record format** | Raw serialized bytes | Serialized via SerializationStream |
| **Partition tracking** | `partitionLengths` (byte offsets) | `elementsPerPartition` (counts) |
| **Batching** | No batching (single stream per partition) | Batched every `serializerBatchSize` records |
| **Random access** | Yes (byte offsets per partition) | No (must deserialize sequentially) |
| **Merge strategy** | Byte-level: NIO transferTo / stream copy | Object-level: deserialize + merge-sort + re-serialize |

## Memory Management Comparison

| Aspect | ShuffleExternalSorter | ExternalSorter |
|---|---|---|
| **Memory pool** | Tungsten execution memory | JVM storage/execution memory |
| **Off-heap support** | ✅ Yes | ❌ No |
| **Size tracking** | Exact (allocated page sizes) | Approximate (SizeTracker sampling) |
| **Cooperative spill** | ✅ Yes (always) | ❌ No (during shuffle writes) |
| **Page-based allocation** | ✅ Yes (MemoryBlock pages) | ❌ No (single collection object) |

---

## When to Prefer Each

### Prefer ShuffleExternalSorter (via UnsafeShuffleWriter) When:
- **No map-side aggregation** is needed (e.g., `groupByKey`, `join`).
- **No key ordering** is needed within partitions.
- The serializer supports **relocation** (Kryo, UnsafeRowSerializer).
- Number of reduce partitions ≤ 16M.
- **Performance is critical** — the binary data path is significantly faster.
- **GC pressure is a concern** — off-heap operation avoids GC overhead.

### Prefer ExternalSorter (via SortShuffleWriter) When:
- **Map-side combine** is needed (`reduceByKey`, `aggregateByKey`, `combineByKey`).
- **Sorted output** within partitions is needed (`sortByKey`, `repartitionAndSortWithinPartitions`).
- Using a serializer that does **not support relocation** (Java serialization).
- Number of reduce partitions > 16M.
- **Non-shuffle use cases** (sorting iterators, cogroup, etc.).

---

## Summary

```
                    ┌─────────────────────────────────┐
                    │        SortShuffleManager        │
                    └──────────┬──────────┬────────────┘
                               │          │
              ┌────────────────▼─┐   ┌────▼────────────────┐
              │ UnsafeShuffleWriter│   │ SortShuffleWriter   │
              │ (serialized mode)  │   │ (deserialized mode) │
              └────────┬───────────┘   └─────────┬───────────┘
                       │                         │
          ┌────────────▼───────────┐  ┌──────────▼──────────┐
          │ ShuffleExternalSorter  │  │   ExternalSorter     │
          │                        │  │                      │
          │ • Binary data pages    │  │ • Java objects       │
          │ • 8-byte pointers      │  │ • HashMap / Buffer   │
          │ • Radix sort O(n)      │  │ • Tim sort O(n logn) │
          │ • No key sort          │  │ • Key sort + combine │
          │ • No merge (delegated) │  │ • k-way merge-sort   │
          │ • 1 serialization pass │  │ • 3 ser. passes max  │
          │ • Off-heap capable     │  │ • On-heap only       │
          │ • Max 16M partitions   │  │ • Unlimited parts    │
          └────────────────────────┘  └──────────────────────┘
```

The two sorters represent a classic **generality vs. performance** tradeoff. `ShuffleExternalSorter` sacrifices features (no key sort, no combine, partition limit) for raw speed (O(n) radix sort, zero-deser, off-heap, NIO merge). `ExternalSorter` provides full functionality (aggregation, key ordering, any serializer) at the cost of higher CPU overhead (multiple ser/deser passes), higher GC pressure (JVM objects), and slower sorting (O(n log n) on scattered objects).

Spark's `SortShuffleManager` automatically selects the optimal path based on the shuffle's requirements, falling back to `ExternalSorter` only when its additional capabilities are actually needed.

