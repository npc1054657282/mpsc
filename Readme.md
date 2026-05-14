# Technical Sharing on Lock-Free MPSC Ring Buffer

## Why MPSC?

The producer-consumer problem is a fundamental pattern in concurrent programming. Although MPSC (Multi-Producer, Single-Consumer) is just a specific form of this problem, from a data structure perspective, it can be seen as the underlying motif for more complex producer-consumer scenarios.

Why? Because the concurrency competition among multiple producers is similar to writer contention, where each producer always exclusively occupies resources. This behavior pattern is fixed, with all producers following the same competition protocol. Multiple consumers, however, vary greatly depending on requirements. In some cases, multiple consumers share resources without competing (e.g., publish-subscribe models; event systems). In others, consumers exclusively consume products, competing with each other (e.g., thread pools; load-balanced request processing). There are even more complex consumer needs, such as consumer grouping where groups compete to exclusively consume products while sharing within the group, or content-based routing of products.

For fully shared or fully exclusive consumer scenarios, they can be derived from MPSC. For example, in fully shared consumer scenarios, since consumers do not compete, a simple extension of MPSC suffices. For fully exclusive scenarios, producers and consumers are symmetric, so we can transform the consumer side in the same way we extend SPSC (Single-Producer, Single-Consumer) to MPSC.

For more complex consumers, such as content-based routing, the task can be further decomposed into MPSC + SPMC (Single-Producer, Multi-Consumer) combinations. Here, MPSC determines the underlying data structure, while SPMC routes consumption logic based on different consumer needs.

An example is Disruptor 4.x: Previously, Disruptor had two consumer modes, `EventHandler` and `WorkHandler`, where `WorkHandler` natively supported exclusive product consumption by consumers. Starting from version 4.x, Disruptor removed `WorkHandler` and `WorkPool` in Issue #323, so exclusive consumer mode now relies on routing forwarding via `EventHandler`. Now, Disruptor's underlying implementation is equivalent to a ring buffer with both single-producer SPSC and multi-producer MPSC variants.

``` java
    public static <E> RingBuffer<E> create(
        final ProducerType producerType,
        final EventFactory<E> factory,
        final int bufferSize,
        final WaitStrategy waitStrategy)
    {
        switch (producerType)
        {
            case SINGLE:
                return createSingleProducer(factory, bufferSize, waitStrategy);
            case MULTI:
                return createMultiProducer(factory, bufferSize, waitStrategy);
            default:
                throw new IllegalStateException(producerType.toString());
        }
    }
```

Therefore, we can consider MPSC technology as a key common denominator for complex producer-consumer problems. Most of these problems can be decoupled into "underlying MPSC ring buffer data structure implementation" and "upper-layer consumption requirements," with the MPSC ring buffer being the common issue among these demands.

## What to Produce and Consume?

In different scenarios, the content produced/consumed in producer-consumer problems varies greatly. However, the key difference lies in granularity. This can be divided into two categories:

- Producing/consuming small units, but in batches of multiple at once.
- Producing/consuming large units, one at a time.

The former offers the best flexibility and memory utilization: allowing fine-grained control over production/consumption flows. However, this mode only supports batch copying; in-place read/write would cause performance issues. Batch allocation also leads to more contention in edge-case notifications. Related issues will be discussed later.

The latter may cause memory waste (unused space in large units), but in exchange, it simplifies memory management and edge concurrency control, supports in-place read/write, and reduces the number of atomic operations in some implementations.

From my writing, it's clear that I prefer the latter approach for production/consumption content. We will discuss the impact of these two different approaches on MPSC implementation later.

## Starting from SPSC

MPSC and SPSC differ in many ways, but they face some common fundamental issues. Here, I recommend a CppCon talk on SPSC implementation: [Single Producer Single Consumer Lock-free FIFO From the Ground Up](https://www.youtube.com/watch?v=K3P_Lmq6pw0). This section will reiterate some key issues in SPSC implementation in text form.

### Using a Ring Buffer

For content with a storage upper limit, pre-allocating memory for the upper limit and accessing it as an array is the preferred approach in high-performance scenarios. Dynamically expanding linked lists are clearly inferior: more memory allocation and deallocation overhead, non-contiguous allocation results, and higher cache miss rates. The only advantage might be no upper limit—but this isn't necessarily beneficial. In producer-consumer models, if production speed exceeds consumption for a period, unlimited production can easily exhaust memory. What we really need is a backpressure mechanism with an upper limit. Therefore, linked-list message queues are essentially useless, and using a ring buffer is the consensus.

A ring buffer is a concept familiar to everyone. Producers and consumers each maintain a cursor. After production, the producer increments its cursor. After consumption, the consumer increments its cursor. Cursor mod capacity gives the ring buffer index. When `producer_cursor == consumer_cursor`, the consumer considers the ring buffer empty and waits for production. When `consumer_cursor + capacity == producer_cursor`, the producer considers it full and waits for consumption.

In a ring buffer, the `mod` operation is frequently performed to get the index. But if the capacity is a power of 2, `mod` can be optimized to a bitwise mask operation. In this case, the cursor sequence number only needs to accommodate twice the capacity. For example, with capacity 128, using `u8` for cursors (0~255) suffices for wrap-around addition to represent all situations. However, optimizing the cursor size itself is meaningless, as discussed later.

### Atomic Variables and Memory Ordering

In SPSC, data races mainly occur on cursors: the consumer modifies `consume_cursor`, and the producer reads it to check if full. The producer modifies `produce_cursor`, and the consumer reads it to check if empty. If not atomic, issues like the consumer modifying `consumer_cursor` before actual consumption could occur, allowing the producer to prematurely think it's not full and produce into a slot being consumed. Conversely for the producer. This happens because non-atomic variables allow CPUs to reorder instructions freely, such as advancing the `consumer_cursor` modification.

Specifying memory ordering for atomic loads/stores prevents this. Using `.release` for `store` ensures read/write to production/consumption resources aren't reordered after cursor write. Using `.acquire` for `load` ensures they aren't reordered before cursor check.

### Using Local Caches to Reduce Cursor Reads

Consumers care about when the queue is empty; producers about when it's full. Although judgments rely on cursors, there's no need to always read them. When a producer reads the current consumer cursor, it doesn't need to check again until producing up to `cached_consumer_cursor + capacity (wrap-around)`. Similarly for consumers up to `cached_producer_cursor`.

### False Sharing Issues

For different threads, the actual minimum unit of memory read/write synchronization is the cache line—64 or 128 bytes on modern CPUs. When one value on a cache line is modified by a thread, all values on that line are invalidated for other threads, requiring hundreds of cycles to reload.

Assume producer and consumer cursors are optimized to minimal memory, like 1-byte u8. They are likely adjacent in memory layout:

![cursor-false-sharing](cursor-false-sharing.png)

Now, with plenty of space left in the ring buffer (e.g., 125), the producer theoretically doesn't need to check `consumer_cursor` for a long time, just modifying its own `producer_cursor` after each production. The consumer only reads `producer_cursor`, which shouldn't affect the producer's modifications performance-wise.

However, each time the consumer modifies `consumer_cursor` after consumption, since it's on the same cache line as `producer_cursor`, it invalidates the producer's cache line. When the producer next modifies `producer_cursor`, it must update the cache line, significantly slowing it down.

To prevent this, `consumer_cursor` and `producer_cursor` must each occupy their own cache line. Disruptor's solution is to add 64-byte padding before variables:

``` java
protected byte
        p10, p11, p12, p13, p14, p15, p16, p17,
        p20, p21, p22, p23, p24, p25, p26, p27,
        p30, p31, p32, p33, p34, p35, p36, p37,
        p40, p41, p42, p43, p44, p45, p46, p47,
        p50, p51, p52, p53, p54, p55, p56, p57,
        p60, p61, p62, p63, p64, p65, p66, p67,
        p70, p71, p72, p73, p74, p75, p76, p77;
```

For languages that allow alignment specification, setting alignment controls cache line exclusivity. This is why optimizing cursor memory size is meaningless.

False sharing isn't limited to atomic variables; non-atomics still cause cache invalidation performance issues. This can occur between ring buffer elements themselves.

![element-false-sharing](element-false-sharing.png)

Assume each slot is 8 bytes, cache line 64 bytes. Producer writing to slots 125-127, consumer reading 120-121. Each write to 125-127 invalidates 120-121's cache line, slowing reads.

Solutions: 3 options:

- Require batch allocation covering entire cache lines per production/consumption.
- Prohibit in-place read/write; must copy batch read/write at once to minimize write sharing.
- Design single production/consumption objects to cover entire cache lines (large objects).

The first essentially eliminates small-object flexibility, equivalent to large objects. The second (copy-based API) is mainstream. I prefer the third.

### Wait Strategies for Edge Cases in Lock-Free Queues

Although lock-free queues strictly avoid mutexes and semaphores that block threads, ideally relying only on atomics, edge cases (empty/full) require busy-wait spinning, blocking wait notifications, or async execution.

The ideal is decoupling the lock-free queue from wait mechanisms, building multiple strategies on one queue. During queue design, consider feasibility of various wait strategies.

## From Single Producer to Multi-Producer

What are the decisive differences between SPSC and MPSC implementations? What new problems arise?

### Cursor Differentiation: For Producers, "Claim Cursor" is More Important

In SPSC, producers and consumers each modify one cursor, mainly for the other side. Producers care when consumers finish consuming; consumers when producers finish producing. Thus, maintained cursors are "completion cursors."

Consumers don't care when producers claim slots for writing; producers don't care when consumers start consuming. "Claim cursor" is hidden.

In multi-producer mode, producers compete, so besides fullness, they need "what slot I'll claim next." Claim cursor becomes key; competing for it is producers' core. Fullness judgment remains based on consumer completion cursor.

### For Consumers, No Definite "Producer Completion Cursor"

Ideally, earliest claiming producer finishes first, but no guarantee. Possible: first claiming producer is slow; others produce dozens while it finishes one. Consumable content depends on slowest producer, but how does consumer know slowest cursor?

### Fixed Producer Count? Need Registration for MPSC Ring Buffer?

In different scenarios, producers arise differently. Some fix count upfront; others allow dynamic creation/recycling. Supporting dynamic producers affects MPSC design. Ideally, decouple producer count from ring buffer; producers need no registration, just API execution; ring buffer ignores producer origins/destinations.

## Competition Schemes for Producer Claim Cursors

### CAS

CAS is the most reliable for producer cursor competition. It uses atomic compare-and-swap. After reading latest claim cursor and confirming not full, CAS ensures no other competition, claiming pre-reserved slot sequence. On failure (other producer won or spurious fail), recheck not full and retry. Ensures no "overtaking" consumers. Most existing MPSC use CAS.

#### CAS ABA Problem

In SPSC, sequence numbers twice capacity suffice, e.g., capacity 128, `u8` 0~255. But in MPSC CAS, this risks ABA.

When a producer judges not full and prepares CAS, if preempted by OS, upon return, world changed: others wrapped twice, `produce_cursor` back to original, now full. Producer CAS succeeds, claiming slot consumer's using.

Solution: Use 8-byte `u64` for sequence. Even at 10 billion ops/sec, wraps in 50 years. ABA unlikely from 50 years.

``` zig
fn probeProduceVacancy(cache_produce_cursor_to_claim: Sequence, cache_consume_cursor_to_release: Sequence) usize {
    // Since produce_cursor and consume_cursor are cached, and consume_cursor is generally older than produce_cursor.
    // There may be cases where the difference is too large, resulting in negative values; treat as 0 vacancy using saturating subtraction.
    // Under default u64 Sequence, even if produce_cursor increases by 10 billion per second, it takes 50 years to wrap around.
    // This means no ABA issues unless a thread waits 50 years since last consume_cursor cache update.
    return capacity -| (cache_produce_cursor_to_claim -% cache_consume_cursor_to_release);
}
pub fn claimProduce(self: *@This(), cache: *ProducerLocal) !struct { ProduceTicket, *T } {
    // Since produce_cursor will be CAS-compared later, weak order is sufficient here.
    var cache_produce_cursor = self.produce_cursor_to_claim.load(.monotonic);
    var cas_result: ?Sequence = undefined;
    var new_produce_cursor: Sequence = undefined;
    while (do: {
        // Check non-full based on cached consume_cursor and new produce_cursor; if non-full, it's certain.
        // Otherwise, load consume_cursor; if still full, it's full.
        if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) == 0) {
            // Only sync with consume_cursor, must use `acquire` order.
            cache.consume_cursor_to_release = self.consume_cursor_to_release.load(.acquire);
            if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) == 0) return error.MpscQueueVacancyUnavailableForProducer;
        }
        new_produce_cursor = cache_produce_cursor +% 1;
        // `monotonic` order here; claim phase has no data to publish to consumer. `probeProduceVacancyForConsumer` needn't the latest data.
        // ABA safety relies on Sequence length, see `probeProduceVacancy`.
        cas_result = self.produce_cursor_to_claim.cmpxchgWeak(cache_produce_cursor, new_produce_cursor, .monotonic, .monotonic);
        break :do cas_result != null;
    }) {
        cache_produce_cursor = cas_result.?;
    }
    const produce_ticket: ProduceTicket = .{
        .v = cache_produce_cursor,
        .cache = if (runtime_safety) cache else {},
    };
    if (runtime_safety) cache.unpublished_produce += 1;
    return .{ produce_ticket, &self.buf[produce_ticket.v & mask].item };
}
```

### Fetch Add and Overtaking

An alternative, rarer in practice but theoretically possible, is allowing temporary overtaking.

This scheme uses atomic `fetch_add` to directly reserve production without CAS retries. It's inherently unsafe, as it can cause "overtaking."

Scenario: Current claim cursor is 127, consumer cursor is 0 (one slot left). Multiple producers see the queue as not full and `fetch_add`. All succeed, but some overtake. If we tolerate overtaking and shift responsibility to the caller (e.g., wait for the slot to become available), it's feasible—but it complicates wait strategies. Spin and async waits work, but blocking notifications are tricky: Consumers aren't aware of overtaken producers, requiring producers to register wake-up logic explicitly.

In practice, this exists, e.g., a Chinese Go implementation in [lockfree](https://github.com/bruceshao/lockfree/blob/main/producer.go), using spin waits to avoid complexity.

Overall, CAS is the safer, classic choice; "pay-after-boarding" via `fetch_add` needs more scrutiny.

``` go
// Write 对象写入核心逻辑
// 首先会从序号产生器中获取一个序号，该序号由atomic自增，不会重复；
// 然后通过&运算获取该序号应该放入的位置pos；
// 通过循环的方式，判断对应pos位置是否可以写入内容，这个判断是通过available数组判断的；
// 如果无法写入则持续循环等待，直到可以写入为止，此处基于一种思想即写入的实时性，写入操作不需要等太久，因此此处是没有阻塞的，
// 仅仅通过调度让出的方式，进行一部分cpu让渡，防止持续占用cpu资源
// 获取到写入资格后将内容写入到ringbuffer，同时更新available数组，并且调用release，以便于释放消费端的阻塞等待
func (q *Producer[T]) Write(v T) error {
    if q.closed() {
        return ClosedError
    }
    next := q.seqer.wc.increment()
    for {
        // 判断是否可以写入
        r := atomic.LoadUint64(&q.seqer.rc) - 1
        if next <= r+q.capacity {
            // 可以写入数据，将数据写入到指定位置
            q.rbuf.write(next-1, v)
            // 释放，防止消费端阻塞
            q.blocks.release()
            return nil
        }
        runtime.Gosched()
        // 再次判断是否已关闭
        if q.closed() {
            return ClosedError
        }
    }
}
```

## How Consumers Determine Consumable Slots?

This addresses how the single consumer identifies ready-to-consume slots. Two main approaches: extending the "producer completion cursor" via slowest-producer scanning, or using an available buffer.

### Slowest Producer Scanning

A good reference is [rmind](https://github.com/rmind/ringbuf), a modern C MPSC implementation. Pre-register all producers. When a producer claims a cursor and starts, record it in `seen`. On completion, reset `seen` to `MAX`. To find the farthest consumable position, the consumer scans all producers' `seen` values, taking the minimum as the slowest producer's sequence. Up to that, no further scanning is needed.

![slowest-producer-scanning](slowest-producer-scanning.png)

Advantages: Low scanning times in ideal cases (producers faster than consumer).

Drawbacks: Unstable performance (jitter near slow producers); requires registering producers (dynamic memory need allocation).

Note: The rmind code uses direct wraparound handling, not explicit sequences.

``` c
/*
 * ringbuf_produce: indicate the acquired range in the buffer is produced
 * and is ready to be consumed.
 */
void
ringbuf_produce(ringbuf_t *rbuf, ringbuf_worker_t *w)
{
    (void)rbuf;
    ASSERT(w->registered);
    ASSERT(w->seen_off != RBUF_OFF_MAX);
    atomic_store_explicit(&w->seen_off, RBUF_OFF_MAX, memory_order_release);
}

/*
 * ringbuf_consume: get a contiguous range which is ready to be consumed.
 */
size_t
ringbuf_consume(ringbuf_t *rbuf, size_t *offset)
{
    ringbuf_off_t written = rbuf->written, next, ready;
    size_t towrite;
retry:
    /*
     * Get the stable 'next' offset.  Note: stable_nextoff() issued
     * a load memory barrier.  The area between the 'written' offset
     * and the 'next' offset will be the *preliminary* target buffer
     * area to be consumed.
     */
    next = stable_nextoff(rbuf) & RBUF_OFF_MASK;
    if (written == next) {
        /* If producers did not advance, then nothing to do. */
        return 0;
    }

    /*
     * Observe the 'ready' offset of each producer.
     *
     * At this point, some producer might have already triggered the
     * wrap-around and some (or all) seen 'ready' values might be in
     * the range between 0 and 'written'.  We have to skip them.
     */
    ready = RBUF_OFF_MAX;

    for (unsigned i = 0; i < rbuf->nworkers; i++) {
        ringbuf_worker_t *w = &rbuf->workers[i];
        ringbuf_off_t seen_off;

        /*
         * Skip if the worker has not registered.
         *
         * Get a stable 'seen' value.  This is necessary since we
         * want to discard the stale 'seen' values.
         */
        if (!atomic_load_explicit(&w->registered, memory_order_relaxed))
            continue;
        seen_off = stable_seenoff(w);

        /*
         * Ignore the offsets after the possible wrap-around.
         * We are interested in the smallest seen offset that is
         * not behind the 'written' offset.
         */
        if (seen_off >= written) {
            ready = MIN(seen_off, ready);
        }
        ASSERT(ready >= written);
    }

    /*
     * Finally, we need to determine whether wrap-around occurred
     * and deduct the safe 'ready' offset.
     */
    if (next < written) {
        const ringbuf_off_t end = MIN(rbuf->space, rbuf->end);

        /*
         * Wrap-around case.  Check for the cut off first.
         *
         * Reset the 'written' offset if it reached the end of
         * the buffer or the 'end' offset (if set by a producer).
         * However, we must check that the producer is actually
         * done (the observed 'ready' offsets are clear).
         */
        if (ready == RBUF_OFF_MAX && written == end) {
            /*
             * Clear the 'end' offset if was set.
             */
            if (rbuf->end != RBUF_OFF_MAX) {
                rbuf->end = RBUF_OFF_MAX;
            }

            /*
             * Wrap-around the consumer and start from zero.
             */
            written = 0;
            atomic_store_explicit(&rbuf->written,
                written, memory_order_release);
            goto retry;
        }

        /*
         * We cannot wrap-around yet; there is data to consume at
         * the end.  The ready range is smallest of the observed
         * 'ready' or the 'end' offset.  If neither is set, then
         * the actual end of the buffer.
         */
        ASSERT(ready > next);
        ready = MIN(ready, end);
        ASSERT(ready >= written);
    } else {
        /*
         * Regular case.  Up to the observed 'ready' (if set)
         * or the 'next' offset.
         */
        ready = MIN(ready, next);
    }
    towrite = ready - written;
    *offset = written;

    ASSERT(ready >= written);
    ASSERT(towrite <= rbuf->space);
    return towrite;
}
```

### available buffer

This is Disruptor's mechanism: Parallel to the ringbuffer, maintain an available buffer of capacity size. When a producer completes, set the corresponding available buffer entry to the current sequence. The consumer checks consumability by comparing the available buffer value against the latest cursor—if outdated, the slot isn't ready.

In [Disruptor](https://github.com/LMAX-Exchange/disruptor/blob/master/src/main/java/com/lmax/disruptor/MultiProducerSequencer.java), it's implemented via `arrayElementVarHandle`. This doesn't inherently solve false sharing; batch production/consumption in multiples of 8 can mitigate it.

``` java
public final class MultiProducerSequencer extends AbstractSequencer
{
    private static final VarHandle AVAILABLE_ARRAY = MethodHandles.arrayElementVarHandle(int[].class);

    private final Sequence gatingSequenceCache = new Sequence(Sequencer.INITIAL_CURSOR_VALUE);

    // availableBuffer tracks the state of each ringbuffer slot
    // see below for more details on the approach
    private final int[] availableBuffer;
    private final int indexMask;
    private final int indexShift;
    ...
    /**
     * The below methods work on the availableBuffer flag.
     *
     * <p>The prime reason is to avoid a shared sequence object between publisher threads.
     * (Keeping single pointers tracking start and end would require coordination
     * between the threads).
     *
     * <p>--  Firstly we have the constraint that the delta between the cursor and minimum
     * gating sequence will never be larger than the buffer size (the code in
     * next/tryNext in the Sequence takes care of that).
     * -- Given that; take the sequence value and mask off the lower portion of the
     * sequence as the index into the buffer (indexMask). (aka modulo operator)
     * -- The upper portion of the sequence becomes the value to check for availability.
     * ie: it tells us how many times around the ring buffer we've been (aka division)
     * -- Because we can't wrap without the gating sequences moving forward (i.e. the
     * minimum gating sequence is effectively our last available position in the
     * buffer), when we have new data and successfully claimed a slot we can simply
     * write over the top.
     */
    private void setAvailable(final long sequence)
    {
        setAvailableBufferValue(calculateIndex(sequence), calculateAvailabilityFlag(sequence));
    }

    private void setAvailableBufferValue(final int index, final int flag)
    {
        AVAILABLE_ARRAY.setRelease(availableBuffer, index, flag);
    }
    ...
}
```

In my implementation, I adopted the available buffer approach for stable performance without jitter. To address false sharing, I integrated each available flag with the product object. Producers' writes don't impact consumers' reads (read-only). Memory overhead: Compressable to 1 byte (or bit) per available, but given typical 8-byte alignments and shift costs, I didn't compress.

``` zig
const Slot = struct {
    item: T align(std.atomic.cache_line),
    // XXX: Alternative: `available` as `ticket >> capacity_log2`.
    // Consumer compares `consumer_cursor >> capacity_log2` with `available`.
    // This compresses memory extremely. In edge cases, avoids wasting a cache line per `Slot`.
    // But most structs >32 bytes align to `usize`; Sequence is often `usize`, so dubious gains. Shifts add stable overhead.
    available: std.atomic.Value(Sequence),
};
```

## Waiting Mechanism Design

Finally, we discuss a topic not core to the MPSC itself but profoundly influencing its design: waiting strategies for edge cases. When the queue is empty/full, forcing consumers/producers to wait, common approaches include spin-waiting, async execution, or blocking with notifications—or combinations thereof.

Spin-waiting is simple and low-latency but wastes CPU and throughput. Async execution's complexity is largely independent of MPSC design; as the most efficient option, it should be prioritized when threads have other work. Otherwise, blocking with notifications is the fallback. This mechanism ties most closely to MPSC, so we'll focus on it.

While waits/notifications inevitably involve locks, we adhere to "minimize lock states." This requires adapting wait entry. Another principle: "No tracking of producer states; allow arbitrary producers to join/leave post-production." This constrains waiting.

### Consumer Blocking on Empty Queue, Woken by Producers

Producer-waking-consumer is foundational: With a single consumer, no contention—producers send unicast signals. But pre-signal locking violates "minimize locks," so producers need an atomic flag to decide if signaling is necessary.

#### Basis for Producers Deciding to Send Wake Signals

Intuitively, a consumer-controlled `bool` for "waiting" seems simple—but it's suboptimal.

Key point: Not all producers finishing should wake the consumer. Production order may be chaotic; if the consumer blocks on sequence 65, producers finishing 66/67 are irrelevant if 65's producer lags. Thus, the consumer should mark the exact waiting sequence, not just a state. This ensures correctness and efficiency: Set once on wait entry, no reset on exit (each ticket is unique).

Another wake trigger: All tasks done. But with dynamic producers, no producer can claim "last"—even ref-count zero doesn't preclude new joins. Completion must be externally signaled.

``` zig
const ConsumerSyncBlock = struct {
    // Set to consumer's `consume_cursor_to_claim` on wait entry.
    // Accounts for out-of-order `publishProduced`; only the waited ticket's producer wakes.
    // No reset on exit—next production is a new ticket.
    // Init to max Sequence; 50-year wraparound collision? Harmless spurious signal.
    ticket_consumer_waiting_for: std.atomic.Value(Sequence) = .init(~@as(Sequence, 0)),
    cond: std.Thread.Condition = .{},
    mutex: std.Thread.Mutex = .{},
    done: bool = false,
};
```

#### Avoiding Missed Signals from Producers

Producers check atomics lock-free—but races can miss signals.

Scenario: Consumer fails claim, enters lock, but before atomic update, a producer finishes, checks atomic (old value), skips signal, proceeds...

To prevent: Consumer sets atomic in-lock, then redundant claim to catch pre-set finishes. But this introduces ordering issues...

#### Using Memory Barriers or RMW for `load(.release)` and `store(.acquire)`

For strict ordering:
**Consumer fail → Producer finish → Producer check → Consumer set → Consumer redundant success**.

Producer publish must not reorder after check, else: check early, publish late-
**_Consumer fail → Producer check → Consumer set → Consumer redundant fail → Producer finish_**.

Consumer redundant claim must not reorder before update, else: redundant fail, update late-
**_Consumer fail → Consumer redundant fail → Producer finish → Producer check → Consumer set_**.

Producer check (pure load) needs "prevents prior reorders" → like `load(.release)`. Consumer update (pure store) needs "prevents subsequent reorders" → like `store(.acquire)`. But pure loads/stores can't enforce this.

Solutions: (1) Explicit barriers between ops. (2) Use RMW (e.g., fetchXor/Swap) for hybrid read-write semantics.

``` zig
pub fn publishProducedUnsafe(self: *@This(), produce_ticket: ProduceTicket) void {
    self.mpsc_queue_ref.publishProducedUnsafe(produce_ticket);
    // [See](https://github.com/ziglang/zig/pull/21585)
    // Zig removed `@fence`, so we use `fetchXor` to prevent reordering of production after reading consumer waiting ticket.
    // This is essentially an Rmw version of `load(..., .release)`, as direct `load` with `.release` order is not allowed.
    if (produce_ticket.v == self.consumer_sync.ticket_consumer_waiting_for.fetchXor(0, .release)) {
        self.consumer_sync.mutex.lock();
        // No secondary check of consumer waiting ticket, as consumer-side defenses suffice.
        // This may cause rare spurious wake-ups, but they’re low-probability.
        self.consumer_sync.cond.signal();
        self.consumer_sync.mutex.unlock();
    }
}
pub fn claimConsume(self: *@This(), cache: *ConsumerLocal, on_wait: ?Pollable) !struct { ConsumeTicket, *T } {
    if (runtime_safety) {
        // Prevent over-claim deadlock.
        std.debug.assert(cache.consume_cursor_to_claim -% cache.consume_cursor_to_release < self.mpsc_queue_ref.getCapacity());
    }
    return self.mpsc_queue_ref.claimConsume(cache) catch {
        ... // Try async.
        self.consumer_sync.mutex.lock();
        defer self.consumer_sync.mutex.unlock();
        // [See](https://github.com/ziglang/zig/pull/21585)
        // Zig removed `@fence`, so we use `swap` to prevent reordering of secondary check before setting consumer waiting ticket.
        // This is essentially an Rmw version of `store(..., .acquire)`, as direct `store` with `.acquire` order is not allowed.
        _ = self.consumer_sync.ticket_consumer_waiting_for.swap(cache.consume_cursor_to_claim, .acquire);
        // Ensure no missed wake (e.g., producer checked before update).
        // Redundant claim may cause harmless extra signal.
        const ticket, const item_ref = self.mpsc_queue_ref.claimConsume(cache) catch blk: {
            // Handle spurious wakes (50-year false or no-producer recheck); use while.
            while (!self.consumer_sync.done) {
                self.consumer_sync.cond.wait(&self.consumer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimConsume(cache) catch continue;
            } else return error.MpscChannelAllProducersDone;
        };
        return .{ ticket, item_ref };
    };
}
```

### Producer Blocked on Full Queue, Consumer Wake-Up

Producer contention complicates this, but locks simplify logic. With one consumer, unicast suffices: Any blocked producer means full queue; each consumption frees one slot, waking one producer. Missed wakes mirror consumer case (redundant claims).

Producer wait indication: `fetch_add`/`fetch_sub` for waiting count; non-zero → wake one.

No new issues for single-element claims. But for batch?

#### Batch-Claim Producers

Consider a producer claiming N slots atomically (block if < N available). MPSC favors single large-items over batches, but we must support them.

Without registration, consumers can't target specific batches/sizes → broadcast (thundering herd risk).

Don't always broadcast: Separate conditions for single/batch. For batches, bid minimal size on wait; consumer broadcasts only if vacancy >= min, then resets bid.

Prioritize small-batch (higher throughput); always check batch conditions (signals may lag, causing permanent misses if singles starve batches).

``` zig
const ProducerSyncBlock = struct {
    // Sum of single + batch waiters. Broadcast if any batch.
    num_producer_waiting: std.atomic.Value(usize) = .init(0),
    // Batch producers rebid this minimum value each time they wake and re-wait.
    // Batches re-bid min on wait.
    smallest_batch_size: usize = ~@as(usize, 0),
    vacancy_avail_cond: std.Thread.Condition = .{},
    vacancy_sufficient_cond: std.Thread.Condition = .{},
    mutex: std.Thread.Mutex = .{},
};
```

For throughput, prioritize small batches first (FIFO needs extra queue, out-of-scope).

But don't skip batch checks if singles exist—signals may lag consumption.

Extreme: 1 single + 1 batch-of-2 blocked. Consumer frees 1, signals single (ignores batch). If consumer outpaces signals, fills buffer without batch wake—singles starve batches.

Thus, always check batch conditions if present.

``` zig
pub fn claimProduce(self: *@This(), cache: *ProducerLocal, on_wait: ?Pollable) struct { ProduceTicket, *T } {
    if (runtime_safety) {
        // Unpublished claims risk deadlock.
        std.debug.assert(cache.unpublished_produce == 0);
    }
    return self.mpsc_queue_ref.claimProduce(cache) catch {
        ... // Try async.
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        _ = self.producer_sync.num_producer_waiting.fetchAdd(1, .acquire);
        defer _ = self.producer_sync.num_producer_waiting.fetchSub(1, .release);
        const ticket, const item_ref = self.mpsc_queue_ref.claimProduce(cache) catch blk: {
            while (true) {
                self.producer_sync.vacancy_avail_cond.wait(&self.producer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimProduce(cache) catch continue;
            }
        };
        return .{ ticket, item_ref };
    };
}
pub fn claimProduceMultipleExact(self: *@This(), count: usize, cache: *ProducerLocal, on_wait: ?Pollable) ProduceTickets {
    if (runtime_safety) {
        // Unpublished/deadlock risks.
        std.debug.assert(cache.unpublished_produce == 0);
        // Requesting more than capacity will deadlock. Also, requesting `count == 1` is wasteful; use single produce instead.
        std.debug.assert(count <= self.mpsc_queue_ref.getCapacity() and count > 1);
    }
    return self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch {
        ... // Try async.
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        _ = self.producer_sync.num_producer_waiting.fetchAdd(1, .acquire);
        defer _ = self.producer_sync.num_producer_waiting.fetchSub(1, .release);
        const tickets = self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch blk: {
            while (true) {
                if (count < self.producer_sync.smallest_batch_size) self.producer_sync.smallest_batch_size = count;
                self.producer_sync.vacancy_sufficient_cond.wait(&self.producer_sync.mutex);
                break :blk self.mpsc_queue_ref.claimProduceMultipleExact(count, cache) catch continue;
            }
        };
        return tickets;
    };
}
pub fn releaseConsumedUnsafe(self: *@This(), consume_ticket: ConsumeTicket) void {
    self.mpsc_queue_ref.releaseConsumedUnsafe(consume_ticket);
    // [See](https://github.com/ziglang/zig/pull/21585)
    // Zig removed `@fence`, so we use `fetchXor` to prevent reordering of production after reading producer waiting count.
    // This is essentially an Rmw version of `load(..., .release)`, as direct `load` with `.release` order is not allowed.
    if (self.producer_sync.num_producer_waiting.fetchXor(0, .release) != 0) {
        self.producer_sync.mutex.lock();
        defer self.producer_sync.mutex.unlock();
        // Always signal the non-batch wait queue.
        // Our MPSC channel encourages single production over exact batch, so we avoid extra state/comparisons for single vs. batch.
        self.producer_sync.vacancy_avail_cond.signal();
        if (self.producer_sync.smallest_batch_size != ~@as(usize, 0)) {
            // If batch producers exist and current vacancy allows the smallest batch size, broadcast to batch queue and reset smallest batch size.
            if (self.producer_sync.smallest_batch_size <= self.mpsc_queue_ref.probeProduceVacancyForConsumer(consume_ticket.v +% 1)) {
                self.producer_sync.vacancy_sufficient_cond.broadcast();
                self.producer_sync.smallest_batch_size = ~@as(usize, 0);
            }
        }
    }
}
```

## Implementation Details

The key ideas for implementing MPSC have been outlined here. For source code implementation details based on these ideas, refer to this repository.

After installing the "Zig Language" plugin in VSCode, select 0.15.2 version, use `zig build test` to run tests.
