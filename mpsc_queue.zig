//! A lock-free, multi-producer, single-consumer (MPSC) work queue.
//! Implemented as a ring buffer, relying on atomic operations for thread safety.
//! The backpressure waiting mechanism when the queue is empty/full is decoupled from the queue itself.
//! `mpsc_channel.zig` contains a blocking notification implementation.

const std = @import("std");
const options = @import("mpsc_queue_options");

pub const runtime_safety = switch (@import("builtin").mode) {
    .Debug, .ReleaseSafe => true,
    .ReleaseFast, .ReleaseSmall => false,
};

// Producers only care about one thing: what the consumer has already consumed.
// Consumers only care about one thing: what they are about to claim.
fn local_cache(comptime Sequence: type) type {
    return struct {
        const Producer = struct {
            consume_cursor_to_release: Sequence,
            unpublished_produce: if (runtime_safety) usize else void,
        };
        const Consumer = struct {
            consume_cursor_to_claim: Sequence,
            consume_cursor_to_invalidate: if (runtime_safety) Sequence else void,
            consume_cursor_to_release: if (runtime_safety) Sequence else void,
        };
    };
}

// Set up `ticket.Produce` and `ticket.Consume` as two essentially identical concepts.
// Isolating them prevents producers from calling consumer APIs, and vice versa.
// In practice, using `enum(Sequence) {_}` could wrap an integer into a unique type.
// However, here we leverage structs to sneak in local cache under safety check modes,
// allowing extra parameters in function signatures without affecting non-safety modes.
fn ticket(comptime Sequence: type) type {
    const ProducerLocal = local_cache(Sequence).Producer;
    const ConsumerLocal = local_cache(Sequence).Consumer;
    return struct {
        const Produce = struct {
            v: Sequence,
            cache: if (runtime_safety) *ProducerLocal else void,
        };
        const Consume: type = struct {
            v: Sequence,
            cache: if (runtime_safety) *ConsumerLocal else void,
        };
        const ProduceMultiple = struct {
            first_ticket: Sequence,
            count: usize,
            cache: if (runtime_safety) *ProducerLocal else void,
        };
    };
}

const MpscQueueError = error{
    MpscQueueUnreasonableCapacity,
    MpscQueueVacancyUnavailableForProducer,
    MpscQueueVacancyInsufficientForProducer,
    MpscQueueProductUnavailableForConsumer,
};

// Resolve the most suitable Sequence based on the platform. Advanced users can pass a parameter to override the resolved result.
// `u8` and `u16` are unsafe. If configuring these Sequence types, users must confirm their needs and disable warnings via the build system.
fn ResolvedSequence(comptime SequenceTypeOverride: ?type) type {
    // Written in this somewhat verbose block form just to better allow ZLS to analyze it as returning a type (separate returns confuse ZLS highlighting).
    return if (SequenceTypeOverride) |Override| blk: {
        switch (Override) {
            u8, u16 => if (options.enable_sequence_type_override_warning) @compileError(
                \\WARNING: Using a small Sequence type is unsafe. It is easy to lead to an ABA issue. 
                \\If you fully understand what you are doing, 
                \\To disable this warning, pass `.enable_sequence_type_override_warning = false` in the options.
                \\
            ),
            // For platforms with smaller `usize`, we generally trust that `usize` is sufficient to avoid ABA issues on that platform, and allow overrides even for smaller usize.
            u32, u64, u128, usize => {},
            else => @compileError(
                \\`SequenceTypeOverride` must be an unsigned integer to allow atomic operations (extern structs can contain). 
                \\note: only integers with 0, 8, 16, 32, 64 and 128 bits are extern compatible
                \\
            ),
        }
        break :blk Override;
    } else blk: {
        if (@sizeOf(usize) >= 8) {
            break :blk usize;
        } else {
            // On all systems smaller than 64-bit (e.g., 32-bit),
            // for absolute wrap-around safety, we default to sacrificing a bit of performance and choose `u64`.
            break :blk u64;
        }
    };
}

test ResolvedSequence {
    const T = ResolvedSequence(usize);
    try std.testing.expect(T == usize);
}

pub fn AnyMpscQueue(comptime T: type, comptime SequenceTypeOverride: ?type) type {
    const supported_capacity_log2_min = 5;
    const supported_capacity_log2_max = 20;
    const Dispatcher: type = comptime blk: {
        var union_fields: [supported_capacity_log2_max - supported_capacity_log2_min + 1]std.builtin.Type.UnionField = undefined;
        var enum_fields: [supported_capacity_log2_max - supported_capacity_log2_min + 1]std.builtin.Type.EnumField = undefined;
        for (supported_capacity_log2_min..supported_capacity_log2_max + 1, 0..) |capacity_log2, i| {
            const tag_name = std.fmt.comptimePrint("q{d}", .{1 << capacity_log2});
            const FieldType = *MpscQueue(T, capacity_log2, SequenceTypeOverride);
            const new_union_field: std.builtin.Type.UnionField = .{
                .name = tag_name,
                .type = FieldType,
                .alignment = @alignOf(FieldType),
            };
            const new_enum_field: std.builtin.Type.EnumField = .{
                .name = tag_name,
                .value = capacity_log2, // Use `capacity_log2` directly as the enum tag value.
            };
            union_fields[i] = new_union_field;
            enum_fields[i] = new_enum_field;
        }
        const Tag: type = @Type(.{ .@"enum" = .{
            .tag_type = std.math.IntFittingRange(supported_capacity_log2_min, supported_capacity_log2_max),
            .fields = &enum_fields,
            .decls = &.{},
            .is_exhaustive = true,
        } });
        break :blk @Type(.{ .@"union" = .{
            .layout = .auto,
            .tag_type = Tag,
            .fields = &union_fields,
            .decls = &.{},
        } });
    };
    return struct {
        u: Dispatcher,
        pub const SourceGeneric = AnyMpscQueue;
        pub const ItemType = T;
        pub const Sequence = ResolvedSequence(SequenceTypeOverride);
        pub const ProduceTicket = ticket(Sequence).Produce;
        pub const ProduceTickets = ticket(Sequence).ProduceMultiple;
        pub const ConsumeTicket = ticket(Sequence).Consume;
        pub const ProducerLocal = local_cache(Sequence).Producer;
        pub const ConsumerLocal = local_cache(Sequence).Consumer;
        pub fn init(allocator: std.mem.Allocator, runtime_capacity_log2: u8) !@This() {
            var cap_log2 = runtime_capacity_log2;
            if (runtime_safety) {
                if (runtime_capacity_log2 < 5) {
                    std.log.warn("The capacity of the small mpsc queue will be automatically increased to 32.", .{});
                    cap_log2 = 5;
                }
            }
            switch (cap_log2) {
                inline supported_capacity_log2_min...supported_capacity_log2_max => |capacity_log2| {
                    const tag_name = std.fmt.comptimePrint("q{d}", .{1 << capacity_log2});
                    const ConcreteMpscQueue = @typeInfo(@FieldType(Dispatcher, tag_name)).pointer.child;
                    comptime std.debug.assert(ConcreteMpscQueue == MpscQueue(T, capacity_log2, SequenceTypeOverride));
                    const instance = try allocator.create(ConcreteMpscQueue);
                    instance.init();
                    return .{
                        .u = @unionInit(Dispatcher, tag_name, instance),
                    };
                },
                else => return error.MpscQueueUnreasonableCapacity,
            }
        }
        pub fn deinit(self: @This(), allocator: std.mem.Allocator) void {
            switch (self.u) {
                inline else => |instance| {
                    allocator.destroy(instance);
                },
            }
        }
        pub fn getCapacity(self: @This()) usize {
            switch (self.u) {
                inline else => |instance| return instance.getCapacity(),
            }
        }
        pub fn initConsumerLocal(self: @This()) ConsumerLocal {
            switch (self.u) {
                inline else => |instance| return instance.initConsumerLocal(),
            }
        }
        pub fn initProducerLocal(self: @This()) ProducerLocal {
            switch (self.u) {
                inline else => |instance| return instance.initProducerLocal(),
            }
        }
        pub fn probeProduceVacancyForConsumer(self: *@This(), cache_consume_cursor_to_release: Sequence) usize {
            switch (self.u) {
                inline else => |instance| return instance.probeProduceVacancyForConsumer(cache_consume_cursor_to_release),
            }
        }
        pub fn claimProduce(self: @This(), cache: *ProducerLocal) !struct { ProduceTicket, *T } {
            switch (self.u) {
                inline else => |instance| return instance.claimProduce(cache),
            }
        }
        pub fn claimProduceMultiple(self: @This(), count: usize, cache: *ProducerLocal) !ProduceTickets {
            switch (self.u) {
                inline else => |instance| return instance.claimProduceMultiple(count, cache),
            }
        }
        pub fn claimProduceMultipleExact(self: @This(), count: usize, cache: *ProducerLocal) !ProduceTickets {
            switch (self.u) {
                inline else => |instance| return instance.claimProduceMultipleExact(count, cache),
            }
        }
        pub fn nextProduceTicket(self: @This(), tickets: *ProduceTickets) ?struct { ProduceTicket, *T } {
            switch (self.u) {
                inline else => |instance| return instance.nextProduceTicket(tickets),
            }
        }
        pub fn publishProducedUnsafe(self: @This(), produce_ticket: ProduceTicket) void {
            switch (self.u) {
                inline else => |instance| instance.publishProducedUnsafe(produce_ticket),
            }
        }
        pub fn publishProduced(self: @This(), produce_ticket: ProduceTicket, item_ref: **T) void {
            if (runtime_safety) {
                switch (self.u) {
                    inline else => |instance| instance.publishProduced(produce_ticket, item_ref),
                }
            } else {
                // In non-`runtime_safety` modes, this helps with inlining to reduce actual parameter count.
                self.publishProducedUnsafe(produce_ticket);
                item_ref.* = undefined;
            }
        }
        pub fn claimConsume(self: @This(), cache: *ConsumerLocal) !struct { ConsumeTicket, *T } {
            switch (self.u) {
                inline else => |instance| return instance.claimConsume(cache),
            }
        }
        pub fn releaseConsumedUnsafe(self: @This(), consume_ticket: ConsumeTicket) void {
            switch (self.u) {
                inline else => |instance| instance.releaseConsumedUnsafe(consume_ticket),
            }
        }
        pub fn releaseConsumed(self: @This(), consume_ticket: ConsumeTicket, item_ref: **T) void {
            if (runtime_safety) {
                switch (self.u) {
                    inline else => |instance| instance.releaseConsumed(consume_ticket, item_ref),
                }
            } else {
                // In non-`runtime_safety` modes, this helps with inlining to reduce actual parameter count.
                self.releaseConsumedUnsafe(consume_ticket);
                item_ref.* = undefined;
            }
        }
        pub fn invalidateConsumed(self: @This(), consume_ticket: ConsumeTicket, item_ref: **T) void {
            if (runtime_safety) {
                switch (self.u) {
                    inline else => |instance| instance.invalidateConsumed(consume_ticket, item_ref),
                }
            } else {
                // In non-`runtime_safety` modes, this helps with inlining to reduce actual parameter count.
                item_ref.* = undefined;
            }
        }
        pub fn releaseConsumedInvalidated(self: *@This(), consume_ticket: ConsumeTicket) void {
            switch (self.u) {
                inline else => |instance| instance.releaseConsumedInvalidated(consume_ticket),
            }
        }
    };
}

pub fn MpscQueue(comptime T: type, comptime capacity_log2: u8, comptime SequenceTypeOverride: ?type) type {
    std.debug.assert(capacity_log2 < 8 * @sizeOf(ResolvedSequence(SequenceTypeOverride)));
    if (options.enable_small_object_warning) {
        if (@sizeOf(T) <= (std.atomic.cache_line >> 1)) {
            const error_message = std.fmt.comptimePrint(
                \\WARNING: This mpsc queue is suitable for large objects that utilize cache lines effectively.
                \\The size of the object type '{s}' is {d} bytes.
                \\On the current target with a cache line size of {d} bytes, this is less than or
                \\equal to the recommended minimum of {d} bytes ({d} / 2).
                \\Using this queue for small objects may result in significant memory waste due to padding.
                \\To disable this warning, pass `.enable_small_object_warning = false` in the options.
            ,
                .{ @typeName(T), @sizeOf(T), std.atomic.cache_line, (std.atomic.cache_line >> 1), std.atomic.cache_line },
            );
            @compileError(error_message);
        }
    }
    return struct {
        buf: [capacity]Slot,
        produce_cursor_to_claim: std.atomic.Value(Sequence) align(std.atomic.cache_line),
        consume_cursor_to_release: std.atomic.Value(Sequence) align(std.atomic.cache_line),
        safety: SafetyChecks,
        pub const SourceGeneric = MpscQueue;
        pub const ItemType = T;
        pub const Sequence = ResolvedSequence(SequenceTypeOverride);
        pub const ProduceTicket = ticket(Sequence).Produce;
        pub const ProduceTickets = ticket(Sequence).ProduceMultiple;
        pub const ConsumeTicket = ticket(Sequence).Consume;
        pub const ProducerLocal = local_cache(Sequence).Producer;
        pub const ConsumerLocal = local_cache(Sequence).Consumer;
        // For compile-time generic `Slot`, Zig currently doesn't support setting overall alignment. So, we set alignment via the first element.
        // Theoretically, if memory reordering makes `_` not the first element, it could waste memory. To ensure avoidance, set as `extern struct`.
        // But that brings major external compatibility issues. So, we trust the compiler won't do foolish optimizations.
        // `_: void align(std.atomic.cache_line) = {},` inspired by [SmpAllocator](https://github.com/ziglang/zig/blob/8e72a25285b5e782ee44828b6d1904d91fb16a29/lib/std/heap/SmpAllocator.zig#L59)
        const Slot = struct {
            _: void align(std.atomic.cache_line) = {},
            item: T,
            // XXX: Alternative: `available` as `ticket >> capacity_log2`.
            // Consumer compares `consumer_cursor >> capacity_log2` with `available`.
            // This compresses memory extremely. In edge cases, avoids wasting a cache line per `Slot`.
            // But most structs >32 bytes align to `usize`; Sequence is often `usize`, so dubious gains. Shifts add stable overhead.
            available: std.atomic.Value(Sequence),
        };
        const capacity = 1 << capacity_log2;
        const mask = capacity - 1;
        const SafetyChecks = if (runtime_safety) struct {
            consumer_local_cache_inited: std.atomic.Value(bool) align(std.atomic.cache_line) = .init(false),
        } else void;
        pub fn init(self: *@This()) void {
            self.* = .{
                .buf = undefined,
                .produce_cursor_to_claim = .init(0),
                .consume_cursor_to_release = .init(0),
                .safety = if (runtime_safety) .{} else {},
            };
            for (&self.buf) |*slot| {
                slot.available = .init(~@as(Sequence, 0));
            }
        }
        pub fn getCapacity(_: *@This()) usize {
            return capacity;
        }
        pub fn initConsumerLocal(self: *@This()) ConsumerLocal {
            if (runtime_safety) {
                const inited = self.safety.consumer_local_cache_inited.load(.monotonic);
                std.debug.assert(!inited);
                self.safety.consumer_local_cache_inited.store(true, .monotonic);
            }
            return .{
                .consume_cursor_to_claim = 0,
                .consume_cursor_to_invalidate = if (runtime_safety) 0 else {},
                .consume_cursor_to_release = if (runtime_safety) 0 else {},
            };
        }
        pub fn initProducerLocal(self: *@This()) ProducerLocal {
            return .{
                .consume_cursor_to_release = self.consume_cursor_to_release.load(.monotonic),
                .unpublished_produce = if (runtime_safety) 0 else {},
            };
        }
        fn probeProduceVacancy(cache_produce_cursor_to_claim: Sequence, cache_consume_cursor_to_release: Sequence) usize {
            // Since produce_cursor and consume_cursor are cached, and consume_cursor is generally older than produce_cursor.
            // There may be cases where the difference is too large, resulting in negative values; treat as 0 vacancy using saturating subtraction.
            // Under default u64 Sequence, even if produce_cursor increases by 10 billion per second, it takes 50 years to wrap around.
            // This means no ABA issues unless a thread waits 50 years since last consume_cursor cache update.
            return capacity -| (cache_produce_cursor_to_claim -% cache_consume_cursor_to_release);
        }
        pub fn probeProduceVacancyForConsumer(self: *@This(), cache_consume_cursor_to_release: Sequence) usize {
            const cache_produce_cursor_to_claim = self.produce_cursor_to_claim.load(.monotonic);
            return probeProduceVacancy(cache_produce_cursor_to_claim, cache_consume_cursor_to_release);
        }
        // Three APIs: 1. Claim one production; 2. Claim multiple, but succeed with remaining space if insufficient;
        // 3. Claim multiple exactly, and fail if space is insufficient.
        // XXX: One implementation could unify into `claimProduceInner`, with these as wrappers.
        // But that might not inline, adding overhead. These three have redundant code to ensure no extra call costs.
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
        // Returns a `Tickets`; iterate over it to get individual `Ticket` and item. Each `Ticket` must be published separately.
        // If space is insufficient, claim all remaining space for production.
        pub fn claimProduceMultiple(self: *@This(), count: usize, cache: *ProducerLocal) !ProduceTickets {
            std.debug.assert(count != 0);
            var cache_produce_cursor = self.produce_cursor_to_claim.load(.monotonic);
            var cas_result: ?Sequence = undefined;
            var new_produce_cursor: Sequence = undefined;
            var actual_count: usize = undefined;
            while (do: {
                // First check optimistic case: old consumer cache confirms enough for all requested productions.
                if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) < count) {
                    // If not optimistic, update consumer cache and recheck availability.
                    cache.consume_cursor_to_release = self.consume_cursor_to_release.load(.acquire);
                    const produce_avail = probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release);
                    actual_count = if (produce_avail >= count) count else if (produce_avail == 0) return error.MpscQueueVacancyUnavailableForProducer else produce_avail;
                } else actual_count = count;
                new_produce_cursor = cache_produce_cursor +% actual_count;
                // ABA safety relies on Sequence length, see `probeProduceVacancy`.
                cas_result = self.produce_cursor_to_claim.cmpxchgWeak(cache_produce_cursor, new_produce_cursor, .monotonic, .monotonic);
                break :do cas_result != null;
            }) {
                cache_produce_cursor = cas_result.?;
            }
            if (runtime_safety) cache.unpublished_produce += actual_count;
            return .{
                .first_ticket = cache_produce_cursor,
                .count = actual_count,
                .cache = if (runtime_safety) cache else {},
            };
        }
        // If space is insufficient, fail directly.
        pub fn claimProduceMultipleExact(self: *@This(), count: usize, cache: *ProducerLocal) !ProduceTickets {
            std.debug.assert(count != 0);
            var cache_produce_cursor = self.produce_cursor_to_claim.load(.monotonic);
            var cas_result: ?Sequence = undefined;
            var new_produce_cursor: Sequence = undefined;
            while (do: {
                // First check optimistic case: old consumer cache confirms enough for all requested productions.
                if (probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release) < count) {
                    // If not optimistic, update consumer cache and recheck availability.
                    cache.consume_cursor_to_release = self.consume_cursor_to_release.load(.acquire);
                    const produce_avail = probeProduceVacancy(cache_produce_cursor, cache.consume_cursor_to_release);
                    if (produce_avail == 0) return error.MpscQueueVacancyUnavailableForProducer;
                    if (produce_avail < count) return error.MpscQueueVacancyInsufficientForProducer;
                }
                new_produce_cursor = cache_produce_cursor +% count;
                // ABA safety relies on Sequence length, see `probeProduceVacancy`.
                cas_result = self.produce_cursor_to_claim.cmpxchgWeak(cache_produce_cursor, new_produce_cursor, .monotonic, .monotonic);
                break :do cas_result != null;
            }) {
                cache_produce_cursor = cas_result.?;
            }
            if (runtime_safety) cache.unpublished_produce += count;
            return .{
                .first_ticket = cache_produce_cursor,
                .count = count,
                .cache = if (runtime_safety) cache else {},
            };
        }
        pub fn nextProduceTicket(self: *@This(), tickets: *ProduceTickets) ?struct { ProduceTicket, *T } {
            if (tickets.count == 0) return null;
            const produce_ticket: ProduceTicket = .{
                .v = tickets.first_ticket,
                .cache = if (runtime_safety) tickets.cache else {},
            };
            tickets.count -= 1;
            tickets.first_ticket +%= 1;
            return .{ produce_ticket, &self.buf[produce_ticket.v & mask].item };
        }
        pub fn publishProducedUnsafe(self: *@This(), produce_ticket: ProduceTicket) void {
            if (runtime_safety) produce_ticket.cache.unpublished_produce -= 1;
            self.buf[produce_ticket.v & mask].available.store(produce_ticket.v, .release);
        }
        pub fn publishProduced(self: *@This(), produce_ticket: ProduceTicket, item_ref: **T) void {
            if (runtime_safety) {
                // In `runtime_safety`, ensure no repeated publish of the same ticket.
                const old_available = self.buf[produce_ticket.v & mask].available.load(.monotonic);
                std.debug.assert((produce_ticket.v >> capacity_log2) == ((old_available >> capacity_log2) +% 1));
                // Ensure `item_ref` to poison matches the ticket.
                std.debug.assert(&self.buf[produce_ticket.v & mask].item == item_ref.*);
            }
            self.publishProducedUnsafe(produce_ticket);
            item_ref.* = undefined;
        }
        pub fn claimConsume(self: *@This(), cache: *ConsumerLocal) !struct { ConsumeTicket, *T } {
            const consume_ticket: ConsumeTicket = .{
                .v = cache.consume_cursor_to_claim,
                .cache = if (runtime_safety) cache else {},
            };
            const available: Sequence = self.buf[consume_ticket.v & mask].available.load(.acquire);
            if (available != consume_ticket.v) return error.MpscQueueProductUnavailableForConsumer;
            cache.consume_cursor_to_claim +%= 1;
            return .{ consume_ticket, &self.buf[consume_ticket.v & mask].item };
        }
        pub fn releaseConsumedUnsafe(self: *@This(), consume_ticket: ConsumeTicket) void {
            if (runtime_safety) {
                consume_ticket.cache.consume_cursor_to_invalidate = consume_ticket.v +% 1;
                consume_ticket.cache.consume_cursor_to_release = consume_ticket.v +% 1;
            }
            self.consume_cursor_to_release.store(consume_ticket.v +% 1, .release);
        }
        pub fn releaseConsumed(self: *@This(), consume_ticket: ConsumeTicket, item_ref: **T) void {
            if (runtime_safety) {
                std.debug.assert(consume_ticket.cache.consume_cursor_to_invalidate == consume_ticket.v);
                std.debug.assert(&self.buf[consume_ticket.v & mask].item == item_ref.*);
            }
            releaseConsumedUnsafe(self, consume_ticket);
            item_ref.* = undefined;
        }
        pub fn invalidateConsumed(self: *@This(), consume_ticket: ConsumeTicket, item_ref: **T) void {
            if (runtime_safety) {
                std.debug.assert(consume_ticket.cache.consume_cursor_to_invalidate == consume_ticket.v);
                std.debug.assert(&self.buf[consume_ticket.v & mask].item == item_ref.*);
                self.safety.consume_cursor_to_invalidate +%= 1;
            }
            item_ref.* = undefined;
        }
        pub fn releaseConsumedInvalidated(self: *@This(), consume_ticket: ConsumeTicket) void {
            if (runtime_safety) {
                std.debug.assert(consume_ticket.cache.consume_cursor_to_invalidate == consume_ticket.v +% 1);
            }
            releaseConsumedUnsafe(self, consume_ticket);
        }
    };
}
