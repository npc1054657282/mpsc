const std = @import("std");

fn createMpscChannelModule(
    b: *std.Build,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
) *std.Build.Module {
    const mpsc_queue_module = b.createModule(.{
        .root_source_file = b.path("mpsc_queue.zig"),
        .target = target,
        .optimize = optimize,
    });
    const mpsc_queue_options = b.addOptions();
    mpsc_queue_options.addOption(bool, "enable_sequence_type_override_warning", true);
    mpsc_queue_options.addOption(bool, "enable_small_object_warning", true);
    mpsc_queue_options.addOption(?bool, "runtime_safety", null);
    mpsc_queue_module.addOptions("mpsc_queue_options", mpsc_queue_options);

    const mpsc_channel_module = b.createModule(.{
        .root_source_file = b.path("mpsc_channel.zig"),
        .target = target,
        .optimize = optimize,
    });
    mpsc_channel_module.addImport("mpsc_queue", mpsc_queue_module);
    return mpsc_channel_module;
}

pub fn build(b: *std.Build) void {
    const test_filters: []const []const u8 = b.option(
        []const []const u8,
        "test_filter",
        "Skip tests that do not match any of the specified filters",
    ) orelse &.{};
    const test_targets = [_]std.Target.Query{
        .{}, // native
    };
    const test_step = b.step("test", "Run unit tests");
    for (test_targets) |test_target| {
        const unit_tests = b.addTest(.{
            .root_module = createMpscChannelModule(
                b,
                b.resolveTargetQuery(test_target),
                b.standardOptimizeOption(.{}),
            ),
            .filters = test_filters,
        });
        const run_unit_tests = b.addRunArtifact(unit_tests);
        test_step.dependOn(&run_unit_tests.step);
    }
}
