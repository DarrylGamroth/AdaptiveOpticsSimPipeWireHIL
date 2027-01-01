import Clocks

@testset "Rolling WFS histograms preserve HDR precision through expiry" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    hdr = adapter.HDR
    monitor = adapter._LatencyMonitor("wfs", 1_000_000)
    reader = adapter._LatencyReader(monitor)
    clock = Clocks.CachedNanoClock(1_000_000_000)
    words = monitor.words
    @test length(words) == adapter._HDR_WORDS
    function record!(seq, ns)
        t = Clocks.time_nanos(clock)
        receipt = isnothing(ns) ? 0 : t + ns
        adapter._record_latency!(monitor, UInt64.((1, seq, t, t, receipt)))
    end
    # Both values fall in one display bin. The percentile must still change
    # after the larger observation leaves the short window.
    record!(1, 1_033_333)
    record!(2, nothing)
    record!(3, 10_000_000_001)
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test words[300:303] == [2, 2, 1, 1]
    @test words[575:578] == words[300:303]
    Clocks.advance!(clock, Int64(9_950_000_000))
    record!(4, 1_003_333)
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test count(!iszero, words[308:573]) == 1
    @test words[304:307] == words[579:582] == words[29:32]
    Clocks.advance!(clock, Int64(50_000_000))
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test words[300:303] == [1, 1, 0, 0]
    @test words[305] == words[307] == 1_003_333
    @test words[580] == words[582] == 1_033_333
    Clocks.advance!(clock, Int64(50_000_000_000))
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test all(iszero, words[300:573])
    @test words[575:578] == [1, 1, 0, 0]
    @test words[580] == 1_003_333
    @test words[25:28] == [3, 3, 1, 1]
    Clocks.advance!(clock, Int64(10_000_000_000))
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test all(iszero, words[575:848])
    @test !adapter._refresh_latency!(reader, monitor, clock)

    # Two full rotations with small jitter, exact boundary values and shared
    # buckets. Compare with independent fresh HDRs built from raw durations.
    values = [i % 113 == 0 ? 10_000_000_000 : 900_000 + (i * 7297) % 200_000
        for i in 1:650]
    for (i, ns) in pairs(values)
        Clocks.advance!(clock, Int64(200_000_000 + (isodd(i) ? 1 : -1)))
        record!(i + 4, ns)
        adapter._refresh_latency!(reader, monitor, clock)
    end
    for (offset, count) in ((298, 50), (573, 300))
        expected = hdr.Histogram(1, 10_000_000_000, 3)
        recent = last(values, count)
        for ns in recent
            hdr.record_value!(expected, ns)
        end
        @test words[offset + 2] == sum(words[(offset + 10):(offset + 275)]) == count
        @test words[offset + 3] == Base.count(>(1_000_000), recent)
        @test words[offset + 9] == maximum(recent)
        for (j, p) in enumerate((50.0, 99.0, 99.9))
            @test words[offset + 5 + j] ==
                min(maximum(recent), hdr.value_at_percentile(expected, p))
        end
    end
    @atomic monitor.current = adapter._LatencyGeneration(2)
    @test !adapter._refresh_latency!(reader, monitor, clock)
    adapter._record_latency!(monitor, UInt64.((2, 1, 1, 2, 13)))
    @test adapter._refresh_latency!(reader, monitor, clock)
    @test words[300:307] == words[575:582] == [1, 0, 0, 0, 12, 12, 12, 12]
end

@testset "Published sparse intervals retain HDR counts and monotonic boundaries" begin
    hil = AdaptiveOpticsSimPipeWireHIL
    hdr = hil.HDR
    clock = Clocks.CachedNanoClock(1_000_000_000)
    monitor = hil._LatencyMonitor("wfs", 2_000_000)
    reader = hil._LatencyReader(monitor)
    for i in 1:12
        t = Clocks.time_nanos(clock)
        hil._record_latency!(monitor, UInt64.((1, i, t, t, t + 920_000 + i * 10_000)))
        Clocks.advance!(clock, Int64(200_000_000))
        @test hil._refresh_latency!(reader, monitor, clock)
    end
    words = monitor.words
    pos = hil._HDR_LENGTH
    for i in 12:-1:5
        start = 1_000_000_000 + (i - 1) * 200_000_000
        @test words[(pos + 1):(pos + 6)] == [start, start + 200_000_000, 1, 0, 0, 0]
        low = hdr.lowest_equivalent_value(reader.windows.pending, 920_000 + i * 10_000)
        @test words[(pos + 7):(pos + 9)] == [1, low, 1]
        pos += 9
    end
    @test pos == words[hil._HDR_LENGTH]
    @atomic monitor.current = hil._LatencyGeneration(2)
    t = Clocks.time_nanos(clock)
    hil._record_latency!(monitor, UInt64.((2, 1, t, t, 0)))
    Clocks.advance!(clock, Int64(200_000_000))
    @test hil._refresh_latency!(reader, monitor, clock)
    pos = hil._HDR_LENGTH
    @test words[pos + 5] == 1
    @test words[pos] == pos + 7
end

@testset "Large HDR intervals retain statistics and recover on the next tick" begin
    hil = AdaptiveOpticsSimPipeWireHIL
    clock = Clocks.CachedNanoClock(1_000_000_000)
    monitor = hil._LatencyMonitor("wfs", 2_000_000)
    reader = hil._LatencyReader(monitor)
    for i in 1:1021
        hil._record_latency!(monitor, UInt64.((1, i, 100, 100, 100 + i)))
    end
    @test hil._refresh_latency!(reader, monitor, clock)
    words = monitor.words
    pos = hil._HDR_LENGTH
    @test words[pos] == pos + 7
    @test words[pos + 3] == words[300] == 1021
    @test words[pos + 7] == 0
    Clocks.advance!(clock, Int64(200_000_000))
    hil._record_latency!(monitor, UInt64.((1, 1022, 100, 100, 200)))
    @test hil._refresh_latency!(reader, monitor, clock)
    @test words[pos] == pos + 9 + 7
    @test words[(pos + 7):(pos + 9)] == [1, 100, 1]
    @test words[300] == 1022
end
