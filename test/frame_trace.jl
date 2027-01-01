import Clocks

@testset "One injected clock across WFS and command ports" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    clock = Clocks.CachedNanoClock(100)
    config = (frame_node_name="wfs", rate=SPA.Fraction(2000, 1),
        command_node_name=(a="a", b="b"), frame_encoding=:float32,
        command_scale=(a=1.0f0, b=1.0f0), exposure_duration_ns=UInt64(10))
    ports = adapter._prepare_exchange_state(zeros(Float32, 2),
        (a=zeros(Float32, 1), b=zeros(Float32, 1)), config, clock)
    trace = adapter._open_frame_trace(config; monitor=true)
    reader = adapter._LatencyReader(trace.latency)
    adapter._acquired!(trace, UInt64(1), UInt64(1), adapter._timing_tick(ports.a))
    Clocks.advance!(clock, Int64(25))
    ports.a.frame_published[] = 1
    adapter._record_frame_publication!(ports.a, UInt64(1),
        adapter._monotonic_nanoseconds(ports.a.timing_clock))
    for port in ports
        Clocks.advance!(clock, Int64(40))
        adapter._complete_frame_command_timing!(port, UInt64(1),
            adapter._monotonic_nanoseconds(port.timing_clock))
    end
    adapter._finish_lockstep!(trace, ports)
    @test adapter._refresh_latency!(reader, trace.latency)
    @test trace.latency.words[23:24] == [100, 205]
    @test trace.latency.words[29:32] == fill(105, 4)
    base = adapter._FRAME_HEADER_WORDS
    @test trace.words[(base + 1):(base + 5)] == [1, 1, 100, 125, 205]
    trace.words[2] = 1
    adapter._publish_frame_outcome!(trace, UInt64.((1, 2, 300, 320, 400)))
    @test adapter._refresh_latency!(reader, trace.latency)
    @test trace.latency.words[25] == 2
    @test trace.words[4] == 1
    @test adapter._timing_tick(adapter.ArrayStreamState(1, Float32, clock)) == 205
end

struct RepeatedFrameBoundary end
AdaptiveOpticsSimPipeWireHIL.step_hil_frame!(::RepeatedFrameBoundary) = UInt64(1)

@testset "Rejected frame sequences are not acquisitions" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    state = adapter.ExchangeState(zeros(Float32, 2), zeros(Float32, 1), UInt64(10))
    state.frame_published[] = 1
    config = (frame_node_name="wfs", rate=SPA.Fraction(2000, 1))
    trace = state.frame_trace = adapter._open_frame_trace(config; monitor=true)
    owner = (; state, boundary=RepeatedFrameBoundary())
    @test_throws PipeWireHILError adapter._step_and_publish_frame!(
        owner, nothing, nothing, nothing, nothing)
    adapter._finish_lockstep!(trace, state)
    @test trace.cursor == 0
    @test (@atomic trace.latency.current).missing == 0
end

@testset "WFS availability through coherent command receipt" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    config = (frame_node_name="wfs", rate=SPA.Fraction(2000, 1))
    trace = adapter._open_frame_trace(config)
    @test trace !== nothing
    @test trace.words[3] == 500_000
    @test trace.words[4] == 0
    ports = (a=adapter.ExchangeState(zeros(Float32, 2), zeros(Float32, 1), UInt64(10)),
        b=adapter.ExchangeState(zeros(Float32, 2), zeros(Float32, 1), UInt64(10)))
    for port in ports
        port.frame_published[] = 1
        adapter._record_frame_publication!(port, UInt64(1), 110)
    end
    adapter._complete_frame_command_timing!(ports.b, UInt64(1), 180)
    adapter._complete_frame_command_timing!(ports.a, UInt64(1), 200)
    adapter._acquired!(trace, UInt64(1), UInt64(1), UInt64(90))
    adapter._finish_lockstep!(trace, ports)
    base = adapter._FRAME_HEADER_WORDS
    @test trace.words[(base + 1):(base + 5)] == [1, 1, 90, 110, 200]
    @test trace.words[4] == 1
    ports.a.frame_published[] = 2
    adapter._record_frame_publication!(ports.a, UInt64(2), 250)
    adapter._complete_frame_command_timing!(ports.a, UInt64(2), 300)
    adapter._acquired!(trace, UInt64(1), UInt64(2), UInt64(240))
    adapter._finish_lockstep!(trace, ports)
    @test trace.words[(base + 6):(base + 10)] == [1, 2, 240, 250, 0]
    @test trace.words[4] == 2
    adapter._acquired!(trace, UInt64(1), UInt64(3), UInt64(350))
    adapter._acquired!(trace, UInt64(1), UInt64(4), UInt64(450))
    ports.a.frame_published[] = 4
    adapter._record_frame_publication!(ports.a, UInt64(4), 480)
    adapter._sync_publication!(trace, ports.a)
    adapter._finish_through!(trace, UInt64(4), UInt64(510))
    @test trace.words[(base + 11):(base + 20)] == [1, 3, 350, 0, 0, 1, 4, 450, 480, 510]
    for i in 1:adapter._FRAME_SLOTS
        adapter._acquired!(trace, UInt64(2), UInt64(i), UInt64(i))
    end
    @test trace.count == adapter._FRAME_HISTORY
    adapter._finish_through!(trace, typemax(UInt64), UInt64(0))
    @test trace.words[4] == 4 + adapter._FRAME_SLOTS
    @test trace.words[base + 17] == adapter._FRAME_SLOTS
    # Header staged but queue_buffer! failed before publication.
    adapter._record_frame_publication!(ports.a, UInt64(5), 600)
    adapter._acquired!(trace, UInt64(1), UInt64(5), UInt64(550))
    adapter._finish_lockstep!(trace, ports)
    @test trace.words[base + 24] == 0
end

@testset "Continuous latency and opt-in frame detail" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    config = (frame_node_name="wfs", rate=SPA.Fraction(2000, 1))
    for detailed in (false, true)
        trace = adapter._open_frame_trace(config; monitor=true, detailed)
        monitor = trace.latency
        reader = adapter._LatencyReader(monitor)
        @test isempty(trace.words) == !detailed
        @test !adapter._refresh_latency!(reader, monitor)
        commit = adapter._publish_frame_outcome!
        commit(trace, UInt64.((1, 1, 10, 20, 0)))
        @test adapter._refresh_latency!(reader, monitor)
        @test monitor.words[25:28] == [0, 0, 1, 0]
        @test all(iszero, monitor.words[29:298])
        for seq in 2:70_001
            commit(trace, UInt64.((1, seq, 10, 20, 500_010)))
        end
        commit(trace, UInt64.((1, 70_002, 10, 20, 500_011)))
        commit(trace, UInt64.((1, 70_003, 10, 20, 10_000_000_011)))
        @test adapter._refresh_latency!(reader, monitor)
        @test monitor.words[25:28] == [70_002, 2, 1, 1]
        @test sum(monitor.words[33:298]) == 70_001
        @test maximum(monitor.words[33:298]) == 70_001
        @test monitor.words[32] == 500_001
        @test !adapter._refresh_latency!(reader, monitor)
        @test trace.cursor == (detailed ? 70_003 : 0)
        @atomic monitor.current = adapter._LatencyGeneration(2)
        @test !adapter._refresh_latency!(reader, monitor)
        @test isodd(monitor.words[2])
        commit(trace, UInt64.((2, 1, 5, 10, 14)))
        @test adapter._refresh_latency!(reader, monitor)
        @test iseven(monitor.words[2])
        @test monitor.words[21:32] == [2, 1, 5, 14, 1, 0, 0, 0, 9, 9, 9, 9]
        @test sum(monitor.words[33:298]) == 1
    end
end

@testset "Latency interval swaps preserve all outcomes" begin
    adapter = AdaptiveOpticsSimPipeWireHIL
    monitor = adapter._LatencyMonitor("wfs", 500_000)
    reader = adapter._LatencyReader(monitor)
    writer = Threads.@spawn begin
        for i in 1:40_000
            receipt = isodd(i) ? 600_010 : 0
            adapter._record_latency!(monitor, UInt64.((1, i, 10, 20, receipt)))
            i % 4000 == 0 && yield()
        end
    end
    while !istaskdone(writer)
        if adapter._refresh_latency!(reader, monitor)
            words = monitor.words
            @test words[22] == words[25] + words[27]
            @test words[25] == words[26] == sum(words[33:298])
        end
        yield()
    end
    wait(writer)
    adapter._refresh_latency!(reader, monitor)
    @test monitor.words[22] == 40_000
    @test monitor.words[25:28] == [20_000, 20_000, 20_000, 0]
    @test sum(monitor.words[33:298]) == 20_000
end
include("latency_windows.jl")
