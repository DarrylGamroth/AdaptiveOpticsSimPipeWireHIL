# Reuse the Float32 capture and link fixtures on an isolated software graph.
function _test_mapped_delivery(source, format, schema, layouts)
    api = AdaptiveOpticsSimPipeWireHIL
    array = reshape(Float32.(1:6), 2, 3)
    capture = LiveAppliedCapture(StreamBuffer(), zeros(Float32, length(array)),
        BufferHeader(0, 0, 0, 0, 0), Threads.Atomic{UInt64}(0))
    sink = registry = link = nothing
    try
        with_thread_loop_lock(source.loop) do _
            sink = Stream(source.core, "mapped-consumer";
                properties=Dict("node.name" => "mapped-consumer",
                    "node.want-driver" => "true", "priority.driver" => "100"),
                on_process=capture)
            precompile(capture, (typeof(sink),))
            connect!(sink, :input;
                flags=STREAM_MAP_BUFFERS | STREAM_INACTIVE | STREAM_DONT_RECONNECT | STREAM_DRIVER,
                params=(ndarray_format(format; schema),
                    Pod(buffers_param(size=sizeof(array), buffers=2,
                        data_types=1 << Int(SPA.DATA_MEM_FD),
                        metadata_types=1 << Int(SPA.META_HEADER))),
                    Pod(header_metadata_param())))
            registry = Registry(source.core)
        end
        _wait_for_hil_condition() do
            roundtrip(registry)
            all((source.stream, sink)) do stream
                length(find_globals(registry; interface=PORT_INTERFACE,
                    properties=("node.id" => string(node_id(stream)),))) == 1
            end
        end
        link = calibration_live_link(source.core, registry, source.stream, sink)
        with_thread_loop_lock(source.loop) do _
            set_active!(sink, true)
        end
        _wait_for_hil_condition(() -> api.mapped_array_status(source).streaming)
        @test api.mapped_array_status(source).layout == format.layout

        # Both paths must release the loan and leave the sequence available.
        sequence = UInt64(1)
        @test !api.publish_mapped_array!((args...) -> false, source; sequence)
        @test_throws ErrorException api.publish_mapped_array!(
            (args...) -> error("preparation failed"), source; sequence)
        state = api.mapped_array_status(source)
        @test state.returned == 2
        @test iszero(state.sequence) && iszero(state.published)

        published = api.publish_mapped_array!(source; sequence, pts=Int64(123)) do storage, selected...
            @test_throws InvalidStateException api.publish_mapped_array!(identity, source; sequence)
            @test length(selected) == (isnothing(layouts) ? 0 : 1)
            negotiated = isnothing(layouts) ? format : only(selected)
            @test negotiated.layout == format.layout
            api.copy_mapped_array!(storage, negotiated, array)
        end
        @test published
        @test_throws ArgumentError api.publish_mapped_array!(identity, source; sequence)
        _wait_for_hil_condition() do
            with_thread_loop_lock(source.loop) do _
                capture.sequence[] == sequence && return true
                trigger_process!(sink)
                return false
            end
        end
        @test capture.header.pts == 123
        @test capture.values == vec(format.layout == NdArray.ROW_MAJOR ? permutedims(array) : array)
        state = api.mapped_array_status(source)
        @test state.published == 1 && state.sequence == sequence
        @test state.returned == 2 && iszero(state.revoked)
    finally
        with_thread_loop_lock(source.loop) do _
            isnothing(link) || close(link)
            isnothing(sink) || close(sink)
            isnothing(registry) || close(registry)
        end
    end
end

@testset "Mapped loans on a private core" begin
    _with_private_core() do remote
        row, column = NdArray.ROW_MAJOR, NdArray.COLUMN_MAJOR
        option = PipeWireArrayStreamOptions(; node_name="mapped-source", media_name="mapped-source",
            schema="test.mapped/1", format=NdArrayFormat(NdArray.F32_LE, (2, 3); layout=row))
        for (layouts, layout) in ((nothing, row), ((column, row), column))
            format = NdArrayFormat(NdArray.F32_LE, (2, 3); layout)
            AdaptiveOpticsSimPipeWireHIL.with_mapped_array_source(option; remote, layouts) do source
                _test_mapped_delivery(source, format, option.schema, layouts)
            end
        end
    end
end
