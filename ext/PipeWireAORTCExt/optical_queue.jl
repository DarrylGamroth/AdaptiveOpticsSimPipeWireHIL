# A private self-connected PipeWire graph. Each complete ndarray carries one
# matched set of [plane, y, x] Float32 OPDs in metres. Julia's [x,y] planes
# already have x contiguous. The queue and both pools live for one generation.
# Four complete pairs cover 200 ms at the maximum admission rate. A
# separate worker-owned pair can remain in use throughout a stall.
const QUEUE_DEPTH = 4
const QUEUE_POLL_SECONDS = 0.002
const INPUT_SCHEMA = "aos-hil/optical-opd-planes-m-f32/1"

mutable struct OpticalQueue
    pupil::Matrix{Float32}
    atmosphere::Union{Nothing,Matrix{Float32}}
    pending::Atomic{Bool}
    ready::Atomic{Bool}
    published::Atomic{UInt64}
    received::Atomic{UInt64}
    full::Atomic{Bool}
    pts::Int64
    loop::Union{Nothing,ThreadLoop}
    resources::Vector{Any}
end

function OpticalQueue(pupil, atmosphere)
    return OpticalQueue(
        zeros(Float32, size(pupil)),
        isnothing(atmosphere) ? nothing : zeros(Float32, size(pupil)),
        Atomic{Bool}(false), Atomic{Bool}(false),
        Atomic{UInt64}(0), Atomic{UInt64}(0), Atomic{Bool}(false),
        0, nothing, Any[],
    )
end

function Base.close(q::OpticalQueue)
    isnothing(q.loop) && return
    isrunning(q.loop) && stop!(q.loop)
    failures = Exception[]
    for resource in Iterators.reverse(q.resources)
        try
            close(resource)
        catch err
            push!(failures, err)
        end
    end
    empty!(q.resources)
    q.loop = nothing
    q.pending[] = q.ready[] = q.full[] = false
    isempty(failures) || throw(CompositeException(failures))
    return nothing
end

function queue_link(core, registry, output, input)
    function lookup(name, direction)
        nodes = find_globals(registry; interface = "PipeWire:Interface:Node",
            properties = ("node.name" => name,))
        isempty(nodes) && return nothing
        id = string(only(nodes).id)
        ports = find_globals(registry; interface = "PipeWire:Interface:Port",
            properties = ("node.id" => id, "port.direction" => direction))
        return isempty(ports) ? nothing : only(ports)
    end
    start = time_ns()
    while true
        roundtrip(registry)
        source, sink = lookup(output, "out"), lookup(input, "in")
        if !isnothing(source) && !isnothing(sink)
            return with_thread_loop_lock(main_loop(core)) do _
                create_object(core, "link-factory", Link; properties = Dict(
                    "link.output.node" => source.properties["node.id"],
                    "link.output.port" => string(source.id),
                    "link.input.node" => sink.properties["node.id"],
                    "link.input.port" => string(sink.id),
                    "object.linger" => "false",
                ))
            end
        end
        time_ns() - start < PREPARATION_TIMEOUT_NS || error("Missing optical queue port")
        sleep(0.001)
    end
end

struct PublishPlanes{O}
    observation::O
    buffer::StreamBuffer
end

function (callback::PublishPlanes)(stream)
    o = callback.observation
    q = o.queue
    q.ready[] && !o.failed[] || return nothing
    buffer = callback.buffer
    dequeue_buffer!(buffer, stream) || return nothing
    sent = false
    try
        metadata = snapshot_metadata(o.snapshot)
        data = buffer_data(buffer)
        extent = sizeof(q.pupil) * (isnothing(q.atmosphere) ? 1 : 2)
        wire = reinterpret(Float32, buffer_memory(data, extent))
        offset = 1
        for snapshot in snapshots(o)
            values = snapshot_values(snapshot)
            copyto!(wire, offset, values, 1, length(values))
            offset += length(values)
        end
        set_chunk!(data; offset = 0, size = extent, stride = sizeof(Float32) * size(q.pupil, 1))
        set_buffer_size!(buffer, length(wire))
        set_buffer_header!(buffer, BufferHeader(0, 0, metadata.pts, 0, metadata.sequence))
        queue_buffer!(buffer, stream)
        sent = true
        q.published[] = metadata.sequence
        q.ready[] = false
        release!(o)
    catch
        o.failed[] = true
    finally
        sent || return_buffer!(buffer, stream)
    end
    return nothing
end

struct ReceivePlanes{O}
    observation::O
    buffer::StreamBuffer
end

function (callback::ReceivePlanes)(stream)
    o = callback.observation
    q = o.queue
    (q.full[] || o.failed[]) && return nothing
    buffer = callback.buffer
    dequeue_buffer!(buffer, stream) || return nothing
    try
        header = buffer_header(buffer)
        wire = reinterpret(Float32, bytes(buffer_data(buffer)))
        n = length(q.pupil)
        length(wire) == n * (isnothing(q.atmosphere) ? 1 : 2) ||
            throw(DimensionMismatch("incomplete optical snapshot"))
        copyto!(q.pupil, 1, wire, 1, n)
        if !isnothing(q.atmosphere)
            copyto!(q.atmosphere, 1, wire, n + 1, n)
        end
        q.pts = header.pts
        q.received[] = header.sequence
        q.full[] = true
    catch
        o.failed[] = true
    finally
        queue_buffer!(buffer, stream)
    end
    return nothing
end

struct QueueClock{O,P,C}
    observation::O
    publisher::P
    consumer::C
end

# A driver can be elected before it finishes negotiation.
can_trigger(stream) =
    stream_state(stream) == PipeWireAO.LibPipeWire.PW_STREAM_STATE_STREAMING &&
    is_driving(stream)

function (clock::QueueClock)(_, _)
    o = clock.observation
    o.failed[] && return nothing
    q = o.queue
    try
        if q.ready[] && can_trigger(clock.publisher)
            trigger_process!(clock.publisher)
        end
        if !q.full[] && q.published[] != q.received[] && can_trigger(clock.consumer)
            trigger_process!(clock.consumer)
        end
    catch
        o.failed[] = true
    end
    return nothing
end

function open_queue!(o; cpu = nothing)
    q = o.queue
    isnothing(q.loop) || throw(ArgumentError("optical queue already open"))
    q.pending[] = q.ready[] = q.full[] = false
    q.published[] = q.received[] = typemax(UInt64)
    function own(resource)
        push!(q.resources, resource)
        return resource
    end
    try
        loop = q.loop = own(ThreadLoop("AOS-HIL-optics"))
        properties = Dict("support.dbus" => "false")
        isnothing(cpu) || (properties["thread.affinity"] = "[ $cpu ]")
        context = own(Context(loop; properties))
        for name in ("scheduler-v1", "link-factory")
            own(load_module(context, "libpipewire-module-" * name))
        end
        core = own(CoreConnection(context; self = true))
        registry = own(Registry(core))
        own(load_module(context, "libpipewire-module-queue"; arguments = """
            remote.name = internal
            node.name = optical-snapshots
            queue.max-buffers = $QUEUE_DEPTH
            queue.storage = copy
            queue.overflow = drop-oldest
            capture.props = { node.name = optical-in }
            playback.props = { node.name = optical-out }
            """))
        shape = (isnothing(q.atmosphere) ? 1 : 2, reverse(size(q.pupil))...)
        format = NdArrayFormat(NdArray.F32_LE, shape; layout = NdArray.ROW_MAJOR,
            rate = SPA.Fraction(UInt32(20), UInt32(1)))
        params = AdaptiveOpticsSimPipeWireHIL._stream_parameters(format, INPUT_SCHEMA;
            buffers = QUEUE_DEPTH + 2, metadata = ())
        function endpoint(name, direction, process)
            props = AdaptiveOpticsSimPipeWireHIL._stream_properties(name; driver = true)
            stream = own(Stream(core, name; properties = props, on_process = process))
            precompile(process, (typeof(stream),))
            connect!(stream, direction;
                flags = STREAM_MAP_BUFFERS | STREAM_DRIVER | STREAM_NO_CONVERT, params)
            return stream
        end
        source = endpoint("opd", :output, PublishPlanes(o, StreamBuffer()))
        sink = endpoint("imaging", :input, ReceivePlanes(o, StreamBuffer()))
        PipeWireAO.start!(loop)
        own(queue_link(core, registry, "opd", "optical-in"))
        own(queue_link(core, registry, "optical-out", "imaging"))
        # Independent scheduling. No lock on this loop, driver trigger or
        # observer wait enters the simulator's exchange path.
        clock = QueueClock(o, source, sink)
        with_thread_loop_lock(loop) do _
            own(TimerSource(loop, clock;
                delay = QUEUE_POLL_SECONDS, interval = QUEUE_POLL_SECONDS))
        end
    catch
        close(q)
        rethrow()
    end
    return nothing
end
