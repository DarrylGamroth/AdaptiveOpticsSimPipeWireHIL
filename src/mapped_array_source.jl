# A sparse parameter source has its own control loop. The graph's existing
# driver consumes queued loans. No process callback fills or copies a payload.
mutable struct MappedArraySource{L,C,S,F}
    loop::L
    core::C
    stream::S
    format::F
    generation::Base.RefValue{UInt64}
    preparing::Bool
    sequence::UInt64
    published::Int
    returned::Int
    revoked::Int
    unavailable::Int
    closed::Bool
end

"""
    with_mapped_array_source(f, option::PipeWireArrayStreamOptions; remote)

Open one non-driving, header-only output on a dedicated loop. Call `f(source)`
and close the source on return or failure. Use an explicit remote and an
existing graph driver. Serialize publication and teardown from the caller.
The source has no private array slot. Its negotiated pool owns the storage.
"""
function with_mapped_array_source(f, option::PipeWireArrayStreamOptions; remote)
    name = _nonempty_string(remote, "array.remote")
    isempty(option.metadata) || throw(ArgumentError("mapped outputs support Header only"))
    loop = context = core = stream = source = nothing
    try
        loop = ThreadLoop("AOS-mapped")
        context = Context(loop)
        core = CoreConnection(context; properties=Dict("remote.name" => name))
        properties = _stream_properties(option.node_name)
        merge!(properties, Dict(option.properties))
        properties["media.name"] = option.media_name
        properties["media.schema"] = option.schema
        properties["node.virtual"] = "true"
        generation = Ref(UInt64(0))
        stream = Stream(core, option.node_name; properties,
            on_buffer_removed=(_, _) -> (generation[] += 1; nothing))
        params = (ndarray_format(option.format; schema=option.schema),
            Pod(buffers_param(size=payload_size(option.format), buffers=option.buffers,
                blocks=1, data_types=1 << Int(SPA.DATA_MEM_FD),
                metadata_types=1 << Int(SPA.META_HEADER))),
            Pod(header_metadata_param()))
        connect!(stream, :output;
            flags=STREAM_DONT_RECONNECT | STREAM_NO_CONVERT, params)
        source = MappedArraySource(loop, core, stream, option.format, generation, false,
            UInt64(0), 0, 0, 0, 0, false)
        start!(loop)
        return f(source)
    finally
        source === nothing || (source.closed = true)
        errors = _close_pipewire_resources!(loop, context, core, stream, nothing)
        isempty(errors) || throw(CompositeException(errors))
    end
end

"""
    mapped_array_status(source)

Read the link state, last queued sequence and loan counters under the source
loop lock. Publication counts queue operations, independent of graph adoption.
"""
function mapped_array_status(source::MappedArraySource)
    source.closed && throw(InvalidStateException("mapped array source is closed", :closed))
    return with_thread_loop_lock(source.loop) do _
        streaming = stream_state(source.stream) == PipeWireAO.LibPipeWire.PW_STREAM_STATE_STREAMING
        (; streaming, source.sequence, source.published, source.returned, source.revoked,
            source.unavailable)
    end
end

# A separate mapping keeps the loan address valid outside the loop lock. The
# native stream can revoke its own buffer while the caller is writing.
function _borrow_mapped_array!(source, buffer, sequence, extent)
    return with_thread_loop_lock(source.loop) do _
        source.preparing && throw(InvalidStateException("mapped array already in progress", :busy))
        sequence > source.sequence || throw(ArgumentError("stale mapped array sequence"))
        if !dequeue_buffer!(buffer, source.stream)
            source.unavailable += 1
            return nothing
        end
        try
            data = buffer_data(buffer)
            data_type(data) == SPA.DATA_MEM_FD || throw(ArgumentError("expected MemFd output, got $(data_type(data))"))
            capacity(data) >= extent || throw(ArgumentError("mapped output is too short"))
            mapping = map_data(data; writable=true)
            source.preparing = true
            return (; mapping, generation=source.generation[])
        catch
            return_buffer!(buffer, source.stream)
            source.returned += 1
            rethrow()
        end
    end
end

function _finish_mapped_array!(source, buffer, generation, ready, sequence, pts, extent, stride, count)
    return with_thread_loop_lock(source.loop) do _
        source.preparing = false
        if source.generation[] != generation
            # The stream has already removed this pool. Never touch the old handle.
            source.revoked += 1
            return false
        end
        queued = false
        try
            ready || return false
            set_chunk!(buffer_data(buffer); offset=0, size=extent, stride)
            set_buffer_size!(buffer, count)
            set_buffer_header!(buffer, BufferHeader(0, 0, pts, 0, sequence))
            queue_buffer!(buffer, source.stream)
            queued = true
            source.sequence = sequence
            source.published += 1
            return true
        finally
            if !queued
                return_buffer!(buffer, source.stream)
                source.returned += 1
            end
        end
    end
end

"""
    publish_mapped_array!(prepare!, source; sequence::UInt64, pts::Int64=0) -> Bool

Borrow an inactive shared MemFd output and call `prepare!(storage)` outside
the source loop lock. Storage has the negotiated element type and reversed
axes for row-major wire order. Write the entire array and return `true` to
queue it. Never retain the view. Return `false` to cancel. On failure the
loan is returned and the error propagates. No available loan or a revoked
pool also returns `false`. Only a successful queue advances the positive
sequence. The stream header timestamp is in nanoseconds.
"""
function publish_mapped_array!(prepare!, source::MappedArraySource;
        sequence::UInt64, pts::Int64=Int64(0))
    source.closed && throw(InvalidStateException("mapped array source is closed", :closed))
    format = source.format
    element = _array_element_type(Val(format.element_type))
    shape = reverse(Int.(format.shape))
    extent = payload_size(format)
    stride = sizeof(element) * first(shape)
    buffer = StreamBuffer()
    loan = _borrow_mapped_array!(source, buffer, sequence, extent)
    loan === nothing && return false
    ready = false
    local published
    try
        prepared = try
            address = pointer(PipeWireAO.bytes(loan.mapping))
            UInt(address) % Base.datatype_alignment(element) == 0 ||
                throw(ArgumentError("invalid mapped output alignment"))
            storage = unsafe_wrap(Array, Ptr{element}(address), shape; own=false)
            prepare!(storage)::Bool
        finally
            close(loan.mapping)
        end
        ready = prepared
    finally
        published = _finish_mapped_array!(source, buffer, loan.generation, ready,
            sequence, pts, extent, stride, prod(shape))
    end
    return published
end

public with_mapped_array_source, publish_mapped_array!, mapped_array_status
