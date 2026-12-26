# A sparse parameter source has its own control loop. The graph's existing
# driver consumes queued loans. No process callback fills or copies a payload.
# A Format change or removal invalidates outstanding loans, even if the new
# format has the same byte count. All negotiation state belongs to the loop.
mutable struct MappedFormat{F,L}
    declared::F
    schema::String
    layouts::L
    selected::Union{Nothing,F}
    generation::UInt64
    failure::Union{Nothing,Exception}
end

function MappedFormat(option, layouts)
    offered = isnothing(layouts) ? (option.format.layout,) : layouts
    offered isa Tuple && 1 <= length(offered) <= 2 && allunique(offered) &&
        all(l -> l === NdArray.ROW_MAJOR || l === NdArray.COLUMN_MAJOR, offered) ||
        throw(ArgumentError("expected distinct packed ndarray layouts"))
    return MappedFormat(option.format, option.schema, layouts, nothing, UInt64(0), nothing)
end

_offered(state) = isnothing(state.layouts) ? (state.declared.layout,) : state.layouts

function _mapped_offer(state)
    layouts = _offered(state)
    default = NdArrayFormat(state.declared.element_type, state.declared.shape;
        layout=first(layouts), rate=state.declared.rate)
    offer = NdArrayEnumFormat(default; layout_alternatives=Base.tail(layouts))
    return ndarray_format(offer; schema=state.schema)
end

function (state::MappedFormat)(_, id, parameter)
    id == SPA.PARAM_FORMAT || return nothing
    state.generation += 1
    state.selected = nothing
    isnothing(parameter) && return nothing
    try
        f = state.declared
        actual = NdArrayFormat(parameter; expected_rank=length(f.shape), require_fixed=true)
        actual.shape == f.shape && actual.element_type == f.element_type &&
            actual.layout in _offered(state) && (isnothing(f.rate) || f.rate == actual.rate) &&
            ndarray_schema(parameter) == state.schema ||
            throw(ArgumentError("negotiated mapped array differs from the offer"))
        state.selected = actual
    catch error
        state.failure = error
    end
    return nothing
end

mutable struct MappedArraySource{L,C,S,F}
    loop::L
    core::C
    stream::S
    negotiation::F
    preparing::Bool
    sequence::UInt64
    published::Int
    returned::Int
    revoked::Int
    unavailable::Int
    closed::Bool
end

"""
    with_mapped_array_source(f, option::PipeWireArrayStreamOptions; remote, layouts=nothing)

Open one non-driving, header-only output on a dedicated loop. Call `f(source)`
and close the source on return or failure. Use an explicit remote and an
existing graph driver. Serialize publication and teardown from the caller.
The source has no private array slot. Its negotiated pool owns the storage.

By default offer only the declared layout. Pass a tuple such as
`layouts=(NdArray.COLUMN_MAJOR, NdArray.ROW_MAJOR)` to offer those exact
formats in preference order. The consumer must accept one. With explicit
layouts the fill callback receives the selected format as its second argument.
"""
function with_mapped_array_source(f, option::PipeWireArrayStreamOptions; remote, layouts=nothing)
    name = _nonempty_string(remote, "array.remote")
    isempty(option.metadata) || throw(ArgumentError("mapped outputs support Header only"))
    state = MappedFormat(option, layouts)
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
        stream = Stream(core, option.node_name; properties, on_param_changed=state,
            on_buffer_removed=(_, _) -> (state.generation += 1; nothing))
        params = (_mapped_offer(state),
            Pod(buffers_param(size=payload_size(option.format), buffers=option.buffers,
                blocks=1, data_types=1 << Int(SPA.DATA_MEM_FD),
                metadata_types=1 << Int(SPA.META_HEADER))),
            Pod(header_metadata_param()))
        connect!(stream, :output;
            flags=STREAM_DONT_RECONNECT | STREAM_NO_CONVERT, params)
        source = MappedArraySource(loop, core, stream, state, false,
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

Read the link state, selected layout (or `nothing`), last queued sequence and
loan counters under the source loop lock. Publication counts queue operations,
independent of graph adoption.
"""
function mapped_array_status(source::MappedArraySource)
    source.closed && throw(InvalidStateException("mapped array source is closed", :closed))
    return with_thread_loop_lock(source.loop) do _
        state = source.negotiation
        isnothing(state.failure) || throw(state.failure)
        layout = isnothing(state.selected) ? nothing : state.selected.layout
        streaming = !isnothing(layout) &&
            stream_state(source.stream) == PipeWireAO.LibPipeWire.PW_STREAM_STATE_STREAMING
        (; streaming, layout, source.sequence, source.published, source.returned, source.revoked,
            source.unavailable)
    end
end

# A separate mapping keeps the loan address valid outside the loop lock. The
# native stream can revoke its own buffer while the caller is writing.
function _borrow_mapped_array!(source, buffer, sequence, extent)
    return with_thread_loop_lock(source.loop) do _
        source.preparing && throw(InvalidStateException("mapped array already in progress", :busy))
        sequence > source.sequence || throw(ArgumentError("stale mapped array sequence"))
        state = source.negotiation
        isnothing(state.failure) || throw(state.failure)
        if isnothing(state.selected) || !dequeue_buffer!(buffer, source.stream)
            source.unavailable += 1
            return nothing
        end
        try
            data = buffer_data(buffer)
            data_type(data) == SPA.DATA_MEM_FD || throw(ArgumentError("expected MemFd output, got $(data_type(data))"))
            capacity(data) >= extent || throw(ArgumentError("mapped output is too short"))
            mapping = map_data(data; writable=true)
            source.preparing = true
            return (; mapping, state.generation, format=state.selected)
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
        if source.negotiation.generation != generation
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
    copy_mapped_array!(storage, format, array) -> true

Fill a mapped loan from a dense Julia array in logical axis order. Pass
the storage and format together from the fill callback. Conversion writes
directly into the loan. Element type and logical shape must match exactly.
"""
function copy_mapped_array!(storage::Array, format::NdArrayFormat, array::Array)
    eltype(array) === eltype(storage) === _array_element_type(Val(format.element_type)) ||
        throw(ArgumentError("mapped element type mismatch"))
    size(array) == format.shape || throw(DimensionMismatch("mapped logical shape mismatch"))
    size(storage) == _mapped_shape(format) || throw(DimensionMismatch("mapped storage shape mismatch"))
    if format.layout == NdArray.COLUMN_MAJOR || ndims(array) == 1
        copyto!(storage, array)
    else
        permutedims!(storage, array, reverse(ntuple(identity, ndims(array))))
    end
    return true
end

function _mapped_shape(format)
    shape = Int.(format.shape)
    return format.layout == NdArray.ROW_MAJOR ? reverse(shape) : shape
end

"""
    publish_mapped_array!(prepare!, source; sequence::UInt64, pts::Int64=0) -> Bool

Borrow an inactive shared MemFd output and call `prepare!(storage)` outside
the source loop lock. With explicit layouts call `prepare!(storage, format)`.
Storage has logical axes for column-major and reversed axes for row-major.
Write the entire array and return `true` to
queue it. Never retain the view. Return `false` to cancel. On failure the
loan is returned and the error propagates. No available loan or a revoked
pool also returns `false`. Only a successful queue advances the positive
sequence. The stream header timestamp is in nanoseconds.
"""
function publish_mapped_array!(prepare!, source::MappedArraySource;
        sequence::UInt64, pts::Int64=Int64(0))
    source.closed && throw(InvalidStateException("mapped array source is closed", :closed))
    extent = payload_size(source.negotiation.declared)
    buffer = StreamBuffer()
    loan = _borrow_mapped_array!(source, buffer, sequence, extent)
    loan === nothing && return false
    stride = count = 0
    ready = false
    local published
    try
        prepared = try
            format = loan.format
            element = _array_element_type(Val(format.element_type))
            shape = _mapped_shape(format)
            stride = _frame_chunk_stride(format)
            count = prod(shape)
            address = pointer(PipeWireAO.bytes(loan.mapping))
            UInt(address) % Base.datatype_alignment(element) == 0 ||
                throw(ArgumentError("invalid mapped output alignment"))
            storage = unsafe_wrap(Array, Ptr{element}(address), shape; own=false)
            if isnothing(source.negotiation.layouts)
                prepare!(storage)::Bool
            else
                prepare!(storage, format)::Bool
            end
        finally
            close(loan.mapping)
        end
        ready = prepared
    finally
        published = _finish_mapped_array!(source, buffer, loan.generation, ready,
            sequence, pts, extent, stride, count)
    end
    return published
end

public with_mapped_array_source, publish_mapped_array!, mapped_array_status, copy_mapped_array!
