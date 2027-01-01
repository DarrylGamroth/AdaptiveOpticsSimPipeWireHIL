# One exchange owner publishes one outcome per acquisition. The observer
# reads copies of committed ranges. No consumer can hold a frame or a slot.
const _FRAME_SLOTS = 16_384
const _FRAME_HEADER_WORDS = 1044
const _FRAME_WORDS = 5
const _FRAME_HISTORY = 64

mutable struct _FrameTrace
    latency::Union{Nothing,_LatencyMonitor}
    words::Vector{UInt64}
    cursor::UInt64
    # Acquisition, publication and receipt are all in host monotonic ns.
    # Free-running exposures may overlap. Lockstep uses only slot one.
    pending::Vector{NTuple{5,UInt64}}
    head::Int
    count::Int
end

_supports_frame_timing() = isdefined(PipeWireAO, :supports_node_timing) &&
    PipeWireAO.supports_node_timing()

function _open_frame_trace(configuration; monitor=false, detailed=true)
    name = configuration.frame_node_name
    0 < ncodeunits(name) < 128 || throw(ArgumentError("frame node name too long"))
    rate = configuration.rate
    period = max(1, div(1_000_000_000 * Int64(rate.denom), rate.num))
    latency = monitor ? _LatencyMonitor(name, period) : nothing
    words = detailed ? zeros(UInt64, _FRAME_HEADER_WORDS + _FRAME_WORDS * _FRAME_SLOTS) : UInt64[]
    if detailed
        words[1] = 1 # SPA_PROFILER_TIMING_WFS
        words[3] = period
        copyto!(reinterpret(UInt8, words), 33, codeunits(name), 1, ncodeunits(name))
    end
    return _FrameTrace(latency, words, 0, Vector{NTuple{5,UInt64}}(undef, _FRAME_HISTORY), 1, 0)
end

@inline function _publish_frame_outcome!(trace::_FrameTrace, record)
    latency = trace.latency
    isnothing(latency) || _record_latency!(latency, record)
    words = trace.words
    isempty(words) && return nothing
    paused = GC.@preserve words unsafe_load(pointer(words, 2), :monotonic)
    iszero(paused) || return nothing
    base = _FRAME_HEADER_WORDS + Int(trace.cursor % _FRAME_SLOTS) * _FRAME_WORDS
    @inbounds for i in 1:_FRAME_WORDS
        GC.@preserve words unsafe_store!(pointer(words, base + i), record[i], :release)
    end
    trace.cursor += UInt64(1)
    GC.@preserve words unsafe_store!(pointer(words, 4), trace.cursor, :release)
    return nothing
end

@inline function _finish_oldest!(trace::_FrameTrace)
    _publish_frame_outcome!(trace, trace.pending[trace.head])
    trace.head = mod1(trace.head + 1, _FRAME_HISTORY)
    trace.count -= 1
    return nothing
end

@inline function _acquired!(trace::_FrameTrace, generation, sequence, now)
    trace.count == _FRAME_HISTORY && _finish_oldest!(trace)
    slot = mod1(trace.head + trace.count, _FRAME_HISTORY)
    trace.pending[slot] = (generation, sequence, now, UInt64(0), UInt64(0))
    trace.count += 1
    return nothing
end

# The command callback publishes completion only after metadata, identity and
# payload validation. A named command completes at the last port's receipt.
function _finish_lockstep!(trace::_FrameTrace, states)
    trace.count == 0 && return nothing
    generation, sequence, acquired = trace.pending[trace.head]
    state = _frame_state(states)
    published = state.frame_published[] == sequence == state.timing_source_sequence[] ?
        state.timing_source_published_nanoseconds[] : UInt64(0)
    received = UInt64(0)
    for port in _command_states(states)
        if iszero(published) || port.timing_completed_sequence[] != sequence ||
                port.acquisition_generation != generation
            received = UInt64(0)
            break
        end
        received = max(received, port.timing_completed_command_received_nanoseconds[])
    end
    trace.pending[trace.head] = (generation, sequence, acquired, published, received)
    _finish_oldest!(trace)
    return nothing
end

# Free-running WFS and command callbacks are serialized by the loop lock.
# Capture the last publication before replacing the staged exposure. Preserve
# the original start even if a later exposure arrives before the command.
function _sync_publication!(trace::_FrameTrace, state)
    trace.count == 0 && return nothing
    slot = mod1(trace.head + trace.count - 1, _FRAME_HISTORY)
    frame = trace.pending[slot]
    if state.frame_published[] == frame[2] == state.timing_source_sequence[]
        trace.pending[slot] = Base.setindex(frame, state.timing_source_published_nanoseconds[], 4)
    end
    return nothing
end

function _finish_through!(trace::_FrameTrace, sequence, received)
    while trace.count > 0
        frame = trace.pending[trace.head]
        frame[2] > sequence && break
        if frame[2] == sequence
            trace.pending[trace.head] = Base.setindex(frame, received, 5)
        end
        _finish_oldest!(trace)
    end
    return nothing
end
