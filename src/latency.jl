# The exchange owner is the only writer. The interval reader runs outside
# PipeWire callbacks and never waits for an observer.
import HdrHistogram as HDR

const _LATENCY_LIMIT = Int64(10_000_000_000)
const _LATENCY_BINS = 266
const _LATENCY_WORDS = 32 + _LATENCY_BINS
const _WINDOW_WORDS = 9 + _LATENCY_BINS
const _EXTENDED_LATENCY_WORDS = _LATENCY_WORDS + 2 * _WINDOW_WORDS

# The reader may publish faster than an observer paints. Send overlapping
# batches of sparse HDR intervals, bounded by the SPA profile buffer.
const _HDR_LENGTH = _EXTENDED_LATENCY_WORDS + 1
const _HDR_WORDS = _HDR_LENGTH + 2048
const _HDR_HEADER = 7
const _HDR_HISTORY = 8

_supports_latency() = isdefined(PipeWireAO, :supports_latency_monitor) &&
    PipeWireAO.supports_latency_monitor()

mutable struct _LatencyGeneration
    const recorder::HDR.Recorder{HDR.AtomicHistogram{Int64}}
    const generation::UInt64
    @atomic revision::UInt64
    @atomic sequence::UInt64
    @atomic acquired::UInt64
    @atomic receipt::UInt64
    @atomic received::UInt64
    @atomic late::UInt64
    @atomic missing::UInt64
    @atomic overflow::UInt64
    @atomic peak::UInt64
end

function _LatencyGeneration(generation)
    recorder = HDR.Recorder(1, _LATENCY_LIMIT, 3)
    return _LatencyGeneration(recorder, generation, 0, 0, 0, 0, 0, 0, 0, 0, 0)
end

mutable struct _LatencyMonitor
    const words::Vector{UInt64}
    @atomic current::_LatencyGeneration
    timer::Union{Nothing,Timer}
    worker::Union{Nothing,Task}
end

function _LatencyMonitor(name, period)
    words = zeros(UInt64, _HDR_WORDS)
    words[1] = 4 # SPA_PROFILER_TIMING_LATENCY
    words[3] = period
    copyto!(reinterpret(UInt8, words), 33, codeunits(name), 1, ncodeunits(name))
    return _LatencyMonitor(words, _LatencyGeneration(1), nothing, nothing)
end

@inline function _record_latency!(monitor, record)
    generation, sequence, acquired, published, receipt = record
    state = @atomic :acquire monitor.current
    generation == state.generation || return nothing
    revision = @atomic :monotonic state.revision
    @atomic :release state.revision = revision + UInt64(1)
    if acquired == 0 || published < acquired || receipt < published
        receipt = UInt64(0)
        @atomic :release state.missing = (@atomic :monotonic state.missing) + UInt64(1)
    else
        ns = receipt - acquired
        if ns <= _LATENCY_LIMIT
            HDR.record_value!(state.recorder, Int64(ns))
            @atomic :release state.peak = max(ns, @atomic :monotonic state.peak)
        else
            @atomic :release state.overflow = (@atomic :monotonic state.overflow) + UInt64(1)
        end
        @atomic :release state.received = (@atomic :monotonic state.received) + UInt64(1)
        if ns > monitor.words[3]
            @atomic :release state.late = (@atomic :monotonic state.late) + UInt64(1)
        end
    end
    @atomic :release state.sequence = sequence
    @atomic :release state.acquired = acquired
    @atomic :release state.receipt = receipt
    @atomic :release state.revision = revision + UInt64(2)
    return nothing
end

# Older SDKs accept rolling or cumulative snapshots only. The vector is
# private until attachment succeeds.
function _attach_latency!(stream, monitor)
    for n in (_HDR_WORDS, _EXTENDED_LATENCY_WORDS, _LATENCY_WORDS)
        resize!(monitor.words, n)
        try
            return PipeWireAO.set_latency_buffer!(stream, monitor.words)
        catch err
            err isa SystemError && err.errnum == Base.Libc.EINVAL &&
                n != _LATENCY_WORDS || rethrow()
        end
    end
end

const _INTERVAL_NS = 200_000_000
const _WINDOW_NS = (10_000_000_000, 60_000_000_000)
_latency_histogram() = HDR.Histogram(1, _LATENCY_LIMIT, 3)

# Retain only occupied HDR buckets for expiry, with no rebinning. Holding
# 300 dense ten-second-range histograms would cost about 60 MiB per source.
mutable struct _LatencyInterval
    stop::Int64
    counts::NTuple{4,UInt64}
    peak::UInt64
    short::Bool
    const buckets::Dict{Int64,Int64}
end

const _NO_OUTCOMES = (UInt64(0), UInt64(0), UInt64(0), UInt64(0))
_LatencyInterval() = _LatencyInterval(0, _NO_OUTCOMES, 0, false, Dict{Int64,Int64}())

mutable struct _LatencyWindows
    start::Int64
    previous::NTuple{4,UInt64}
    const slots::Vector{_LatencyInterval}
    const histograms::NTuple{2,HDR.Histogram{Int64}}
    const expired::HDR.Histogram{Int64}
    const pending::HDR.Histogram{Int64}
    peak::UInt64
    last_stop::Int64
    const sparse::Vector{UInt64}
end

function _LatencyWindows()
    slots = [_LatencyInterval() for _ in 1:(last(_WINDOW_NS) ÷ _INTERVAL_NS + 1)]
    return _LatencyWindows(0, _NO_OUTCOMES, slots, ntuple(_ -> _latency_histogram(), 2),
        _latency_histogram(), _latency_histogram(), 0, 0, UInt64[])
end

function _expire_intervals!(windows, now)
    changed = false
    for slot in windows.slots
        slot.stop == 0 && continue
        age = now - slot.stop
        age < first(_WINDOW_NS) && continue
        !slot.short && age < last(_WINDOW_NS) && continue
        HDR.reset!(windows.expired)
        for (value, count) in slot.buckets
            HDR.record_value!(windows.expired, value, count)
        end
        if slot.short
            HDR.subtract!(windows.histograms[1], windows.expired)
            slot.short = false
        end
        if age >= last(_WINDOW_NS)
            HDR.subtract!(windows.histograms[2], windows.expired)
            slot.stop = 0
            slot.counts = _NO_OUTCOMES
            slot.peak = 0
            empty!(slot.buckets)
        end
        changed = true
    end
    return changed
end

function _write_interval!(snapshot, windows, now, counts)
    # Publish whole HDR buckets. Zero pairs with a nonzero timed count
    # signals an interval too large for the bounded transport.
    n = length(windows.sparse) ÷ 2
    words = _HDR_HEADER + 2 * n
    used = Int(snapshot[_HDR_LENGTH])
    first_word = _HDR_LENGTH + 1
    stop = _HDR_LENGTH
    for _ in 2:_HDR_HISTORY
        stop >= used && break
        next = stop + _HDR_HEADER + 2 * Int(snapshot[stop + _HDR_HEADER])
        next + words > _HDR_WORDS && break
        stop = next
    end
    copyto!(snapshot, first_word + words, snapshot, first_word, stop - _HDR_LENGTH)
    snapshot[_HDR_LENGTH] = stop + words
    received, late, missing, overflow = counts
    start = iszero(windows.last_stop) ? min(Int64(snapshot[23]), now - 1) : windows.last_stop
    windows.last_stop = now
    snapshot[first_word] = max(0, start)
    snapshot[first_word + 1] = now
    snapshot[first_word + 2] = received - overflow
    snapshot[first_word + 3] = late
    snapshot[first_word + 4] = missing
    snapshot[first_word + 5] = overflow
    snapshot[first_word + 6] = n
    copyto!(snapshot, first_word + _HDR_HEADER, windows.sparse, 1, 2 * n)
end

function _commit_interval!(windows, now, snapshot)
    if iszero(windows.start)
        windows.start = min(now, Int64(snapshot[23]))
    end
    # Coalesce timer callbacks in the same tick. Expiry uses actual monotonic
    # elapsed time, including skipped callbacks and idle periods.
    slot = windows.slots[mod(now ÷ _INTERVAL_NS, length(windows.slots)) + 1]
    slot.stop = now
    slot.short = true
    counts = ntuple(i -> snapshot[24 + i], 4)
    delta = counts .- windows.previous
    publish = length(snapshot) == _HDR_WORDS
    empty!(windows.sparse)
    slot.counts = slot.counts .+ delta
    windows.previous = counts
    slot.peak = max(slot.peak, windows.peak)
    for bucket in HDR.RecordedValuesIterator(windows.pending)
        value = min(bucket.value_iterated_to, _LATENCY_LIMIT)
        slot.buckets[value] = get(slot.buckets, value, 0) + bucket.count_at_value_iterated_to
        if publish
            if length(windows.sparse) + 2 + _HDR_HEADER <= _HDR_WORDS - _HDR_LENGTH
                push!(windows.sparse, HDR.lowest_equivalent_value(windows.pending, value),
                    bucket.count_at_value_iterated_to)
            else
                empty!(windows.sparse)
                publish = false
            end
        end
    end
    if length(snapshot) == _HDR_WORDS
        _write_interval!(snapshot, windows, now, delta)
    end
    for histogram in windows.histograms
        HDR.add!(histogram, windows.pending)
    end
    HDR.reset!(windows.pending)
    windows.peak = 0
end

function _write_distribution!(snapshot, offset, histogram, peak)
    for (i, p) in enumerate((50.0, 99.0, 99.9))
        snapshot[offset + i] = min(peak, HDR.value_at_percentile(histogram, p))
    end
    snapshot[offset + 4] = peak
    first_bin = offset + 5
    fill!(view(snapshot, first_bin:(first_bin + _LATENCY_BINS - 1)), 0)
    for bucket in HDR.RecordedValuesIterator(histogram)
        ns = clamp(bucket.value_iterated_to, 1, _LATENCY_LIMIT)
        bin = floor(Int, 8 * log2(ns))
        snapshot[first_bin + bin] += UInt64(bucket.count_at_value_iterated_to)
    end
end

function _write_windows!(snapshot, windows, now)
    for (i, histogram) in pairs(windows.histograms)
        counts = _NO_OUTCOMES
        peak = UInt64(0)
        for slot in windows.slots
            (slot.stop == 0 || (i == 1 && !slot.short)) && continue
            counts = counts .+ slot.counts
            peak = max(peak, slot.peak)
        end
        offset = _LATENCY_WORDS + (i - 1) * _WINDOW_WORDS
        snapshot[offset + 1] = min(_WINDOW_NS[i], now - windows.start)
        for j in eachindex(counts)
            snapshot[offset + 1 + j] = counts[j]
        end
        _write_distribution!(snapshot, offset + 5, histogram, peak)
    end
end

mutable struct _LatencyReader
    state::_LatencyGeneration
    interval::HDR.AtomicHistogram{Int64}
    total::HDR.Histogram{Int64}
    snapshot::Vector{UInt64}
    revision::UInt64
    windows::Union{Nothing,_LatencyWindows}
end

function _LatencyReader(monitor)
    windows = length(monitor.words) == _LATENCY_WORDS ? nothing : _LatencyWindows()
    return _LatencyReader((@atomic monitor.current), HDR.AtomicHistogram(1, _LATENCY_LIMIT, 3),
        _latency_histogram(), zeros(UInt64, length(monitor.words)), 0, windows)
end

function _refresh_latency!(reader, monitor, clock=Clocks.SystemNanoClock())
    state = @atomic :acquire monitor.current
    words = monitor.words
    if reader.state !== state
        GC.@preserve words begin
            version = unsafe_load(pointer(words, 2), :acquire)
            unsafe_store!(pointer(words, 2), version | UInt64(1), :release)
        end
        HDR.reset!(reader.total)
        isnothing(reader.windows) || (reader.windows = _LatencyWindows())
        fill!(reader.snapshot, 0)
        reader.state = state
        reader.revision = 0
    end
    revision = @atomic :acquire state.revision
    isodd(revision) && return false
    snapshot = reader.snapshot
    windows = reader.windows
    now = Clocks.time_nanos(clock)::Int64
    if revision != reader.revision
        reader.interval = HDR.interval_histogram(state.recorder, reader.interval)
        snapshot[21] = state.generation
        snapshot[22] = @atomic :acquire state.sequence
        snapshot[23] = @atomic :acquire state.acquired
        snapshot[24] = @atomic :acquire state.receipt
        snapshot[25] = @atomic :acquire state.received
        snapshot[26] = @atomic :acquire state.late
        snapshot[27] = @atomic :acquire state.missing
        snapshot[28] = @atomic :acquire state.overflow
        peak = @atomic :acquire state.peak
        consistent = revision == (@atomic :acquire state.revision)
        # Preserve swapped counts across a concurrent completion. Commit
        # outcome counters only when the histogram and metadata agree.
        HDR.add!(reader.total, reader.interval)
        if !isnothing(windows)
            HDR.add!(windows.pending, reader.interval)
            windows.peak = max(windows.peak, UInt64(HDR.max_value(reader.interval)))
        end
        consistent || return false
        HDR.total_count(reader.total) == snapshot[25] - snapshot[28] || return false
        _write_distribution!(snapshot, 28, reader.total, peak)
        if !isnothing(windows)
            _expire_intervals!(windows, now)
            _commit_interval!(windows, now, snapshot)
        end
    elseif isnothing(windows) || !_expire_intervals!(windows, now)
        return false
    end
    isnothing(windows) || _write_windows!(snapshot, windows, now)
    GC.@preserve words begin
        version = unsafe_load(pointer(words, 2), :acquire) & ~UInt64(1)
        unsafe_store!(pointer(words, 2), version + UInt64(1), :release)
        used = length(words) == _HDR_WORDS ? Int(snapshot[_HDR_LENGTH]) : length(words)
        for i in 21:used
            unsafe_store!(pointer(words, i), snapshot[i], :release)
        end
        unsafe_store!(pointer(words, 2), version + UInt64(2), :release)
    end
    reader.revision = revision
    return true
end

function _start_latency!(monitor, clock=Clocks.SystemNanoClock())
    reader = _LatencyReader(monitor)
    timer = Timer(0.2; interval=0.2)
    monitor.timer = timer
    pool = Threads.threadpool() != :interactive && Threads.nthreads(:interactive) > 0 ?
        :interactive : :default
    monitor.worker = errormonitor(Threads.@spawn pool begin
        while isopen(timer)
            try
                wait(timer)
            catch e
                e isa EOFError && !isopen(timer) && break
                rethrow()
            end
            _refresh_latency!(reader, monitor, clock)
        end
    end)
    return nothing
end

function _stop_latency!(monitor)
    isnothing(monitor.timer) || close(monitor.timer)
    isnothing(monitor.worker) || wait(monitor.worker)
    return nothing
end
