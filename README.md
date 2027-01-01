# AdaptiveOpticsSimPipeWireHIL.jl

[![CI](https://github.com/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/branch/main/graph/badge.svg)](https://app.codecov.io/gh/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Run an AdaptiveOpticsSim instrument simulation against a real-time controller
over PipeWireAO. The instrument supplies the optical graph, wavefront-sensor
(WFS) frames, and correction-command schemas. AdaptiveOpticsSim owns the
numerical model and model time. The controller owns session admission and
PipeWire links.

## Install in an instrument simulator

Use Julia 1.13 or later and a C compiler. Activate the instrument simulator's
Julia project, then add the package from the registry.

```julia
using Pkg
Pkg.Registry.add(url="https://github.com/DarrylGamroth/PackageRegistry.git")
Pkg.add(name="AdaptiveOpticsSimPipeWireHIL", version=v"0.6.3")
Pkg.build("AdaptiveOpticsSimPipeWireHIL")
```

Keep the resolved `Manifest.toml` with the simulator environment so the
launcher uses the tested commit.

Managed simulations support PipeWireAORTC 0.9 and 0.10. A plant can extend
`AdaptiveOpticsSimPipeWireHIL.command_metadata(boundary, schema)` to declare
additional metadata before a command port connects. The exchange owner can
retrieve the original plant with `AdaptiveOpticsSimPipeWireHIL.hil_boundary(prepared)`.

## Publishing a large calibration

Use `AdaptiveOpticsSimPipeWireHIL.with_mapped_array_source(option; remote)`
with a do-block for an occasional header-only parameter output on a graph
with an existing driver. After linking, check `mapped_array_status(source)`.
The qualified `publish_mapped_array!(source; sequence, pts)` do-block gets
one writable shared MemFd loan. For a logical matrix with shape `(m, n)`,
write element `(i, j)` to `storage[j, i]` to produce row-major wire order.

To let a receiver choose either order, pass an explicit tuple of layouts.
PipeWire negotiates a single fixed layout for the stream. The source
keeps the element type, logical shape, schema and declared rate fixed.
The first layout is preferred. The two-argument callback receives the
actual format of that loan, including on a square matrix.

```julia
import AdaptiveOpticsSimPipeWireHIL as HIL
using PipeWireAO

layouts = (NdArray.COLUMN_MAJOR, NdArray.ROW_MAJOR)
HIL.with_mapped_array_source(option; remote, layouts) do source
    # The session owner links the source and waits for streaming.
    HIL.publish_mapped_array!(source; sequence=UInt64(1)) do storage, format
        HIL.copy_mapped_array!(storage, format, coefficients)
    end
end
```

With column-major storage the helper copies a dense Julia array directly.
For row-major it permutes axes into the shared loan. A producer computing
directly into the loan can fill it in the selected order itself.
Read `mapped_array_status(source).layout` to observe the negotiated
layout. A missing format makes the loan unavailable. A new format or pool
revocation invalidates any outstanding fill. Omitting `layouts` preserves
the single-argument callback.

Fill the whole buffer and return `true` to queue it. The view expires when
the block exits. Returning `false` cancels publication. A missing loan or
pool revocation also returns `false` without advancing the sequence. Wait
for receiver acknowledgement before issuing the next calibration. Queue
success alone cannot establish graph adoption.

## Run a simulation

- **Lockstep.** The simulator publishes one WFS frame, collects all matching
  correction commands, and applies them before the next frame.
- **Free-running.** The simulator steps on its own clock and adopts the newest
  complete correction at a model boundary.
- **Optical sources.** External-pupil and clocked optical execution publish
  completed camera exposures independently. A pupil-source process publishes
  the simulated pupil for an external optical model.

For an RTC-managed simulation, use the launcher from the instrument's Julia
environment with `PipeWireAORTC` and `ThreadPinning` installed. The instrument's
sealed configuration supplies the graph, wire contracts, and process settings.
The RTC invokes the launcher with the configuration path, PipeWire remote,
and bootstrap and control node names.

```julia
include(joinpath(dirname(Base.find_package("AdaptiveOpticsSimPipeWireHIL")), "managed.jl"))
```

For a standalone simulation, load and prepare an exported simulation bundle
with `Simulation.load` and `Simulation.prepare`. Pass the prepared simulation
to `Simulation.run!` and supply a callback to link the PipeWire endpoints and
control execution. For a frame/command bundle, select `acquisition=:free_running`
when preparing to hold the latest complete command. Pass `frames` and, when
needed, `pacing_period_ns` to limit the run and set its wall cadence.
Optical startup prepares the model and buffers. The first
live inputs produce the first camera exposures.

### Deliver a lockstep exposure in row blocks

The low-level borrowed UInt16 boundary accepts
`prepare_pipewire_hil(boundary, configuration; row_blocks=N)`.
Keep the configuration rate at exposures per second. Supply one
block as the frame buffer, with dimensions (rows, columns). The source
negotiates N times the base rate. The command rate stays unchanged.

Implement `AdaptiveOpticsSimPipeWireHIL.write_hil_row_block!(boundary,
driver, destination, offset, terminal)`. Fill the borrowed (columns, rows)
destination, return the same positive UInt64 sequence for all N calls
and advance model time once. Offset counts rows in release order,
starting at zero. The source supplies one acquisition identity, exposure
record and reference timestamp. Each block has its own publication time.
Only the last carries the terminal marker.

Connect a FIFO row-block consumer that publishes once on completion.
The exchange owner triggers one native cycle per release. Command timing
starts at the last publication. If publication fails partway through an
exposure, close the exchange before reusing its storage. This interface
does not pace a detector or enable multiple outstanding exposures.
The default `row_blocks=1` keeps the existing whole-frame boundary.

### Monitor WFS acquisition through command receipt

With matching PipeWireAO.jl and native libraries, `prepare_pipewire_hil`
records each matched WFS duration in a fixed-range HdrHistogram by default.
Pass `profile=false` to turn off both recording and detailed frame tracing.
Explicit `profile=true` requires the latency snapshot API. The exchange
owner records into an interval recorder. Every 200 ms a Julia task merges
completed HDR intervals into generation totals and rolling 10 s and 60 s
histograms. It retains occupied HDR buckets for subtraction and expires
whole intervals by monotonic end time, including while idle. A window edge
can include an extra interval. Delays in the task can widen that interval.
Percentiles retain three significant digits and the maximum is exact.
The reader also publishes up to eight recent, disjoint HDR intervals in the
same latency buffer. The viewer can group occupied buckets into linear
latency bins. A batch has room for 2,048 words of interval data. Older
intervals drop first and a single oversized interval carries only counters.
An older SDK still receives the rolling or cumulative summaries it supports,
with logarithmic display bins.

Leave the main thread available for Julia timers. Run a busy
exchange loop on a worker, e.g. with `julia -t4,1` and
`fetch(Threads.@spawn :default run_simulation())`. If the main thread
doesn't yield, recording continues but live updates may stall.
When preparing the exchange on a default worker with an interactive pool,
the histogram reader runs on that pool. For a pinned deployment with
`-t4,1`, place the single interactive thread on a background CPU separate
from the exchange owner. The reader shares that thread with Julia timers.
The launcher controls CPU affinity. Starting the process under a single-CPU
mask can leave both threads on the same CPU.

The PipeWire main loop forwards snapshots to the core's profiler while
subscribed. Open **Workspace → Profiling → Latency heatmap** in the GUI and choose
**Latency only** in Settings. In the TUI, press **O** on the Graph page.
The bridge uses the same subscription. No trace directory, separate port
or name matching is required.

The `timing_clock` keyword accepts a `Clocks.AbstractNanoClock`. The
default `Clocks.SystemNanoClock()` supplies host monotonic nanoseconds for
acquisition, Header PTS and every command port. A test can pass one
`Clocks.CachedNanoClock(100)` and advance it at each event. Use positive
ticks in the same time domain across all ports. An unchanged cached value
can hide the entire interval. Timeout checks use the live system clock.

Pass `trace_frames=true` or set `PIPEWIREAO_TRACE_FRAMES=1` before
preparing the exchange to also retain detailed outcomes in a 16,384-entry
ring. If unset, frame tracing follows `PIPEWIREAO_TRACE_STAGES=1`. This
allows a controller and simulator to enable detail together or separately.
The default monitor allocates no trace ring. A slow viewer can miss
trace events without losing counts from the cumulative histogram.

The start is software availability of the WFS data, after the simulator
fills the frame or first row block. The intermediate timestamp is the
terminal buffer publication stamp, accepted only after successful queueing.
The end is receipt of the last validated command port for that acquisition.
All three use host monotonic time. These endpoints exclude detector
exposure and physical mirror response. A missing command has no latency
sample. Lockstep closes the record at exchange exit. Free-running mode
tracks up to 64 outstanding acquisitions, closing older ones on a newer
complete command or eviction. Totals end at the last collection step.
Reset and close cancel unresolved exposures without marking them missing.
The live display can lag by a refresh interval at shutdown.

### Lab exposures in a running session

A managed lockstep plant with applied-command observation and a declared
`calibration` graph prepares both boundaries at startup. It advertises
`pipewireao.source-conditions.version` to the RTC. Source selection takes
effect between complete exchanges. The reply reports the last completed
exposure on the previous source.

During lab acquisition the calibration graph receives the same applied
commands as the production graph. Only its detector image goes to the
existing camera stream. Production time continues to advance. Production
pupil and optical diagnostics pause until the RTC restores production.
Reset selects production. This mode adds a second optical computation
during lab exposures and holds both models in memory.

### Continue a lockstep exchange after a missed command deadline

A lockstep owner can give `exchange_frame!` an absolute deadline in the
`Clocks.SystemNanoClock()` domain.
If it returns `nothing` after publishing a frame, the owner can discard the
pending response in its scientific boundary and retire that frame in the
transport. The next exchange uses the previous active command set.

```julia
using AdaptiveOpticsSim: AlgorithmGraphs
using AdaptiveOpticsSimPipeWireHIL: exchange_frame!, retire_expired_frame!

function exchange_with_hold!(discard_response!, prepared, boundary, deadline_ns::UInt64)
    sequence = exchange_frame!(prepared; command_deadline_ns=deadline_ns)
    if sequence === nothing
        status = AlgorithmGraphs.hil_boundary_status(boundary)
        if status.command_response_required
            discard_response!(boundary, status.frame_sequence)
            retire_expired_frame!(prepared, status.frame_sequence)
        end
    end
    return sequence
end
```

Use `AlgorithmGraphs.discard_hil_command!` for a prepared graph boundary if
the installed AdaptiveOpticsSim version provides it. A custom boundary
supplies its own operation to discard the response and retain the active
command. The same owner serializes the exchange, discard, and retirement.
If discard or retirement throws, close the endpoints. The transport can
recycle valid late replies to the latest 64 retired exposures in that
acquisition generation.

## Tests

For offline qualification of a managed CPU optical configuration, run the
synthetic exposures on a fresh execution before opening PipeWire streams.
The warmup exercises the detector and chopping paths and resets the model.

```julia
using PipeWireAORTC, ThreadPinning
using AdaptiveOpticsSimPipeWireHIL: ExternalPupil, Simulation
ExternalPupil.warmup!(Simulation.prepare_optical_startup("simulation.conf"))
```

From the package checkout on Linux, add the registry above and run
`Pkg.instantiate(); Pkg.build("AdaptiveOpticsSimPipeWireHIL"); Pkg.test(coverage=true)`
with Julia started using `--project --threads=1,1`. The suite runs Aqua and
exercises synthetic instrument graphs on isolated PipeWire cores.
The [CI workflow](.github/workflows/ci.yml) contains the full setup.
