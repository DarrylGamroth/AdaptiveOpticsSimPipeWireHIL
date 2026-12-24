# AdaptiveOpticsSimPipeWireHIL.jl

[![CI](https://github.com/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL/branch/main/graph/badge.svg)](https://app.codecov.io/gh/DarrylGamroth/AdaptiveOpticsSimPipeWireHIL)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Run an AdaptiveOpticsSim instrument simulation against a real-time controller
over PipeWireAO. The instrument supplies the optical graph, wavefront-sensor
(WFS) frames, and correction-command schemas. AdaptiveOpticsSim owns the
numerical model and model time. The controller owns session admission and
PipeWire links.

## Detector range

The raw UInt16 frame stream publishes the PipeWire node property
`pipewireao.detector.max-adu` as an inclusive decimal maximum. A 12-bit
camera publishes `4095` for 0–4095 ADU. The value comes from the ADC bit
depth of the CMOS, EMCCD, InGaAs or HgCdTe avalanche detector feeding
the selected frame output. Each optical sensor reports its own range.
It describes digital clipping only. The property is absent for unknown
bit depths, transformed frames, or a stream that can switch between
science and calibration cameras with different limits.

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

### Optical diagnostics during lockstep acquisition

When enabled, the simulator sends a matched pupil and optional atmosphere
snapshot through a private PipeWireAO copy queue. Each entry carries the
source sequence and PTS. Reset closes this graph and creates an empty one
for the new acquisition generation. The private graph requires
`libpipewire-module-queue` in the simulator's PipeWireAO installation.

The queue can hold four snapshots while the worker owns a fifth. At the
20 Hz admission limit, four queued samples span four 50 ms sampling periods.
At 480 × 480, the four pairs of Float32 planes occupy about 7 MiB, excluding
transport pools and the worker's copy. The worker publishes paired RMS
measurements in order and skips older focal and residual images while
catching up. The linked RMS source finishes each pending handoff before
the worker stages another measurement.

The simulator does not wait for optical processing or a viewer. The existing
50 ms admission interval and single in-flight snapshot transfer still apply.
If processing falls further behind, the queue replaces its oldest waiting
snapshot. A late or disconnected viewer can also miss samples downstream.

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

A lockstep owner can give `exchange_frame!` an absolute `time_ns()` deadline.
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
