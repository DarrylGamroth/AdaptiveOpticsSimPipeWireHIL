module PipeWireAORTCExt

import AdaptiveOpticsSimPipeWireHIL
using AdaptiveOpticsSimPipeWireHIL:
    Simulation, ExternalPupil, SimRunner, PipeWireArrayStreamOptions, PipeWireExchangeTiming,
    PipeWireFrameCommandTiming, PipeWireHILConfiguration, exchange_frame!,
    frame_acquisition_generation, frame_command_timing, free_running_status,
    prepare_pipewire_hil, reset_pipewire_hil!, step_free_running!,
    with_applied_command_stream, with_array_stream, with_array_streams, with_frame_stream
using AdaptiveOpticsSimPipeWireHIL.Simulation: ExternalPupilMode, ClockedOpticalMode
using AdaptiveOpticsSimPipeWireHIL.SimRunner: next_deadline
using AdaptiveOpticsSim.AlgorithmGraphs:
    AlgorithmGraphs, AlgorithmGraphDefinition, CapturedGraphExecution, FixedStepModelTimeDriver,
    PeriodicSchedule, StreamGraphExecution, adopt_hil_command!, graph_input,
    hil_boundary_status, hil_command_buffer, hil_frame_buffer, model_nanoseconds,
    model_time_sequence, next_model_timestamp, prepare_graph_calibration_boundary,
    reset_hil_boundary!, step_hil_frame!, step_hil_frame_at!
using AdaptiveOpticsSim: Backends
using AdaptiveOpticsSim.Optics: with_propagation_checkpoint
using PipeWireAO:
    PipeWireAO, FILTER_ASYNC, FILTER_INACTIVE, Filter, MetadataRequirement, NdArray,
    NdArrayFormat, PodBuffer, SPA, Stream, connect!, is_driving, node_id, set_active!,
    start!, stream_state, trigger_process!, update_properties!, with_thread_loop_lock
import Clocks
import PipeWireAORTC
using PipeWireAORTC: Common, SourceControl, InstrumentConfiguration, Placement

const Bootstrap = PipeWireAORTC.OwnerBootstrapRuntime
const Configuration = PipeWireAORTC.AOSOwner

compute_target(::Val{:cpu}, device) = Backends.HostComputeDevice()
compute_target(::Val{:cuda}, device) =
    Backends.AcceleratorComputeDevice(Backends.CUDABackend(), device)
compute_target(::Val{:amdgpu}, device) =
    Backends.AcceleratorComputeDevice(Backends.AMDGPUBackend(), device)

function target(options)
    device = compute_target(Val(options.backend), options.device)
    availability = Backends.compute_device_availability(device)
    Backends.compute_device_is_available(availability) || throw(
        ArgumentError(Backends.compute_device_unavailable_reason(availability)),
    )
    return device
end

load_backend(::Val{:cpu}) = nothing
load_backend(::Val{:cuda}) = Configuration.load_instrument(:CUDA)
load_backend(::Val{:amdgpu}) = Configuration.load_instrument(:AMDGPU)

struct WavefrontSensorMode end
struct PupilSourceMode end

function managed_mode(version)
    version == 3 && return WavefrontSensorMode()
    version == 4 && return ExternalPupilMode()
    version == 5 && return PupilSourceMode()
    version == 6 && return ClockedOpticalMode()
    throw(ArgumentError("unsupported managed HIL configuration version $version"))
end

prepare_input(::WavefrontSensorMode, config) =
    InstrumentConfiguration.read_simulator_preparation(config)
prepare_input(::Union{ExternalPupilMode,ClockedOpticalMode,PupilSourceMode}, config) = nothing

include("arguments.jl")
include("report.jl")
include("source_control.jl")
include("optical.jl")
include("metadata.jl")
include("phase_timing.jl")
include("exchange_timing.jl")
include("optical_observation.jl")
include("pupil_output.jl")
include("lockstep_timing.jl")
include("lockstep.jl")
include("pupil_source.jl")
include("placement.jl")

function validate_invocation(::PupilSourceMode, options)
    options.physical_offsets !== nothing && options.pupil_output_cpu !== nothing ||
        throw(ArgumentError("managed pupil source requires offset inputs and pupil output placement"))
    options.phase_timing_directory === nothing && options.optical_diagnostics_cpu === nothing ||
        throw(ArgumentError("managed pupil source has no camera exchange or image diagnostics"))
    return nothing
end

run_source!(::PupilSourceMode, options, config, ::Nothing) = PupilSource.run_source!(options)

function Simulation.managed_main(args::AbstractVector)
    invocation = arguments(args)
    Bootstrap.with_owner(Simulation.managed_main, invocation)
    return 0
end

function Simulation.managed_main(admitted::NamedTuple)
    admitted.owner_check()
    config = Configuration.configuration(admitted.config)
    selection = get(admitted, :idle_strategy_name, nothing)
    idle_strategy = selection === nothing ? SimRunner.strategy() : SimRunner.strategy(selection)
    options = merge(config, admitted, (; idle_strategy))
    mode = managed_mode(options.version)
    get(options, :acquisition, "lockstep") == "free-running" && !(mode isa WavefrontSensorMode) &&
        throw(ArgumentError("Free-running acquisition requires a graph-backed WFS configuration"))
    validate_invocation(mode, options)
    load_backend(Val(options.backend))
    options.owner_check()
    prepared = prepare_input(mode, config)
    load_proper(config, prepared)
    options.owner_check()
    Base.invokelatest(run_source!, mode, options, config, prepared)
    return nothing
end

function load_proper(config, prepared)
    needs_proper = if prepared === nothing
        Configuration.requires_proper(config)
    else
        any(prepared.document["nodes"]) do node
            node["type"] in (
                "proper_optical_train_f32",
                "proper_optical_train_f64",
                "compiled_optical_paths_f32",
                "compiled_optical_paths_f64",
            )
        end
    end
    needs_proper && Configuration.load_instrument(:Proper)
    return nothing
end

end
