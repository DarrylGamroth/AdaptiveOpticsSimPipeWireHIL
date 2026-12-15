# The production clock and its command feedback keep advancing during a lab
# exposure. Only the camera sample comes from the independent calibration graph.
# The lockstep transport still publishes exactly one frame per adopted command.
mutable struct CalibrationSource{P,L}
    production::P
    lab::L
    selected::Bool
end

const Graphs = AlgorithmGraphs
Graphs.hil_frame_buffer(source::CalibrationSource) = hil_frame_buffer(source.production)
Graphs.hil_command_buffer(source::CalibrationSource) = hil_command_buffer(source.production)
Graphs.hil_boundary_status(source::CalibrationSource) = hil_boundary_status(source.production)
Graphs.adopt_hil_command!(source::CalibrationSource, sequence::UInt64) =
    adopt_hil_command!(source.production, sequence)

copy_commands!(dest::AbstractArray, values::AbstractArray) = copyto!(dest, values)
function copy_commands!(dest::NamedTuple, values::NamedTuple)
    for name in keys(dest)
        copyto!(dest[name], values[name])
    end
    return nothing
end

function Graphs.step_hil_frame_at!(source::CalibrationSource, driver)
    sample = step_hil_frame_at!(source.production, driver)
    if source.selected
        # A priming exposure leaves the lab boundary ready to adopt the
        # command which drove this exposure, including nonzero system flats.
        lab = source.lab
        copy_commands!(hil_command_buffer(lab), hil_command_buffer(source.production))
        adopt_hil_command!(lab, hil_boundary_status(lab).frame_sequence)
        step_hil_frame!(lab)
        copyto!(hil_frame_buffer(source.production), hil_frame_buffer(lab))
    end
    return sample
end

function Graphs.reset_hil_boundary!(source::CalibrationSource, driver)
    source.selected = false
    reset_hil_boundary!(source.lab)
    step_hil_frame!(source.lab)
    return reset_hil_boundary!(source.production, driver)
end

function prepare_conditions(config, science, free_running)
    if free_running || !config.applied_command_observation ||
            config.plant.graph == "calibration" || !haskey(science.declaration.graphs, "calibration")
        return science
    end
    execution = config.backend === :cpu ? StreamGraphExecution() : CapturedGraphExecution()
    system = InstrumentConfiguration.prepare_system(
        config.plant.definition; settings = config.plant.settings, calibration = true,
        target = target(config), execution,
    )
    AdaptiveOpticsSimPipeWireHIL.validate_hil_system(
        system; command_input = config.command_input, frame_output = config.frame_output,
        command_shape = Configuration.command_shapes(config.command_count),
        frame_shape = config.frame_shape,
    )
    round(UInt64, Float64(system.frame_period_s) * 1e9) == config.period_ns ||
        throw(ArgumentError("calibration cadence differs from production"))
    for node in system.definition.nodes
        validate_node_timing(node.config, config)
    end
    lab = system.boundary
    validate_command_buffers(hil_command_buffer(lab), config.command_count)
    zero_command_buffers!(hil_command_buffer(lab))
    step_hil_frame!(lab)
    axes(hil_frame_buffer(lab)) == axes(hil_frame_buffer(science.boundary)) &&
        eltype(hil_frame_buffer(lab)) == eltype(hil_frame_buffer(science.boundary)) ||
        throw(ArgumentError("calibration camera contract differs from production"))
    return merge(science, (;
        boundary = CalibrationSource(science.boundary, lab, false),
        calibration_definition = system.definition,
    ))
end

supports_lab_exposures(::Any) = false
supports_lab_exposures(::CalibrationSource) = true

lab_selected(::Any) = false
lab_selected(source::CalibrationSource) = source.selected
function select_conditions!(source::CalibrationSource, lab)
    source.selected = lab
    return Int32(0)
end
