validate_node_timing(config, options) = nothing
function validate_node_timing(
    config::AlgorithmGraphs.SecondOrderResponseNodeConfig, options
)
    round(UInt64, config.sample_period_s * 1e9) == options.period_ns ||
        throw(ArgumentError("response sample period differs from configured cadence"))
    return nothing
end
function validate_node_timing(
    config::AlgorithmGraphs.MultiLayerAtmosphereOPDNodeConfig, options
)
    round(UInt64, Float64(config.atmosphere_step) * 1e9) == options.period_ns ||
        throw(ArgumentError("atmosphere step differs from configured cadence"))
end
function validate_node_timing(
    config::Union{CMOSAcquisitionNodeConfig,EMCCDAcquisitionNodeConfig}, options
)
    round(UInt64, Float64(config.exposure_duration_s) * 1e9) == options.exposure_ns ||
        throw(ArgumentError("detector exposure differs from configured acquisition"))
    return nothing
end
