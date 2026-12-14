using AdaptiveOpticsSimPipeWireHIL, PipeWireAO

function exposure_metadata_fixture()
    native = PipeWireAO.LibPipeWire
    snapshot=MetadataSnapshot((MetadataRequirement(SPA.META_HEADER),MetadataRequirement(SPA.META_ACQUISITION_IDENTITY),
        MetadataRequirement(SPA.META_EXPOSURE_TIMING),MetadataRequirement(SPA.META_REFERENCE_TIMESTAMP),
        MetadataRequirement(SPA.META_OPTICAL_CHOPPING),MetadataRequirement(SPA.META_ELECTRICAL_TRIGGER)))
    properties=snapshot.storage
    metadata=snapshot.descriptors
    spa=Ref(native.spa_buffer(snapshot.count,0,pointer(metadata),C_NULL))
    packet=Ref(native.pw_buffer(Base.unsafe_convert(Ptr{native.spa_buffer},spa),C_NULL,0,0,0))
    return (;snapshot,properties,metadata,spa,packet,buffer=StreamBuffer(Base.unsafe_convert(Ptr{native.pw_buffer},packet)))
end

function command_acquisition_fixture(state; domain=state.acquisition_domain,
    generation=state.acquisition_generation, sequence=UInt64(7), duration=UInt64(10),
    trigger=ACQUISITION_TRIGGER_HIGH, optical_classification=nothing, identity=true, valid=true)
    fixture = exposure_metadata_fixture()
    GC.@preserve fixture begin
        metadata = initialize_metadata!(fixture.buffer)
        optical_classification === nothing || set_optical_classification!(metadata, optical_classification)
        set_trigger_classification!(metadata, trigger)
        identity && set_acquisition_identity!(metadata, AcquisitionIdentity(domain, generation, sequence))
        duration === nothing || set_exposure_timing!(metadata, ExposureTiming(;duration_nanoseconds=duration))
        valid || fill!(fixture.properties, typemax(UInt64))
    end
    return fixture
end

function receive_test_command!(state, values, sequence, received_ns)
    record = state.exposure_record
    state.exposure_record = PipeWireExposureRecord(sequence, record.duration_nanoseconds, record.trigger_state,
        record.has_optical_classification ? record.optical_classification : nothing)
    record = state.exposure_record
    fixture = command_acquisition_fixture(state; sequence, trigger=record.trigger_state,
        duration=record.duration_nanoseconds, optical_classification=
            record.has_optical_classification ? record.optical_classification : nothing)
    GC.@preserve fixture AdaptiveOpticsSimPipeWireHIL._receive_command!(state, values, sequence,
        received_ns, metadata_records(fixture.buffer))
end
