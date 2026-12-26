module RowBlockTests
using Test
using AdaptiveOpticsSimPipeWireHIL
using PipeWireAO
const HIL = AdaptiveOpticsSimPipeWireHIL

struct TestSource
    sequence::UInt64
end

function HIL.write_hil_row_block!(source::TestSource, ::Val{:test}, dest,
        offset::UInt32, terminal::Bool)
    fill!(dest, UInt16(offset))
    return source.sequence
end

@testset "borrowed row-block contract" begin
    loan = StreamBuffer()
    frame = zeros(UInt16, 64, 512)
    @test HIL._readout_loan(loan, frame, 1) === loan
    @test HIL._readout_loan(nothing, frame, 1) === nothing
    @test_throws PipeWireHILError HIL._readout_loan(nothing, frame, 4)
    @test_throws PipeWireHILError HIL._readout_loan(loan, zeros(UInt16, 0, 2), 2)
    for count in (0, -1, 1 << 26)
        @test_throws PipeWireHILError HIL._readout_loan(loan, frame, count)
    end
    blocks = HIL._readout_loan(loan, frame, 4)
    @test_throws PipeWireHILError HIL._require_model_time_driver(blocks, nothing)
    @test isnothing(HIL._require_model_time_driver(blocks, Val(:test)))
    rate = SPA.Fraction(10_000, 1)
    @test HIL._frame_rate(rate, loan) == rate
    @test HIL._frame_rate(rate, blocks) == SPA.Fraction(40_000, 1)
    @test HIL._frame_rate(SPA.Fraction(1, 6), blocks) == SPA.Fraction(2, 3)
    @test_throws PipeWireHILError HIL._frame_rate(SPA.Fraction(typemax(UInt32), 1), blocks)

    dest = zeros(UInt16, 512, 64)
    reference = reference_timestamp_now()
    first = HIL._ReadoutStep(Val(:test), UInt32(0), false, UInt64(0), reference)
    last = HIL._ReadoutStep(Val(:test), UInt32(192), true, UInt64(9), reference)
    fixture(id) = (; boundary=TestSource(id))
    @test HIL._loan_first(first) && !HIL._loan_terminal(first)
    @test !HIL._loan_first(last) && HIL._loan_terminal(last)
    @test_throws PipeWireHILError HIL._fill_camera_loan!(fixture(0), first, dest, nothing)
    @test HIL._fill_camera_loan!(fixture(9), first, dest, nothing) === UInt64(9)
    @test_throws PipeWireHILError HIL._fill_camera_loan!(fixture(10), last, dest, nothing)
    @test HIL._fill_camera_loan!(fixture(9), last, dest, nothing) === UInt64(9)
    @test all(==(192), dest)

    state = HIL.ExchangeState(frame, zeros(Float32, 2), UInt64(1), :uint16)
    state.frame_ready[] = UInt64(9)
    @test_throws PipeWireHILError HIL._validate_command_sequence(state, UInt64(9))
    HIL._record_frame_publication!(state, UInt64(9), 100)
    @test isnothing(HIL._validate_command_sequence(state, UInt64(9)))
    HIL._complete_frame_command_timing!(state, UInt64(9), 170)
    @test_throws PipeWireHILError HIL._validate_command_sequence(state, UInt64(9))
end
end

module ReadoutPublicationTests
using Test
using AdaptiveOpticsSimPipeWireHIL
using PipeWireAO
const HIL = AdaptiveOpticsSimPipeWireHIL
include("command_fixtures.jl")

struct ReadoutFixture
    state::HIL.ExchangeState
    offsets::Vector{UInt32}
    references::Vector{ReferenceTimestamp}
    waits::Vector{Int}
end

# Substitute the native dequeue and driver wake-up only. Exercise the actual
# readout loop and write the metadata into a borrowed SPA buffer.
function HIL._step_and_publish_frame!(owner::ReadoutFixture, step::HIL._ReadoutStep,
        timing, loan::StreamBuffer, idle)
    fixture = exposure_metadata_fixture()
    GC.@preserve fixture begin
        sequence = owner.state.exposure_record.sequence
        @test step.sequence == (isempty(owner.offsets) ? 0 : sequence)
        HIL._set_loan_metadata!(owner.state, fixture.buffer, sequence, step)
        header = buffer_header(fixture.buffer)
        @test header.sequence == sequence
        @test header.flags == (length(owner.offsets) == 3 ? SPA.META_HEADER_FLAG_MARKER : 0)
        push!(owner.offsets, header.offset)
        push!(owner.references, reference_timestamp(metadata_records(fixture.buffer)))
        return sequence
    end
end

function HIL._await_driver_cycle!(owner::ReadoutFixture, idle)
    push!(owner.waits, length(owner.offsets))
end

@testset "one exposure spans four driver cycles" begin
    frame = zeros(UInt16, 64, 512)
    state = HIL.ExchangeState(frame, zeros(Float32, 2), UInt64(10), :uint16)
    state.exposure_record = PipeWireExposureRecord(7, 10, ACQUISITION_TRIGGER_ABSENT)
    owner = ReadoutFixture(state, UInt32[], ReferenceTimestamp[], Int[])
    loan = HIL._readout_loan(StreamBuffer(), frame, 4)
    @test HIL._step_and_publish_frame!(owner, Val(:test), nothing, loan, nothing) == 7
    @test owner.offsets == [0, 64, 128, 192]
    @test owner.waits == [1, 2, 3]
    @test length(owner.references) == 4 && allequal(owner.references)
end
end
