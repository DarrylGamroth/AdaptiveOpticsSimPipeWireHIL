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
