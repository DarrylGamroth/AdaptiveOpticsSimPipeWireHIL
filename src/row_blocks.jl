"""
    write_hil_row_block!(boundary, driver, destination, offset, terminal) -> UInt64

Fill one borrowed UInt16 readout block for a lockstep HIL exposure.
The destination has dimensions (columns, rows) in Julia storage. Offset is
the zero-based row in the declared readout order. Return the same nonzero
exposure sequence for every block, advancing the model only once per
exposure. Never retain the loan. Copy only already available data here.
The exchange owner holds the stream lock during this call.
"""
function write_hil_row_block! end

struct _RowBlockLoan
    buffer::StreamBuffer
    blocks::Int
end

function _readout_loan(loan, frame, blocks::Int)
    blocks == 1 && return loan
    loan isa StreamBuffer || throw(PipeWireHILError(
        "row_blocks", "row delivery requires a direct UInt16 camera loan"))
    size(frame, 1) > 0 && 1 < blocks <= typemax(UInt32) ÷ size(frame, 1) || throw(PipeWireHILError(
        "row_blocks", "the logical frame height must be positive and fit UInt32"))
    return _RowBlockLoan(loan, blocks)
end

_frame_rate(rate, loan) = rate
function _frame_rate(rate, loan::_RowBlockLoan)
    numerator = UInt64(rate.num) * UInt64(loan.blocks)
    divisor = gcd(numerator, UInt64(rate.denom))
    numerator ÷ divisor <= typemax(UInt32) ||
        throw(PipeWireHILError("row_blocks", "block rate exceeds UInt32"))
    return SPA.Fraction(numerator ÷ divisor, rate.denom ÷ divisor)
end

_require_model_time_driver(loan::_RowBlockLoan, driver) =
    _require_model_time_driver(loan.buffer, driver)

struct _ReadoutStep{D}
    driver::D
    offset::UInt32
    terminal::Bool
    sequence::UInt64
    reference::ReferenceTimestamp
end

function _step_and_publish_frame!(prepared, driver, timing, loan::_RowBlockLoan, idle)
    state = _frame_state(prepared.state)
    height = size(state.frame, 1)
    reference = reference_timestamp_now(state.reference_clock)
    sequence = _NO_SEQUENCE
    for i in 0:(loan.blocks - 1)
        step = _ReadoutStep(driver, UInt32(i * height), i == loan.blocks - 1,
            sequence, reference)
        sequence = _step_and_publish_frame!(prepared, step, timing, loan.buffer, idle)
        # Native driver completion retires the loan, not the exposure.
        # A command is outstanding only after the terminal publication.
        step.terminal || _await_driver_cycle!(prepared, idle)
    end
    return sequence
end

function _fill_camera_loan!(prepared, driver, destination, timing)
    _exchange_timestamp!(timing, Val(:step_started_ns))
    sample = AlgorithmGraphs.step_hil_frame_at!(prepared.boundary, driver, destination)
    _exchange_timestamp!(timing, Val(:step_finished_ns))
    return sample.sequence
end

function _fill_camera_loan!(prepared, step::_ReadoutStep, destination, timing)
    iszero(step.offset) && _exchange_timestamp!(timing, Val(:step_started_ns))
    sequence = write_hil_row_block!(prepared.boundary, step.driver, destination,
        step.offset, step.terminal)::UInt64
    sequence != _NO_SEQUENCE && (iszero(step.offset) || sequence == step.sequence) ||
        throw(PipeWireHILError("wfs_frame.sequence", "row blocks must share one exposure"))
    step.terminal && _exchange_timestamp!(timing, Val(:step_finished_ns))
    return sequence
end

_loan_first(driver) = true
_loan_first(step::_ReadoutStep) = iszero(step.offset)
_loan_terminal(driver) = true
_loan_terminal(step::_ReadoutStep) = step.terminal

_set_loan_metadata!(state, loan, sequence, driver) =
    _set_frame_metadata!(state, loan, sequence)
function _set_loan_metadata!(state, loan, sequence, step::_ReadoutStep)
    flags = step.terminal ? SPA.META_HEADER_FLAG_MARKER : UInt32(0)
    return _set_frame_metadata!(state, loan, sequence, flags, step.offset, step.reference)
end
