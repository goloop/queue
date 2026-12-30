-- A claim awaiting dispatch is refundable even if its owner disappears.
-- Older claims have no marker. A marker only applies to its own generation.
ALTER TABLE @schema@.jobs ADD COLUMN pending_generation bigint;

ALTER TABLE @schema@.attempts
    DROP CONSTRAINT attempts_outcome_check,
    ADD CONSTRAINT attempts_outcome_check CHECK (outcome IN (
        'completed', 'failed', 'cancelled', 'snoozed', 'expired', 'discarded',
        'undispatched'
    ));
