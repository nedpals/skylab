-- +goose Up
ALTER TABLE rides
    ALTER COLUMN status SET DEFAULT 'pending',
    ALTER COLUMN status SET NOT NULL,
    ADD CONSTRAINT ride_check_status_valid_list CHECK (status IN ('pending', 'matched', 'unmatched', 'in_progress', 'completed', 'cancelled'));

-- +goose StatementBegin
UPDATE rides SET status = 'pending' WHERE status IS NULL;
-- +goose StatementEnd

-- +goose Down
ALTER TABLE rides
    ALTER COLUMN status DROP NOT NULL,
    ALTER COLUMN status DROP DEFAULT,
    DROP CONSTRAINT IF EXISTS ride_check_status_valid_list;
