-- +goose Up
ALTER TABLE rides ALTER COLUMN driver_id DROP NOT NULL;

-- +goose Down
ALTER TABLE rides ALTER COLUMN driver_id SET NOT NULL;
