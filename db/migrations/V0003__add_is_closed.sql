-- Add a flag indicating whether an item is closed.
-- Existing items remain open by default.

ALTER TABLE items
ADD COLUMN is_closed BOOLEAN NOT NULL DEFAULT FALSE;