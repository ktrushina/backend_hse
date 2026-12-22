-- Rename in place so rows, indexes and existing foreign keys are preserved.
ALTER TABLE items RENAME TO advertisements;

-- Preserve reads and ordinary writes from earlier coursework and SQL clients.
CREATE VIEW items AS SELECT * FROM advertisements;
