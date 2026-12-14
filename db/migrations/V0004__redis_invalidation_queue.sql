-- Store Redis keys that still need to be invalidated
-- Records survive temporary Redis outages

CREATE TABLE redis_invalidation_queue (
    task_id BIGINT PRIMARY KEY,
    item_id INTEGER NOT NULL REFERENCES items(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX redis_invalidation_queue_item_idx
ON redis_invalidation_queue(item_id);