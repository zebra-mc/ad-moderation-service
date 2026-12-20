CREATE TABLE cache_invalidations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    prefix TEXT NOT NULL,
    keys TEXT[] NOT NULL
);

CREATE INDEX cache_invalidations_prefix_idx ON cache_invalidations (prefix, id);
