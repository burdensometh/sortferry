CREATE TABLE IF NOT EXISTS sf_lanes (
    name text PRIMARY KEY,
    route text NOT NULL CHECK (route IN ('legacy', 'segmented')),
    desired text NOT NULL CHECK (desired IN ('legacy', 'segmented')),
    epoch bigint NOT NULL DEFAULT 1,
    head bigint NOT NULL DEFAULT 0,
    page_rows int NOT NULL CHECK (page_rows BETWEEN 1 AND 2048),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE SEQUENCE IF NOT EXISTS sf_leaf_id;

CREATE TABLE IF NOT EXISTS sf_leaves (
    id bigint PRIMARY KEY,
    lane text NOT NULL REFERENCES sf_lanes(name),
    worker text NOT NULL,
    request text NOT NULL,
    input_hash text NOT NULL,
    object_id text NOT NULL,
    bytes bigint NOT NULL CHECK (bytes > 0),
    rows bigint NOT NULL CHECK (rows > 0),
    first_key text NOT NULL,
    last_key text NOT NULL,
    write_io jsonb NOT NULL,
    sealed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (lane, worker, request)
);

CREATE INDEX IF NOT EXISTS sf_leaves_lane ON sf_leaves(lane, id);

CREATE TABLE IF NOT EXISTS sf_builds (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    lane text NOT NULL REFERENCES sf_lanes(name),
    route text NOT NULL CHECK (route IN ('legacy', 'segmented')),
    epoch bigint NOT NULL,
    parent bigint NOT NULL,
    page_rows int NOT NULL,
    leaves bigint[] NOT NULL,
    expected_rows bigint NOT NULL CHECK (expected_rows >= 0),
    phase text NOT NULL CHECK (phase IN ('queued', 'running', 'ready', 'failed', 'published', 'superseded')),
    owner text NOT NULL DEFAULT '',
    stages jsonb NOT NULL DEFAULT '[]',
    pages jsonb NOT NULL DEFAULT '[]',
    error text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz,
    finished_at timestamptz
);

CREATE INDEX IF NOT EXISTS sf_builds_queue ON sf_builds(phase, id);
CREATE INDEX IF NOT EXISTS sf_builds_lane ON sf_builds(lane, id);

CREATE TABLE IF NOT EXISTS sf_generations (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    build_id bigint NOT NULL UNIQUE REFERENCES sf_builds(id),
    lane text NOT NULL REFERENCES sf_lanes(name),
    route text NOT NULL CHECK (route IN ('legacy', 'segmented')),
    epoch bigint NOT NULL,
    parent bigint NOT NULL,
    leaves bigint[] NOT NULL,
    expected_rows bigint NOT NULL,
    pages jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS sf_generations_lane ON sf_generations(lane, id);

CREATE TABLE IF NOT EXISTS sf_pins (
    ticket text PRIMARY KEY,
    lane text NOT NULL REFERENCES sf_lanes(name),
    generation bigint NOT NULL REFERENCES sf_generations(id),
    expires_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS sf_pins_expiry ON sf_pins(expires_at);

CREATE TABLE IF NOT EXISTS sf_consumers (
    lane text NOT NULL REFERENCES sf_lanes(name),
    name text NOT NULL,
    boundary_key text NOT NULL,
    boundary_leaf bigint NOT NULL,
    boundary_offset bigint NOT NULL,
    base_generation bigint NOT NULL REFERENCES sf_generations(id),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (lane, name)
);

