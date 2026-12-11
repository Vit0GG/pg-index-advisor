CREATE SCHEMA demo;
CREATE TABLE demo.projects (
    id integer PRIMARY KEY,
    name text NOT NULL
);
CREATE TABLE demo.tasks (
    id integer PRIMARY KEY,
    project_id integer NOT NULL REFERENCES demo.projects(id),
    created_at timestamp NOT NULL,
    state text NOT NULL
);

INSERT INTO demo.projects
SELECT id, 'Project ' || id FROM generate_series(1, 1000) AS series(id);
INSERT INTO demo.tasks
SELECT id, 1 + id % 1000, TIMESTAMP '2025-01-01' + id * INTERVAL '1 minute', 'open'
FROM generate_series(1, 100000) AS series(id);

-- Этот индекс уже есть в проекте и сохранится в каждом варианте.
CREATE INDEX tasks_state_idx ON demo.tasks (state);
