CREATE TABLE big (id bigint PRIMARY KEY, user_id int, amount numeric(12,2), created_at timestamptz, note text);
INSERT INTO big SELECT g, g % 100000, (g % 100000) / 100.0, timestamptz '2026-01-01' + g * interval '1 second', md5(g::text) || md5((g + 1)::text) FROM generate_series(1, 3000000) g;
ANALYZE big;
