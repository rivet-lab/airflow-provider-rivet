CREATE TABLE edge (id bigint PRIMARY KEY, f double precision, n numeric(38,32));
INSERT INTO edge VALUES (1, 'Infinity', 0.00000000000000000000000000000100000000000000000000), (2, 'NaN', 1), (3, -0.0, -1), (4, 1e-300, 12345.5);
