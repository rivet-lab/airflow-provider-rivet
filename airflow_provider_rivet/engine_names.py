"""The names of the engines the provider tells apart outside the engine tables: a state backend, a source or a destination."""

SQLITE = "sqlite"
POSTGRES = "postgres"
MONGO = "mongo"
CLICKHOUSE = "clickhouse"
BIGQUERY = "bigquery"

#: The sources whose CDC position is held by the source (a replication slot), not by a checkpoint file on the worker.
CDC_POSITION_IN_SOURCE = (POSTGRES,)
