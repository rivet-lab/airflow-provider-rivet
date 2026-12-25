"""The names of the engines the provider tells apart outside the engine tables: a state backend, a source or a destination."""

SQLITE = "sqlite"
POSTGRES = "postgres"
MONGO = "mongo"
CLICKHOUSE = "clickhouse"
BIGQUERY = "bigquery"

CDC_POSITION_IN_SOURCE = (POSTGRES,)
