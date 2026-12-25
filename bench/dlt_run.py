"""Export one table with dlt's sql_database source to local Parquet: dlt_run.py URL TABLE BACKEND OUTDIR."""

import sys

import dlt
from dlt.sources.sql_database import sql_database

url, table, backend, outdir = sys.argv[1:5]
kw = {} if backend == "default" else {"backend": backend}
source = sql_database(url, table_names=[table], include_views=True, **kw)
pipeline = dlt.pipeline(
    pipeline_name=f"bench_{table}_{backend}",
    pipelines_dir=outdir + "/.pipelines",
    destination=dlt.destinations.filesystem("file://" + outdir),
    dataset_name="raw",
)
print(pipeline.run(source, loader_file_format="parquet", write_disposition="replace"))
