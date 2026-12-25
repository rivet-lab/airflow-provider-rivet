"""Count the rows of every Parquet file under an S3 prefix; print `<prefix> <files> <rows>`."""

from __future__ import annotations

import io
import sys

import boto3
import pyarrow.parquet as pq


def main(endpoint: str, bucket: str, prefix: str) -> None:
    """Print the number of Parquet files and rows under bucket/prefix."""
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="rivet",
        aws_secret_access_key="rivet_minio_demo",
        region_name="us-east-1",
    )
    files = rows = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
                rows += pq.ParquetFile(io.BytesIO(body)).metadata.num_rows
                files += 1
    print(prefix, files, rows)


if __name__ == "__main__":
    main(*sys.argv[1:4])
