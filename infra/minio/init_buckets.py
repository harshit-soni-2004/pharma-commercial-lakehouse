import os
import time
import boto3
from botocore.exceptions import ClientError

BUCKETS = ["bronze", "silver", "gold", "quarantine", "mlflow"]


def main() -> None:
    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
    )

    for attempt in range(10):
        try:
            existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
            break
        except Exception as exc:
            print(f"Waiting for MinIO ({attempt + 1}/10): {exc}")
            time.sleep(2)
    else:
        raise RuntimeError("Could not connect to MinIO to initialize buckets")

    for bucket in BUCKETS:
        if bucket in existing:
            print(f"Bucket already exists: {bucket}")
        else:
            try:
                s3.create_bucket(Bucket=bucket)
                print(f"Created bucket: {bucket}")
            except ClientError as exc:
                print(f"Error creating bucket {bucket}: {exc}")
                raise


if __name__ == "__main__":
    main()
