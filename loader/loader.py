import os
import sys
import time
from minio import Minio
from minio.error import S3Error

ENDPOINT = os.environ["MINIO_ENDPOINT"]
ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
SECRET_KEY = os.environ["MINIO_SECRET_KEY"]
BUCKET = os.environ.get("RAW_BUCKET", "raw-data")
DATASET = os.environ.get("DATASET_FILE", "/data/2019-Oct.csv")


def wait_for_minio(client, retries=15, delay=3):
    for i in range(retries):
        try:
            client.list_buckets()
            return True
        except Exception:
            print(f"waiting for minio... attempt {i+1}/{retries}")
            time.sleep(delay)
    return False


def main():
    if not os.path.exists(DATASET):
        print(f"dataset not found at {DATASET}")
        print("download it from kaggle and place it in the data/ folder")
        sys.exit(1)

    file_size = os.path.getsize(DATASET) / (1024 * 1024)
    print(f"found dataset: {DATASET} ({file_size:.1f} MB)")

    client = Minio(ENDPOINT, access_key=ACCESS_KEY, secret_key=SECRET_KEY, secure=False)

    if not wait_for_minio(client):
        print("could not connect to minio")
        sys.exit(1)

    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        print(f"created bucket: {BUCKET}")

    filename = os.path.basename(DATASET)
    try:
        client.stat_object(BUCKET, filename)
        print(f"{filename} already exists in {BUCKET}, skipping upload")
    except S3Error:
        print(f"uploading {filename} to {BUCKET}...")
        client.fput_object(BUCKET, filename, DATASET)
        print("upload done")

    # quick row count check
    count = 0
    with open(DATASET, "r") as f:
        for _ in f:
            count += 1
    count -= 1  # header
    print(f"dataset has {count:,} rows")

    if count < 1_000_000:
        print("warning: dataset has fewer than 1M rows")

    print("loader finished")


if __name__ == "__main__":
    main()
