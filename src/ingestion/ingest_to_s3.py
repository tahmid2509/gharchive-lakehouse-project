"""Copy GH Archive files into the S3 bucket of the project.

    python src/ingestion/ingest_to_s3.py --start-date 2024-02-08 --end-date 2024-02-09
    python src/ingestion/ingest_to_s3.py --start-date 2024-03-01        one day

GH Archive has one file for every hour. The script asks S3 once which files are already
there. Then, for each missing hour of the chosen days, it:

1. downloads the file in small parts into a temporary folder,
2. uploads it to S3, and deletes the local copy.

It can be stopped and started again at any time. With --max-days 1 it copies only the
oldest day that is not complete, which is what the daily run on GitHub does
(.github/workflows/load_files.yml). Only dates in 2024 are accepted,
because GitHub removed many fields from its events in October 2025, and the tables
of this project need those fields.

The files are stored by date and hour, for example:

    raw/github/year=2024/month=02/day=08/hour=05/2024-02-08-5.json.gz

The AWS login comes from the usual places of boto3, for example "aws configure".
Never write a key into this file.
"""

import argparse
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import requests
from botocore.exceptions import BotoCoreError, ClientError

YEAR = 2024
DEFAULT_BUCKET = "tahmid-gharchive-lakehouse"
GH_ARCHIVE_URL = "https://data.gharchive.org"
CHUNK_SIZE = 8 * 1024 * 1024        # 8 MB


def read_date(text):
    """Turn text such as 2024-02-08 into a date, and accept only dates in 2024."""
    try:
        value = datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{text}' is not a date like 2024-02-08")
    if value.year != YEAR:
        raise argparse.ArgumentTypeError(f"{text} is not in {YEAR}")
    return value


def list_hours(start_date, end_date):
    """Return every hour from the start date to the end date, as (date, hour) pairs."""
    day_count = (end_date - start_date).days + 1
    return [(start_date + timedelta(days=number), hour)
            for number in range(day_count) for hour in range(24)]


def file_name(day, hour):
    """The hour has no leading zero in the names of GH Archive."""
    return f"{day:%Y-%m-%d}-{hour}.json.gz"


def s3_key(day, hour):
    return (f"raw/github/year={day:%Y}/month={day:%m}/day={day:%d}/"
            f"hour={hour:02d}/{file_name(day, hour)}")


def files_in_s3(s3, bucket):
    """Return the keys of all files of the year that are in the bucket."""
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=f"raw/github/year={YEAR}/")
    return {file["Key"] for page in pages for file in page.get("Contents", [])}


def find_missing_hours(keys, start_date, end_date, max_days=None):
    """Return the hours without a file in S3, for the oldest max_days days that miss one."""
    missing = [(day, hour) for day, hour in list_hours(start_date, end_date)
               if s3_key(day, hour) not in keys]
    days = sorted({day for day, _ in missing})[:max_days]
    return [(day, hour) for day, hour in missing if day in days]


def download(url, path):
    """Download in parts, so that a file is never held in memory as a whole."""
    with requests.get(url, stream=True, timeout=300) as response:
        response.raise_for_status()
        with open(path, "wb") as file:
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                file.write(chunk)

        # A connection that breaks early must not leave a shortened file in S3.
        expected_size = response.headers.get("Content-Length")
        if expected_size is not None and path.stat().st_size != int(expected_size):
            raise OSError(f"got {path.stat().st_size} of {expected_size} bytes")


def copy_hour(s3, bucket, day, hour, folder):
    """Copy one file to S3."""
    path = Path(folder) / file_name(day, hour)
    try:
        download(f"{GH_ARCHIVE_URL}/{file_name(day, hour)}", path)
        s3.upload_file(str(path), bucket, s3_key(day, hour))
    finally:
        path.unlink(missing_ok=True)


def copy_files(s3, bucket, start_date, end_date, max_days=None):
    """Copy the missing files of the chosen days. Return the names of the files that failed."""
    hours = find_missing_hours(files_in_s3(s3, bucket), start_date, end_date, max_days)
    if not hours:
        print("All files of these days are already in S3. Nothing to do.")
        return []
    failed = []

    with tempfile.TemporaryDirectory() as folder:
        for number, (day, hour) in enumerate(hours, start=1):
            name = file_name(day, hour)
            try:
                copy_hour(s3, bucket, day, hour, folder)
                result = "uploaded"
            except (requests.RequestException, BotoCoreError, ClientError,
                    boto3.exceptions.Boto3Error, OSError) as error:
                failed.append(name)
                result = f"FAILED: {error}"
            print(f"[{number}/{len(hours)}] {name}: {result}", flush=True)

    print(f"\nUploaded: {len(hours) - len(failed)}, failed: {len(failed)}")
    if failed:
        print("Run the script again for the files that failed:", ", ".join(failed))
    return failed


def read_day_count(text):
    if not text.isdecimal() or int(text) < 1:
        raise argparse.ArgumentTypeError(f"'{text}' is not a number of days, such as 1")
    return int(text)


def read_arguments(arguments=None):
    parser = argparse.ArgumentParser(description="Copy GH Archive files of 2024 into S3.")
    parser.add_argument("--start-date", type=read_date, required=True, metavar="YYYY-MM-DD")
    parser.add_argument("--end-date", type=read_date, metavar="YYYY-MM-DD",
                        help="the last day, included. Without it, only the start date is copied")
    parser.add_argument("--max-days", type=read_day_count, metavar="N",
                        help="copy only the oldest N days that miss a file. Without it, all of them")
    parser.add_argument("--bucket", default=DEFAULT_BUCKET, help="name of your S3 bucket")
    options = parser.parse_args(arguments)

    if options.end_date is None:
        options.end_date = options.start_date
    if options.end_date < options.start_date:
        parser.error("the end date is before the start date")
    return options


def main():
    options = read_arguments()
    print(f"GH Archive to s3://{options.bucket}, {options.start_date} to {options.end_date}\n")
    try:
        failed = copy_files(boto3.client("s3"), options.bucket,
                            options.start_date, options.end_date, options.max_days)
    except (BotoCoreError, ClientError) as error:
        print(f"The files in S3 could not be listed: {error}")
        return 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
