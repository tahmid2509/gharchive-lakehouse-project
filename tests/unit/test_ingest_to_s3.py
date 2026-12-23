"""Tests for the ingestion script. They use a pretended S3 and pretended downloads.

    python -m unittest discover -s tests/unit
"""

import argparse
import contextlib
import io
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

import requests
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src" / "ingestion"))
import ingest_to_s3 as ingest  # noqa: E402

DAY = date(2024, 2, 8)


class PretendedS3:
    """Keeps the uploaded files in a dictionary instead of a bucket."""

    def __init__(self, error_code="404"):
        self.files = {}
        self.error_code = error_code

    def head_object(self, Bucket, Key):
        if Key not in self.files:
            raise ClientError({"Error": {"Code": self.error_code}}, "HeadObject")

    def upload_file(self, path, bucket, key):
        self.files[key] = Path(path).read_bytes()


class PretendedResponse:
    def __init__(self, content, promised_size=None):
        self.content = content
        self.headers = {"Content-Length": str(promised_size or len(content))}

    def __enter__(self):
        return self

    def __exit__(self, *error):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self.content


def copy(s3, get, start=DAY, end=DAY):
    """Run copy_files without printing. Return the failed files."""
    with mock.patch.object(ingest.requests, "get", get), \
            contextlib.redirect_stdout(io.StringIO()):
        return ingest.copy_files(s3, "bucket", start, end)


class Dates(unittest.TestCase):

    def test_a_date_in_2024_is_accepted(self):
        self.assertEqual(ingest.read_date("2024-12-31"), date(2024, 12, 31))

    def test_other_years_and_wrong_dates_are_refused(self):
        for text in ["2023-12-31", "2025-01-01", "2024-02-30", "8 February", ""]:
            with self.subTest(text), self.assertRaises(argparse.ArgumentTypeError):
                ingest.read_date(text)

    def test_the_end_date_is_included(self):
        hours = ingest.list_hours(date(2024, 2, 28), date(2024, 3, 1))
        self.assertEqual(len(hours), 3 * 24)            # 2024 has a 29 February
        self.assertEqual(hours[0], (date(2024, 2, 28), 0))
        self.assertEqual(hours[-1], (date(2024, 3, 1), 23))

    def test_without_an_end_date_only_one_day_is_copied(self):
        options = ingest.read_arguments(["--start-date", "2024-02-08"])
        self.assertEqual(options.end_date, DAY)

    def test_an_end_date_before_the_start_date_is_refused(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            ingest.read_arguments(["--start-date", "2024-02-08", "--end-date", "2024-02-07"])


class Names(unittest.TestCase):

    def test_the_path_in_s3(self):
        self.assertEqual(ingest.s3_key(DAY, 5), "raw/github/year=2024/month=02/day=08/"
                                                "hour=05/2024-02-08-5.json.gz")


class Copying(unittest.TestCase):

    def test_a_day_has_24_files_and_a_second_run_downloads_nothing(self):
        s3 = PretendedS3()
        get = mock.Mock(side_effect=lambda *a, **k: PretendedResponse(b"content"))
        self.assertEqual(copy(s3, get), [])
        self.assertEqual(len(s3.files), 24)
        self.assertEqual(get.call_count, 24)
        self.assertEqual(copy(s3, get), [])
        self.assertEqual(get.call_count, 24)

    def test_one_failed_file_does_not_stop_the_others(self):
        def get(url, **options):
            if url.endswith("/2024-02-08-3.json.gz"):
                raise requests.ConnectionError("no connection")
            return PretendedResponse(b"content")
        s3 = PretendedS3()
        self.assertEqual(copy(s3, get), ["2024-02-08-3.json.gz"])
        self.assertEqual(len(s3.files), 23)

    def test_a_shortened_download_is_not_uploaded(self):
        s3 = PretendedS3()
        failed = copy(s3, lambda *a, **k: PretendedResponse(b"half", promised_size=8))
        self.assertEqual(len(failed), 24)
        self.assertEqual(s3.files, {})

    def test_no_permission_is_a_failure_and_not_a_missing_file(self):
        get = mock.Mock()
        self.assertEqual(len(copy(PretendedS3(error_code="403"), get)), 24)
        get.assert_not_called()


if __name__ == "__main__":
    unittest.main()
