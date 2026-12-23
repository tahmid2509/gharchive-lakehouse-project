"""Run the Databricks test notebooks without Databricks.

The test notebooks in Notebooks/*/tests are written for Databricks. This script
runs the same files with open-source Spark and Delta, on a laptop or in GitHub
Actions. The notebooks are not changed or copied.

    python tests/local/run_notebook_tests.py                 all test notebooks
    python tests/local/run_notebook_tests.py Silver_layer    only one layer
    python tests/local/run_notebook_tests.py test_05 --jobs 2

A passing run shows that the logic is right on the small rows made by the tests.
It is not a proof for Databricks, because open-source Spark is not the same product.

What the script replaces:

    Databricks                          Here
    github_lakehouse.silver.push_events silver.push_events (there is no Unity Catalog)
    %sql and %run cells                 run_sql and run_notebook below
    dbutils, display                    the small classes and functions below
    /Volumes/github_lakehouse/...       a folder that is deleted after the test
    the production tables               empty tables, made with the CREATE statements
                                        of the project's own notebooks

A test notebook announces a cell that has to fail with the words "EXPECTED to fail".
The next %run cell must then fail, and with the announced error.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

NOTEBOOKS = Path(__file__).resolve().parents[2] / "Notebooks"

# The notebooks with the CREATE statements of the production tables, in this order.
TABLE_NOTEBOOKS = [
    "Bronze_layer/02_creating_catalog_and_building.ipynb",
    "Bronze_layer/03_bronze_ingestion.ipynb",
    "Silver_layer/11_silver_audit_table.ipynb",
    "Silver_layer/0[1-9]_*.ipynb",
    "Gold_layer/08_gold_audit_table.ipynb",
]


# ---------------------------------------------------------------------------
# Small stand-ins for the Databricks tools
# ---------------------------------------------------------------------------

class Widgets:
    """dbutils.widgets: %run parameters win over the defaults of the notebook."""

    def __init__(self):
        self.defaults = {}
        self.run_parameters = {}

    def text(self, name, default="", label=None):
        self.defaults[name] = default

    def get(self, name):
        if name in self.run_parameters:
            return self.run_parameters[name]
        return self.defaults[name]


class TaskValues:
    """dbutils.jobs.taskValues: does nothing outside a Job, as in Databricks."""

    def set(self, key, value):
        json.dumps(value)       # Databricks refuses a value that is not valid JSON


class Jobs:
    taskValues = TaskValues()


class DBUtils:
    widgets = Widgets()
    jobs = Jobs()


def display(df):
    df.show(1000, truncate=False)


# ---------------------------------------------------------------------------
# Reading and running notebooks
# ---------------------------------------------------------------------------

def read_cells(path):
    """Return the cells of a notebook as (cell type, text) pairs."""
    notebook = json.loads(Path(path).read_text(encoding="utf-8"))
    return [(cell["cell_type"], "".join(cell["source"])) for cell in notebook["cells"]]


def without_catalog(code):
    return code.replace("github_lakehouse.", "")


# Databricks writes a new table version for every MERGE, also for one that inserts
# nothing. Open-source Delta does not. The Silver notebooks read the number of source
# rows from that version. Only here, the number is counted when no version was written.
MERGE_LINE = "    source_df.createOrReplaceTempView(view_name)\n"
MERGE_EXTRA = "    _local_source_rows[target_table] = source_df.count()\n"
VERSION_LINE = '    if write_result["version_after"] != write_result["version_before"] + 1:\n'
VERSION_EXTRA = (
    '    if (write_result["version_after"] == write_result["version_before"]\n'
    '            and write_result["rows_inserted"] == 0):\n'
    '        return _local_source_rows[write_result["target_table"]]\n'
)


def translate(code):
    code = without_catalog(code)
    # The current folder is the temporary folder of this test, see run_one.
    code = code.replace("/Volumes/github_lakehouse/", f"{os.getcwd()}/volumes/")
    code = code.replace(MERGE_LINE, MERGE_LINE + MERGE_EXTRA)
    return code.replace(VERSION_LINE, VERSION_EXTRA + VERSION_LINE)


def run_sql(spark, text):
    """Run the statements of a %sql cell one after the other."""
    lines = [line for line in without_catalog(text).split("\n")
             if not line.strip().startswith("--")]
    for statement in "\n".join(lines).split(";"):
        words = statement.upper().split()
        if not words or "CATALOG" in words[:2] or "VOLUME" in words[:2]:
            continue
        if words[:2] == ["USE", "SCHEMA"]:
            statement = "USE " + statement.split()[2]
        spark.sql(statement).show(1000, truncate=False)


def check_expected_error(announcement, error):
    """The error must be the one that the text before the cell announces."""
    announced = re.search(r"EXPECTED to fail\*\* with `([^`]+)`", announcement)
    if announced:
        actual = f"{type(error).__name__}: {error}"
        for part in announced.group(1).split("..."):
            if part.strip() not in actual:
                raise AssertionError(f"Expected an error with {part.strip()!r}, got: {actual}")


def run_notebook(path, variables, parameters=None):
    """Run all cells of one notebook. A %run cell runs another notebook the same way."""
    path = Path(path)
    widgets = DBUtils.widgets
    parameters_before = widgets.run_parameters
    if parameters is not None:
        widgets.run_parameters = parameters

    announcement = None     # set when the next %run cell has to fail
    try:
        for number, (cell_type, text) in enumerate(read_cells(path)):
            if cell_type == "markdown":
                if "EXPECTED to fail" in text and number > 0:
                    announcement = text
                continue

            code = text.strip()
            first_line = code.split("\n")[0]
            print(f"[{path.stem}, cell {number}] {first_line[:100]}", flush=True)

            if code.startswith("%sql"):
                run_sql(variables["spark"], code[len("%sql"):])

            elif code.startswith("%run"):
                target = (path.parent / (first_line.split()[1] + ".ipynb")).resolve()
                values = dict(re.findall(r'\$(\w+)="([^"]*)"', first_line))
                if announcement is None:
                    run_notebook(target, variables, values)
                    continue
                try:
                    run_notebook(target, variables, values)
                except Exception as error:
                    check_expected_error(announcement, error)
                    print(f"Failed as expected: {type(error).__name__}: {str(error)[:200]}")
                else:
                    raise AssertionError(f"{path.name}, cell {number} had to fail, but it did not")
                announcement = None

            else:
                exec(compile(translate(text), f"{path.name}, cell {number}", "exec"), variables)
    finally:
        widgets.run_parameters = parameters_before


# ---------------------------------------------------------------------------
# One test notebook, in its own process and with its own empty tables
# ---------------------------------------------------------------------------

def start_spark(folder):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[2]").appName("notebook tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.default", "delta")       # as in Databricks
        .config("spark.sql.ansi.enabled", "true")           # as in Databricks serverless
        .config("spark.sql.session.timeZone", "UTC")        # as in Databricks
        .config("spark.sql.warehouse.dir", str(folder / "tables"))
        # The tests have a handful of rows, so small settings are much faster.
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.driver.extraJavaOptions", "-XX:+UseSerialGC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def create_production_tables(spark):
    """Create the production tables, empty, from the notebooks that define them."""
    for pattern in TABLE_NOTEBOOKS:
        for path in sorted(NOTEBOOKS.glob(pattern)):
            for cell_type, text in read_cells(path):
                if cell_type == "code" and text.startswith("%sql") and "CREATE " in text:
                    run_sql(spark, text[len("%sql"):])

    # The manifest table is created by a Python cell. The table name is a variable there.
    for cell_type, text in read_cells(NOTEBOOKS / "Gold_layer/07_source_hour_manifest.ipynb"):
        if cell_type == "code" and "CREATE TABLE IF NOT EXISTS {MANIFEST_TABLE}" in text:
            exec(text, {"spark": spark, "MANIFEST_TABLE": "audit.source_hour_manifest"})


def run_one(path):
    """Run one test notebook. With the path "none", only start Spark."""
    folder = Path(tempfile.mkdtemp(prefix="notebook_test_"))
    os.chdir(folder)        # Spark writes its own files into the current folder
    try:
        spark = start_spark(folder)
        if path != "none":
            create_production_tables(spark)
            run_notebook(path, {"spark": spark, "dbutils": DBUtils(), "display": display,
                                "__name__": "__main__", "_local_source_rows": {}})
        spark.stop()
    finally:
        os.chdir(NOTEBOOKS)
        shutil.rmtree(folder, ignore_errors=True)


# ---------------------------------------------------------------------------
# All selected test notebooks
# ---------------------------------------------------------------------------

def run_in_own_process(path):
    start = time.time()
    result = subprocess.run([sys.executable, __file__, "--one", str(path)],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            encoding="utf-8", errors="replace",
                            env={**os.environ, "TZ": "UTC", "PYTHONUTF8": "1"})
    return result.returncode == 0, result.stdout, time.time() - start


def main():
    parser = argparse.ArgumentParser(description="Run the test notebooks with local Spark.")
    parser.add_argument("names", nargs="*", help="part of a path, for example Gold_layer or test_05")
    parser.add_argument("--jobs", type=int, default=1, help="how many notebooks run side by side")
    parser.add_argument("--one", help=argparse.SUPPRESS)       # used by the script itself
    options = parser.parse_args()

    if options.one:
        run_one(options.one)
        return 0

    paths = [path for path in sorted(NOTEBOOKS.glob("*/tests/test_*.ipynb"))
             if not options.names or any(name in path.as_posix() for name in options.names)]
    if not paths:
        print("No test notebook matches:", " ".join(options.names))
        return 1

    # The first start of Spark downloads Delta. Do that once, before notebooks run side by side.
    started, output, _ = run_in_own_process("none")
    if not started:
        print(output + "\nSpark did not start. Is Java 17 or 21 installed?")
        return 1

    failed = []
    with ThreadPoolExecutor(options.jobs) as pool:
        for path, (passed, output, seconds) in zip(paths, pool.map(run_in_own_process, paths)):
            # The Silver tests print a line "PASS ...", the Gold tests a table with a PASS column.
            checks = len(re.findall(r"^PASS |\|PASS *\|$", output, flags=re.MULTILINE))
            print(f"{'PASSED' if passed else 'FAILED'}  {path.stem}  "
                  f"{checks} checks, {seconds:.0f} seconds", flush=True)
            if not passed:
                failed.append(path.stem)
                print("\n".join(output.splitlines()[-60:]), flush=True)

    print(f"\n{len(paths) - len(failed)} of {len(paths)} test notebooks passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
