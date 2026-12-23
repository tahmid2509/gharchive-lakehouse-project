"""Compare the Job files in resources/ with the notebooks.

    python tools/check_jobs.py

It finds mistakes that would otherwise show up only while a Job is running:

- a notebook path that points to nothing,
- a task that waits for a task that does not exist, or tasks that wait for each other,
- a notebook that reads a table before the task that writes it has finished,
- a pipeline notebook that no Job runs.

It needs PyYAML and no login. Databricks itself checks the format of the files on every Deploy.
"""

import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]

# The notebooks that make up the pipeline. Each of them must be in exactly one Job.
PIPELINE_NOTEBOOKS = ["Bronze_layer/03_*.ipynb", "Silver_layer/0[1-9]_*.ipynb",
                      "Silver_layer/11_*.ipynb", "Gold_layer/0[1-9]_*.ipynb"]

# The variables in which a notebook names the table it builds. The first one found counts,
# because a Gold notebook also has a variable for the Silver table or the manifest it reads.
RESULT_VARIABLES = {
    "Silver_layer": ["SILVER_TABLE"],
    "Gold_layer": ["GOLD_TABLE", "MANIFEST_TABLE"],
}


def read_code(path):
    """Return the code of a notebook without its comments."""
    cells = json.loads(path.read_text(encoding="utf-8"))["cells"]
    code = "\n".join("".join(cell["source"]) for cell in cells if cell["cell_type"] == "code")
    return re.sub(r"^\s*(#|--).*$", "", code, flags=re.MULTILINE)


def find_result_table(path, code):
    """Return the name of the table that a notebook builds, or None."""
    for variable in RESULT_VARIABLES.get(path.parent.name, []):
        match = re.search(rf'^ *{variable} *= *"github_lakehouse\.\w+\.(\w+)"', code, re.MULTILINE)
        if match:
            return match.group(1)
    return None


def all_tasks_before(task_key, waits_for):
    """Return every task that must finish before this one, directly or through others."""
    found, open_keys = set(), list(waits_for[task_key])
    while open_keys:
        key = open_keys.pop()
        if key not in found:
            found.add(key)
            open_keys.extend(waits_for.get(key, []))
    return found


def check_job(name, job, folder):
    """Return the problems of one Job, and the notebooks it runs."""
    problems = []
    tasks = {task["task_key"]: task for task in job["tasks"]}
    if len(tasks) != len(job["tasks"]):
        problems.append(f"{name}: two tasks have the same task_key")

    waits_for = {key: [entry["task_key"] for entry in task.get("depends_on", [])]
                 for key, task in tasks.items()}
    for key, others in waits_for.items():
        for other in others:
            if other not in tasks:
                problems.append(f"{name}, {key}: waits for the unknown task {other}")
        if key in all_tasks_before(key, waits_for):
            problems.append(f"{name}, {key}: waits for itself, directly or through other tasks")

    paths, code, writers = {}, {}, {}
    for key, task in tasks.items():
        if "notebook_task" not in task:
            continue
        path = (folder / task["notebook_task"]["notebook_path"]).resolve()
        if not path.is_file():
            problems.append(f"{name}, {key}: {path.relative_to(ROOT)} does not exist")
            continue
        paths[key], code[key] = path, read_code(path)
        table = find_result_table(path, code[key])
        if table:
            writers[table] = key

    for key in paths:
        before = all_tasks_before(key, waits_for)
        for table, writer in writers.items():
            if writer != key and re.search(rf"\b{table}\b", code[key]) and writer not in before:
                problems.append(f"{name}, {key}: reads {table} but does not wait for {writer}")

    return problems, list(paths.values())


def main():
    problems, used = [], []
    job_count = task_count = 0

    for file in sorted((ROOT / "resources").glob("*.job.yml")):
        for name, job in yaml.safe_load(file.read_text(encoding="utf-8"))["resources"]["jobs"].items():
            found, paths = check_job(name, job, file.parent)
            problems += found
            used += paths
            job_count += 1
            task_count += len(job["tasks"])

    for pattern in PIPELINE_NOTEBOOKS:
        for path in sorted((ROOT / "Notebooks").glob(pattern)):
            if used.count(path) != 1:
                problems.append(f"{path.relative_to(ROOT)} is used by {used.count(path)} tasks, not by 1")

    for problem in problems:
        print(problem)
    print(f"{job_count} Jobs with {task_count} tasks checked, {len(problems)} problems found.")
    return 1 if problems or job_count == 0 else 0


if __name__ == "__main__":
    sys.exit(main())
