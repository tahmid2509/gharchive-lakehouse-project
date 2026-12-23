"""Check that every notebook can be opened and that its code is valid.

    python tools/check_notebooks.py

For each notebook in the repository:

1. The file is a valid notebook.
2. Every Python cell has correct syntax.
3. Every %run cell points to a notebook that exists.

The script needs no packages. It ends with exit code 1 when it finds a problem,
and GitHub Actions then shows a red cross.
"""

import json
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]


def check_cell(path, number, text):
    """Return the problems of one code cell."""
    code = text.strip()
    first_line = code.split("\n")[0]

    if code.startswith("%run"):
        words = first_line.split()
        if len(words) < 2:
            return [f"cell {number}: %run has no notebook name"]
        target = (path.parent / (words[1] + ".ipynb")).resolve()
        return [] if target.exists() else [f"cell {number}: {words[1]} does not exist"]

    if code.startswith("%"):        # %sql, %md, %pip and so on are not Python
        return []

    try:
        compile(text, path.name, "exec")
    except SyntaxError as error:
        return [f"cell {number}, line {error.lineno}: {error.msg}"]
    return []


def check_notebook(path):
    """Return the problems of one notebook. Cells are counted from 0."""
    try:
        cells = json.loads(path.read_text(encoding="utf-8"))["cells"]
    except (ValueError, KeyError, TypeError) as error:
        return [f"not a valid notebook: {type(error).__name__}: {error}"]

    problems = []
    for number, cell in enumerate(cells):
        if cell["cell_type"] == "code":
            problems += check_cell(path, number, "".join(cell["source"]))
    return problems


def main():
    paths = [path for path in sorted(REPOSITORY.rglob("*.ipynb"))
             if ".ipynb_checkpoints" not in path.parts and ".venv" not in path.parts]
    problem_count = 0
    for path in paths:
        for problem in check_notebook(path):
            problem_count += 1
            print(f"PROBLEM  {path.relative_to(REPOSITORY).as_posix()}, {problem}")

    print(f"{len(paths)} notebooks checked, {problem_count} problems found.")
    return 1 if problem_count or not paths else 0


if __name__ == "__main__":
    sys.exit(main())
