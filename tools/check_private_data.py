"""Look for keys, passwords and email addresses in the files of the repository.

    python tools/check_private_data.py

The script reads every file that Git knows, also the saved outputs of notebooks.
Raw GitHub events contain email addresses of real people, so a displayed Bronze
row must not be committed.

The script prints where it found something, but not the value itself, because the
log of a public repository is public too. It ends with exit code 1 when it finds
something. It needs no packages.
"""

import re
import subprocess
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]

PATTERNS = {
    "AWS access key": r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
    "AWS secret key": r"(?i)secret[_ ]?(?:access[_ ]?)?key[\"'\\\s:=]{1,6}[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+])",
    "AWS account number": r"\barn:aws[a-z-]*:[a-z0-9-]+:[a-z0-9-]*:\d{12}\b",
    "Databricks token": r"\b(?:dapi|dose)[0-9a-f]{32}\b",
    "Databricks workspace address": r"\b(?:dbc-[0-9a-f]{8}-[0-9a-f]{4}|adb-\d{10,}\.\d+)\.",
    "GitHub token": r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{40,})",
    "private key": r"-----BEGIN [A-Z ]*PRIVATE KEY",
    "password or token": r"(?i)\b(?:password|passwd|api_?key|access_?token|client_?secret)\b"
                         r"\\?[\"']?\s*[:=]\s*\\?[\"'][^\"'\\\s{}<>]{8,}",
    "email address": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
}

# Addresses that belong to nobody: example domains, and the address in "git clone" links.
ALLOWED = re.compile(r"(?i)@(?:[a-z0-9-]+\.)*example\.(?:com|org|net)$"
                     r"|^git@github\.com$|noreply@")


def files_in_git():
    output = subprocess.run(["git", "ls-files", "-z"], cwd=REPOSITORY, check=True,
                            capture_output=True).stdout.decode("utf-8")
    return [REPOSITORY / name for name in output.split("\0") if name]


def main():
    files = files_in_git()
    finding_count = 0
    for path in files:
        if not path.is_file():
            continue
        content = path.read_bytes()
        if b"\0" in content:        # a picture or another binary file
            continue
        for line_number, line in enumerate(content.decode("utf-8", "replace").split("\n"), 1):
            for name, pattern in PATTERNS.items():
                values = [match.group() for match in re.finditer(pattern, line)]
                if any(not ALLOWED.search(value) for value in values):
                    finding_count += 1
                    print(f"FOUND  {name} in {path.relative_to(REPOSITORY).as_posix()}, "
                          f"line {line_number}")

    print(f"{len(files)} files checked, {finding_count} findings.")
    return 1 if finding_count else 0


if __name__ == "__main__":
    sys.exit(main())
