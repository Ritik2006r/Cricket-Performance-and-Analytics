"""Download and extract the public Cricsheet IPL JSON archive."""
from __future__ import annotations

import argparse
import urllib.request
import zipfile
from pathlib import Path

URL = "https://cricsheet.org/downloads/ipl_json.zip"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/raw", help="Directory for extracted JSON files")
    args = parser.parse_args()

    output = Path(args.output).expanduser().resolve()
    output.mkdir(parents=True, exist_ok=True)
    archive = output / "ipl_json.zip"

    print(f"Downloading {URL}")
    request = urllib.request.Request(URL, headers={"User-Agent": "Cricket-Analytics-Student-Project/1.0"})
    with urllib.request.urlopen(request, timeout=120) as response, archive.open("wb") as target:
        target.write(response.read())

    print(f"Extracting archive to {output}")
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(output)

    archive.unlink(missing_ok=True)
    count = len(list(output.rglob("*.json")))
    print(f"Done. Extracted {count} JSON match files into {output}")


if __name__ == "__main__":
    main()
