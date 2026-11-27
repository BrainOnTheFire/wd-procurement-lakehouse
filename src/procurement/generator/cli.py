"""Command line of the generator: python -m procurement.generator.cli --output data/generated"""

import argparse
from collections.abc import Sequence
from pathlib import Path

from procurement.generator.config import MAX_DAY, SCALES
from procurement.generator.defects import BAD_FILE_KINDS
from procurement.generator.run import generate


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic procurement source files.")
    parser.add_argument("--output", required=True, help="local folder or /Volumes/... path")
    parser.add_argument(
        "--manifest-output",
        help="folder for expected_rejections.json (default: <output>/_manifest)",
    )
    parser.add_argument("--scale", choices=sorted(SCALES), default="small")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run", choices=("day0", "delta"), default="day0")
    parser.add_argument("--day", type=int, help=f"delta number, 1-{MAX_DAY}")
    parser.add_argument(
        "--bad-file",
        choices=("none", *BAD_FILE_KINDS),
        default="none",
        help="add one whole bad supplier file to the run",
    )
    args = parser.parse_args(argv)

    if args.run == "delta":
        if args.day is None or not 1 <= args.day <= MAX_DAY:
            parser.error(f"--run delta needs --day between 1 and {MAX_DAY}")
    elif args.day not in (None, 0):
        # 0 is accepted so that a job can always pass --day.
        parser.error("--day is only valid with --run delta")
    else:
        args.day = 0
    return args


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    manifest = generate(
        output=Path(args.output),
        scale_name=args.scale,
        seed=args.seed,
        day=args.day,
        bad_file=None if args.bad_file == "none" else args.bad_file,
        manifest_output=Path(args.manifest_output) if args.manifest_output else None,
    )
    for file in manifest["files"]:
        print(f"{file['records']:>8}  {file['file']}")
    print(
        f"{manifest['run']}: {len(manifest['rejections'])} bad rows, "
        f"{len(manifest['bad_files'])} bad files"
    )


if __name__ == "__main__":
    main()
