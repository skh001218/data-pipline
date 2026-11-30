"""Print a disabled P0 container plan, without invoking Docker or PostgreSQL."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from generalization.p0_pg_once import prepare


def main():
    # This entry point has no execute flag and cannot issue a native attempt.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--image-id', required=True)
    args = parser.parse_args()
    try:
        candidate = prepare(ROOT / 'tests/fixtures/p0_capture', args.run_id, args.image_id)
    except (OSError, ValueError) as error:
        parser.exit(2, f'{error if isinstance(error, ValueError) else "fixture_unreadable"}\n')
    print(json.dumps(candidate, indent=2))


if __name__ == '__main__':
    main()
