"""Preflight an explicit B5 DAG bundle before exposing it to the Airflow loader."""

import argparse
import ast
from pathlib import Path
from tempfile import TemporaryDirectory


def _dag_id(path, body):
    tree = ast.parse(body, filename=str(path))
    calls = [node for node in ast.walk(tree)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "DAG"]
    if len(calls) == 1:
        for keyword in calls[0].keywords:
            value = keyword.value
            if (keyword.arg == "dag_id" and isinstance(value, ast.Constant)
                    and type(value.value) is str and value.value):
                return value.value
    raise ValueError(f"expected one explicit DAG with a literal dag_id in {path}")


def register(sources, destination):
    """Stage only a fully validated bundle into a new worker DAG directory."""
    destination = Path(destination)
    staged = {}
    by_id = {}
    for source in map(Path, sources):
        body = source.read_bytes()
        dag_id = _dag_id(source, body)
        if dag_id in by_id:
            raise ValueError(f"duplicate DAG ID {dag_id!r} in {by_id[dag_id]} and {source}")
        if source.name in staged or source.suffix != ".py":
            raise ValueError(f"invalid or duplicate DAG filename {source.name!r}")
        by_id[dag_id] = source
        staged[source.name] = body
    if not staged:
        raise ValueError("B5 DAG bundle is empty")
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    with TemporaryDirectory(dir=destination.parent, prefix=".dag-stage-") as path:
        bundle = Path(path) / "dags"
        bundle.mkdir(mode=0o700)
        for name, body in staged.items():
            (bundle / name).write_bytes(body)
        bundle.rename(destination)
    return tuple(by_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("sources", nargs="+", type=Path)
    args = parser.parse_args()
    register(args.sources, args.destination)


if __name__ == "__main__":
    main()
