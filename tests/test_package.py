import importlib.util
import pathlib

import pytest

import qaechi.batch
from qaechi.batch import __version__, cli


def test_qaechi_is_a_namespace_package():
    # A qaechi/__init__.py here would hide qaechi.contracts, qaechi.parser, qaechi.sink.
    assert not (pathlib.Path(qaechi.batch.__file__).parents[1] / "__init__.py").exists()
    assert importlib.util.find_spec("qaechi.contracts") is not None


def test_version_matches_pyproject():
    import tomllib

    root = pathlib.Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["version"] == __version__


def test_cli_version(capsys):
    with pytest.raises(SystemExit) as exc:
        cli.main(["--version"])
    assert exc.value.code == 0
    assert capsys.readouterr().out.strip() == f"qaechi-batch {__version__}"
