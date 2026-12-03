"""Manifests (jsonl, csv, gzip, local, S3, folders), the run spec and `qaechi-batch validate`."""

import gzip
import json

import pytest
from pydantic import ValidationError

from qaechi.batch import cli
from qaechi.batch.manifest import Manifest, ManifestError, Row, RowError, glob_regex, relative_source
from qaechi.batch.models import (
    RunRequest,
    RunSpec,
    check_run_id,
    job_id,
    load_spec,
    new_run_id,
    parse_job_id,
)
from qaechi.batch.validate import validate


def jsonl(path, *rows, raw=()):
    path.write_text("".join(json.dumps(r) + "\n" for r in rows) + "".join(raw), encoding="utf-8")
    return str(path)


def read(manifest):
    items = list(manifest.rows())
    return [i for i in items if isinstance(i, Row)], [i for i in items if isinstance(i, RowError)]


SPEC = RunSpec.model_validate({
    "defaults": {"docType": "contract", "fields": [{"name": "party_a"}]},
    "rules": [{"match": "invoices/**/*.pdf", "docType": "invoice", "lines": True},
              {"match": "**/*.tmp", "skip": True}],
})


# -- jsonl / csv / gzip ---------------------------------------------------------------------------

def test_jsonl_rows_get_spec_defaults_and_keep_their_own_values(tmp_path):
    path = jsonl(tmp_path / "m.jsonl",
                 {"documentId": "c-1", "source": "2019/1.pdf"},
                 {"documentId": "i-1", "source": "inv/1.pdf", "docType": "invoice", "etag": "abc"})
    rows, errors = read(Manifest(path, SPEC))
    assert errors == []
    assert [(r.seq, r.request.doc_type) for r in rows] == [(1, "contract"), (2, "invoice")]
    assert rows[0].request.fields[0].name == "party_a"
    assert (rows[0].fingerprint, rows[1].fingerprint) == (None, "abc")


def test_bad_rows_are_reported_with_their_line_and_the_rest_is_read(tmp_path):
    path = jsonl(tmp_path / "m.jsonl",
                 {"documentId": "a", "source": "a.pdf", "docType": "x"},
                 {"documentId": "b", "source": "../etc/passwd", "docType": "x"},
                 {"source": "c.pdf", "docType": "x"},
                 raw=["\n", "not json\n", "[1]\n"])
    rows, errors = read(Manifest(path))
    assert [r.request.document_id for r in rows] == ["a"]
    assert [(e.seq, e.message.split(":")[0]) for e in errors] == [
        (2, "invalid source path"), (3, "documentId"), (5, "not JSON"), (6, "not a JSON object")]


def test_csv(tmp_path):
    path = tmp_path / "m.csv"
    path.write_text("documentId,source,docType,lines,sha256\n"
                    "a,a.pdf,ledger,true,f00\n"
                    "b,b.pdf,,no,\n"
                    "c,c.pdf,ledger,maybe,\n", encoding="utf-8-sig")
    rows, errors = read(Manifest(str(path), SPEC))
    assert [(r.request.document_id, r.request.doc_type, r.request.lines, r.fingerprint) for r in rows] == [
        ("a", "ledger", True, "f00"), ("b", "contract", False, None)]
    assert errors == [RowError(3, "lines: not a boolean: maybe")]


def test_csv_rejects_unknown_columns(tmp_path):
    path = tmp_path / "m.csv"
    path.write_text("documentId,source,fields\n", encoding="utf-8")
    with pytest.raises(ManifestError, match="fields"):
        list(Manifest(str(path)).rows())


def test_gzip_and_sha256(tmp_path):
    body = json.dumps({"documentId": "a", "source": "a.pdf", "docType": "x"}) + "\n"
    path = tmp_path / "m.jsonl.gz"
    path.write_bytes(gzip.compress(body.encode()))
    m = Manifest(str(path))
    rows, _ = read(m)
    assert len(rows) == 1
    import hashlib

    assert m.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()


def test_unknown_format_and_missing_file(tmp_path):
    with pytest.raises(ManifestError, match="unknown manifest format"):
        Manifest(str(tmp_path / "m.txt")).format
    with pytest.raises(ManifestError, match="not found"):
        list(Manifest(str(tmp_path / "nope.jsonl")).rows())


# -- sources --------------------------------------------------------------------------------------

@pytest.mark.parametrize("source, root, expected", [
    ("2019/1.pdf", None, "2019/1.pdf"),
    ("s3://docs/archive/2019/1.pdf", "s3://docs/archive", "2019/1.pdf"),
    ("s3://docs/archive/2019/1.pdf", "s3://docs/archive/", "2019/1.pdf"),
    ("/data/docs/a/b.pdf", "/data/docs", "a/b.pdf"),
    ("file:///data/docs/a.pdf", "dir:/data/docs", "a.pdf"),
])
def test_relative_source(source, root, expected):
    assert relative_source(source, root) == expected


@pytest.mark.parametrize("source, root", [
    ("s3://other/1.pdf", "s3://docs/archive"),
    ("s3://docs/archived/1.pdf", "s3://docs/archive"),  # a prefix of the name is not inside
    ("/data/1.pdf", None),
    ("a/../../b.pdf", None),
])
def test_relative_source_rejects(source, root):
    with pytest.raises(ValueError):
        relative_source(source, root)


@pytest.mark.parametrize("pattern, path, hit", [
    ("invoices/**/*.pdf", "invoices/a.pdf", True),
    ("invoices/**/*.pdf", "invoices/2019/03/a.pdf", True),
    ("invoices/**/*.pdf", "contracts/invoices/a.pdf", False),
    ("*.pdf", "a/b.pdf", False),
    ("**/*.tmp", "x.tmp", True),
    ("a?.csv", "ab.csv", True),
])
def test_glob(pattern, path, hit):
    assert bool(glob_regex(pattern).match(path)) is hit


# -- folders --------------------------------------------------------------------------------------

def test_local_folder_listing_uses_rules(tmp_path):
    for name in ("invoices/2019/a.pdf", "contracts/b.pdf", "contracts/b.tmp", ".hidden/c.pdf", "d.pdf"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_bytes(b"%PDF")
    m = Manifest(f"dir:{tmp_path}", SPEC)
    rows, errors = read(m)
    assert errors == []
    assert [(r.request.document_id, r.request.doc_type, r.request.lines) for r in rows] == [
        ("contracts/b.pdf", "contract", False), ("d.pdf", "contract", False),
        ("invoices/2019/a.pdf", "invoice", True)]
    assert all(r.fingerprint for r in rows) and m.sha256


def test_folder_without_doc_type_is_a_row_error(tmp_path):
    (tmp_path / "a.pdf").write_bytes(b"x")
    _, errors = read(Manifest(f"dir:{tmp_path}"))
    assert len(errors) == 1 and "docType" in errors[0].message


def test_folder_relative_to_the_source_root(tmp_path):
    (tmp_path / "2019").mkdir()
    (tmp_path / "2019" / "a.pdf").write_bytes(b"x")
    rows, _ = read(Manifest(f"dir:{tmp_path / '2019'}", SPEC, source_root=str(tmp_path)))
    assert rows[0].request.source == "2019/a.pdf"


# -- S3 -------------------------------------------------------------------------------------------

@pytest.fixture
def s3(monkeypatch):
    moto = pytest.importorskip("moto")
    boto3 = pytest.importorskip("boto3")
    for name, value in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
                        "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(name, value)
    for name in ("QAECHI_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"):
        monkeypatch.delenv(name, raising=False)
    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="docs")
        yield client


def test_s3_manifest_and_folder(s3):
    s3.put_object(Bucket="docs", Key="archive/2019/a.pdf", Body=b"x")
    s3.put_object(Bucket="docs", Key="archive/invoices/b.pdf", Body=b"y")
    body = "\n".join(json.dumps(r) for r in [
        {"documentId": "a", "source": "s3://docs/archive/2019/a.pdf"},
        {"documentId": "z", "source": "2019/z.pdf"}])
    s3.put_object(Bucket="docs", Key="runs/m.jsonl.gz", Body=gzip.compress(body.encode()))

    rows, errors = read(Manifest("s3://docs/runs/m.jsonl.gz", SPEC, source_root="s3://docs/archive"))
    assert errors == [] and [r.request.source for r in rows] == ["2019/a.pdf", "2019/z.pdf"]

    rows, _ = read(Manifest("s3://docs/archive/", SPEC))
    assert [(r.request.source, r.request.doc_type) for r in rows] == [
        ("2019/a.pdf", "contract"), ("invoices/b.pdf", "invoice")]
    assert all(r.fingerprint for r in rows)  # the S3 ETag

    report = validate(Manifest("s3://docs/runs/m.jsonl.gz", SPEC, source_root="s3://docs/archive"))
    assert report.sampled == 2 and report.missing == [(2, "2019/z.pdf")] and not report.ok

    with pytest.raises(ManifestError, match="not found"):
        list(Manifest("s3://docs/runs/none.jsonl").rows())


# -- validate -------------------------------------------------------------------------------------

def test_validate_counts_duplicates_and_samples_sources(tmp_path):
    root = tmp_path / "src"
    root.mkdir()
    for i in range(100):
        (root / f"{i}.pdf").write_bytes(b"x")
    rows = [{"documentId": f"d{i}", "source": f"{i}.pdf", "docType": "t"} for i in range(100)]
    rows.append({"documentId": "d5", "source": "5.pdf", "docType": "t"})
    path = jsonl(tmp_path / "m.jsonl", *rows)

    report = validate(Manifest(path, source_root=str(root)), sample=10)
    assert report.rows == 101 and report.duplicate_count == 1
    assert report.duplicates == [("d5", 6, 101)]
    assert 5 <= report.sampled <= 10 and report.missing == []
    assert report.doc_types == {"t": 100} and not report.ok


def test_validate_without_a_root_skips_the_source_check(tmp_path, monkeypatch):
    monkeypatch.delenv("QAECHI_BATCH_SOURCE_ROOT", raising=False)
    path = jsonl(tmp_path / "m.jsonl", {"documentId": "a", "source": "a.pdf", "docType": "t"})
    report = validate(Manifest(path))
    assert report.ok and report.sample_skipped and report.sampled == 0


def test_cli_validate(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("QAECHI_BATCH_SOURCE_ROOT", raising=False)
    (tmp_path / "a.pdf").write_bytes(b"x")
    spec = tmp_path / "spec.yaml"
    spec.write_text("defaults:\n  docType: contract\n", encoding="utf-8")
    good = jsonl(tmp_path / "good.jsonl", {"documentId": "a", "source": "a.pdf"})
    bad = jsonl(tmp_path / "bad.jsonl", {"documentId": "a", "source": "a.pdf"},
                {"documentId": "b", "source": "b.pdf"})

    assert cli.main(["validate", good, "--spec", str(spec), "--source-root", str(tmp_path)]) == 0
    assert capsys.readouterr().out.rstrip().endswith("OK")

    assert cli.main(["validate", bad, "--spec", str(spec), "--source-root", str(tmp_path), "--json"]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False and out["missing"] == [{"seq": 2, "source": "b.pdf"}]

    assert cli.main(["validate", str(tmp_path / "x.txt")]) == 1
    assert "unknown manifest format" in capsys.readouterr().out

    spec.write_text("defaults:\n  doctype: contract\n", encoding="utf-8")  # misspelled key
    assert cli.main(["validate", good, "--spec", str(spec)]) == 2


# -- models ---------------------------------------------------------------------------------------

def test_spec_files(tmp_path):
    y = tmp_path / "s.yaml"
    y.write_text("name: archive\nmaxInFlight: 50\nretry: {maxAttempts: 5, onTimeout: false}\n"
                 "rules:\n  - match: 'a/**'\n    docType: a\n", encoding="utf-8")
    spec = load_spec(y)
    assert (spec.name, spec.max_in_flight, spec.retry.max_attempts, spec.rules[0].doc_type) == (
        "archive", 50, 5, "a")
    j = tmp_path / "s.json"
    j.write_text(json.dumps(spec.model_dump(by_alias=True)), encoding="utf-8")
    assert load_spec(j) == spec
    assert load_spec(None) == RunSpec()
    with pytest.raises(ValidationError):
        RunSpec.model_validate({"failThreshold": 2})


def test_run_ids():
    a, b = new_run_id(), new_run_id()
    assert a != b and len(a) == 27 and a.startswith("r") and check_run_id(a) == a
    assert parse_job_id(job_id("nightly-2026-12-01", 42, 2)) == ("nightly-2026-12-01", 42, 2)
    assert parse_job_id("3f2c-uuid") is None
    assert len(job_id("x" * 100, 10**9, 10)) <= 200
    for bad in ("", "-x", "a/b", "x" * 101):
        with pytest.raises(ValueError):
            check_run_id(bad)
    assert RunRequest.model_validate({"manifest": "s3://a/m.jsonl", "spec": {"name": "n"}}).name == "n"
    with pytest.raises(ValidationError):
        RunRequest.model_validate({"manifest": "m.jsonl", "runId": "a b"})
