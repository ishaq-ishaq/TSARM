"""SANSA AmieSpark wrapper: pooling, rule conversion and rule keys (no Spark 2.4 needed)."""

import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import per_snapshot_baselines as psb  # noqa: E402
import sansa_mine  # noqa: E402


def test_pool_to_nt_dedups_and_drops_literals(tmp_path):
    a = tmp_path / "a.nt"
    b = tmp_path / "b.nt"
    a.write_text('<s1> <p> <o1> .\n<s1> <p> "lit" .\n<s2> <p> <o1> .\n')
    b.write_text("<s1> <p> <o1> .\n<s3> <q> <o2> .\n")
    out = tmp_path / "pooled.nt"
    assert sansa_mine.pool_to_nt([a, b], out) == 3
    assert out.read_text().splitlines() == ["<s1> <p> <o1> .", "<s2> <p> <o1> .", "<s3> <q> <o2> ."]


def test_convert_rules_standard_confidence(tmp_path):
    tsv = tmp_path / "rules.tsv"
    tsv.write_text(
        "head\tbody\tsupport\tsize_head\thead_coverage\tbody_size\tpca_body_size\tpca_confidence\n"
        "?a livesIn ?b\t?a bornIn ?b\t243\t300.0\t0.81\t300.0\t0.0\t1.0\n"
        "?a r ?b\t?a s ?c & ?c t ?b\t10\t50.0\t0.2\t-1.0\t0.0\t0.5\n"
    )
    out = tmp_path / "rules.csv"
    assert sansa_mine.convert_rules(tsv, out) == 2
    rows = list(csv.DictReader(out.open()))
    assert rows[0]["rule"] == "?a bornIn ?b => ?a livesIn ?b"
    assert float(rows[0]["confidence"]) == 0.81
    assert float(rows[0]["support"]) == 0.81
    assert float(rows[0]["positive_examples"]) == 243
    assert rows[1]["confidence"] == ""  # no body size computed -> no standard confidence


def test_sansa_rule_key():
    assert psb.sansa_rule_key("?a http://x/bornIn ?b => ?a http://x/livesIn ?b") is None
    assert psb.sansa_rule_key("?a http://x/p ?b & ?b http://x/q ?c => ?a http://x/r ?c") is None
    assert psb.sansa_rule_key("?a http://x/type http://x/C1 => ?a http://x/type http://x/C2") == (
        "http://x/type=http://x/C1 => http://x/type=http://x/C2"
    )
