"""Parsing logic of the AnyBURL and gRosSo baseline wrappers (no Java or Spark needed)."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from anyburl_mine import convert_rule, load_graph, raw_rule  # noqa: E402
from grosso_compare import read_patterns, write_windows  # noqa: E402

from src.evaluation.quality import amie_rule_key, rule_key  # noqa: E402

BACK = {"r0": "http://x/type", "r1": "http://x/worksAt", "e0": "http://x/a", "e1": "http://x/Class0",
        "e2": "http://x/Org(0),b"}


def test_acyclic_rule_becomes_tsarm_key():
    amie = convert_rule("r0(X,e1)", "r1(X,e2)", BACK)
    assert amie == "?a <http://x/worksAt> <http://x/Org(0),b>  => ?a <http://x/type> <http://x/Class0>"
    assert amie_rule_key(amie) == rule_key(["http://x/worksAt=http://x/Org(0),b"], ["http://x/type=http://x/Class0"])


def test_two_body_atoms_same_subject():
    amie = convert_rule("r0(X,e1)", "r1(X,e2), r0(X,e0)", BACK)
    assert amie_rule_key(amie) == rule_key(
        ["http://x/worksAt=http://x/Org(0),b", "http://x/type=http://x/a"], ["http://x/type=http://x/Class0"])


def test_non_comparable_rules_rejected():
    assert convert_rule("r0(X,e1)", "", BACK) is None              # zero-body rule
    assert convert_rule("r0(X,e1)", "r1(X,A)", BACK) is None       # variable object (AC2)
    assert convert_rule("r0(X,Y)", "r1(X,Y)", BACK) is None        # cyclic rule
    assert convert_rule("r0(e1,Y)", "r1(Y,e2)", BACK) is None      # constant subject in head
    assert raw_rule("r0(X,e1)", "r1(X,A)", BACK).startswith("ANYBURL: http://x/type(X,http://x/Class0)")


def test_load_graph_maps_ids_and_counts_subjects(tmp_path):
    nt = tmp_path / "g_2020-01.nt"
    nt.write_text("<http://x/a> <http://x/type> <http://x/C> .\n"
                  "<http://x/a> <http://x/type> <http://x/C> .\n"
                  "<http://x/b> <http://x/name> \"lit\" .\n"
                  "<http://x/b> <http://x/type> <http://x/C> .\n")
    n, n_subj, back = load_graph([nt], tmp_path / "train.txt")
    assert (n, n_subj) == (2, 2)
    lines = (tmp_path / "train.txt").read_text().splitlines()
    assert {back[line.split("\t")[0]] for line in lines} == {"http://x/a", "http://x/b"}


def test_grosso_transactions_and_output(tmp_path):
    for name, body in [("s_2020-01.nt", "<http://x/a> <http://x/p> <http://x/o1> .\n"),
                       ("s_2021-01.nt", "<http://x/a> <http://x/p> <http://x/o2> .\n<http://x/b> <http://x/p> <http://x/o1> .\n")]:
        (tmp_path / name).write_text(body)
    from per_snapshot_baselines import snapshot_files, windows_of
    snaps = snapshot_files(tmp_path)
    paths, ids, sizes = write_windows(snaps, windows_of(snaps, 2), tmp_path)
    assert sizes == [2]                                            # union of both snapshots per subject
    o1, o2 = ids["http://x/p=http://x/o1"], ids["http://x/p=http://x/o2"]
    lines = sorted(paths[0].read_text().splitlines())             # items sorted, one itemset per sequence
    assert lines == sorted([f"{min(o1, o2)} {max(o1, o2)} -1 -2", f"{o1} -1 -2"])
    out = tmp_path / "EP.txt"
    out.write_text("1 2 -1  freq_1: 0.25 freq_2: 0.5\n3 -1  freq_1: 0.1 freq_2: 0.3\n")
    pats = read_patterns(out, 2)
    assert pats == {frozenset({1, 2}): [0.25, 0.5], frozenset({3}): [0.1, 0.3]}
