"""Tests for the Spark configuration helpers (no Spark needed)."""
import pytest

from src.ingestion.spark_session import extra_conf_from_env


def test_extra_conf_parses_key_value_pairs():
    conf = extra_conf_from_env(" spark.cores.max=8 ; spark.executor.memory=5g;;")
    assert conf == {"spark.cores.max": "8", "spark.executor.memory": "5g"}


def test_extra_conf_empty_and_env(monkeypatch):
    assert extra_conf_from_env("") == {}
    monkeypatch.setenv("TSARM_SPARK_CONF", "spark.local.dir=/data/tmp")
    assert extra_conf_from_env() == {"spark.local.dir": "/data/tmp"}
    monkeypatch.delenv("TSARM_SPARK_CONF")
    assert extra_conf_from_env() == {}


def test_extra_conf_rejects_entries_without_value():
    with pytest.raises(ValueError):
        extra_conf_from_env("spark.cores.max")
