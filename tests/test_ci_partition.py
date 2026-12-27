"""A separação da suíte conserva a coleta por módulo e a cobertura acumulada."""
from collections import Counter
from pathlib import Path

import pytest

from scripts import pytest_ci


FILES = {"tests/test_a.py": 2, "tests/test_mt5_plus_data_browser.py": 7,
         "tests/test_plus_batch_review.py": 3, "tests/nested/zeta_test.py": 1,
         "tests/test_super_atr_materializer.py": 4}


def test_exhaustive_and_disjoint():
    groups = pytest_ci.partitions(FILES)
    assert len(groups) == 4
    assert sum((Counter(part) for part in groups), Counter()) == FILES
    assert [len(part) for part in groups] == [1, 1, 1, 2]
    assert pytest_ci.group(Path("tests/test_plus_saved_warnings.py")) == "pesquisa"
    assert pytest_ci.group("tests/test_scope_comparison.py") == "execucao"


def fake(monkeypatch, mutate=None, fail=0):
    calls = []

    def invoke(folder, args):
        if not calls:
            assert args == ["--collect-only", "-qq"]
            calls.append(args)
            return 0, dict(modules=FILES)
        calls.append(args)
        modules = {name: FILES[name] for name in args if name in FILES}
        if mutate is not None:
            mutate(modules)
        return (fail if len(calls) == 2 else 0), dict(modules=modules, outcomes={"passed": sum(modules.values())})

    monkeypatch.setattr(pytest_ci, "invoke", invoke)
    return calls


@pytest.mark.parametrize("status", [0, 1, 2, 3, 5])
def test_no_earlier_failure_can_be_erased_by_a_subsequent_run(monkeypatch, tmp_path, status):
    calls = fake(monkeypatch, fail=status)
    assert pytest_ci.run(tmp_path) == status
    assert len(calls) == 5
    assert "--cov-append" not in calls[1]
    assert all("--cov-append" in args for args in calls[2:])
    assert all(set(pytest_ci.COVERAGE) <= set(args) for args in calls[1:])
    assert "--cov-report=term-missing" in calls[-1] and "--cov-fail-under=60" in calls[-1]
    assert "--cov-append" not in pytest_ci.arguments(FILES, first=True, last=True)


@pytest.mark.parametrize("delta", [-1, 1])
def test_missing_or_duplicate_items_fail(monkeypatch, tmp_path, delta):
    def mutate(modules):
        modules[next(iter(modules))] += delta
    fake(monkeypatch, mutate=mutate)
    with pytest.raises(RuntimeError, match="coleta do lote"):
        pytest_ci.run(tmp_path)


def test_failure_to_collect_never_produces_success(monkeypatch, tmp_path):
    monkeypatch.setattr(pytest_ci, "invoke", lambda folder, args: (2, {}))
    assert pytest_ci.run(tmp_path) == 2
    monkeypatch.setattr(pytest_ci, "invoke", lambda folder, args: (0, {"modules": {}}))
    with pytest.raises(RuntimeError, match="não encontrou"):
        pytest_ci.run(tmp_path)
