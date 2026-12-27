"""Suíte completa com processos sucessivos, a mesma coleta do pytest e uma cobertura final.

Execute na raiz do projeto com python scripts/pytest_ci.py. A sessão de coleta
e cada lote terminam antes da próxima execução. Nenhuma cota de produto muda.
"""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
COVERAGE = ("--cov=mt5_extracao.database_manager", "--cov=mt5_extracao.historical_extractor",
            "--cov=mt5_extracao.mt5_backend")
GROUPS = ("base", "interface", "pesquisa", "execucao")


def group(path):
    name = Path(path).name
    if name.startswith("test_mt5_plus_"):
        return "interface"
    if name.startswith("test_plus_"):
        return "pesquisa"
    return "base" if name < "test_m" else "execucao"


def partitions(inventory):
    """Distribui todos os módulos descobertos pelo pytest.ini uma única vez."""
    result = {key: {} for key in GROUPS}
    for path, count in inventory.items():
        result[group(path)][path] = count
    return [items for items in result.values() if items]


def arguments(files, *, first, last):
    args = ["-v", *COVERAGE]
    if not first:
        args.append("--cov-append")
    if last:
        args.extend(("--cov-report=term-missing", "--cov-fail-under=60"))
    else:
        args.append("--cov-report=")
    return args + sorted(files)


class Record:
    def __init__(self):
        self.modules = Counter()
        self.outcomes = Counter()

    def pytest_collection_finish(self, session):
        self.modules.update(Path(item.path).relative_to(ROOT).as_posix() for item in session.items)

    def pytest_runtest_logreport(self, report):
        if report.when == "call" or not report.passed:
            self.outcomes[report.outcome] += 1


def worker(path, args):
    import pytest
    record = Record()
    code = pytest.main(args, plugins=[record])
    path.write_text(json.dumps({"modules": record.modules, "outcomes": record.outcomes}), encoding="utf-8")
    return int(code)


def invoke(folder, args):
    target = folder / "resultado.json"
    target.unlink(missing_ok=True)
    env = dict(os.environ, COVERAGE_FILE=str(folder / ".coverage"))
    code = subprocess.call([sys.executable, str(Path(__file__).resolve()), "--worker", str(target), *args],
                           cwd=ROOT, env=env)
    if not target.is_file():
        raise RuntimeError("O pytest encerrou sem registrar a coleta e o resultado.")
    return code, json.loads(target.read_text(encoding="utf-8"))


def run(folder):
    code, baseline = invoke(folder, ["--collect-only", "-qq"])
    if code:
        return code
    modules = baseline["modules"]
    batches = partitions(modules)
    if not batches:
        raise RuntimeError("O pytest não encontrou testes.")
    total = sum(modules.values())
    print(f"Coleta completa de {total} testes em {len(modules)} módulos.", flush=True)
    counts = Counter()
    collected = Counter()
    for i, files in enumerate(batches, start=1):
        print(f"Lote {i}/{len(batches)} · {sum(files.values())} testes em {len(files)} módulos.", flush=True)
        status, detail = invoke(folder, arguments(files, first=i == 1, last=i == len(batches)))
        if files != detail["modules"]:
            raise RuntimeError(f"A coleta do lote {i} difere da coleta original.")
        collected.update(detail["modules"])
        counts.update(detail["outcomes"])
        code = code or status
    if collected != modules:
        raise RuntimeError("O total por módulo diverge da coleta original.")
    if not code and sum(counts.values()) != total:
        raise RuntimeError("O número de resultados diverge da coleta.")
    if not code:
        print(f"Coleta conferida em {len(batches)} lotes · {counts['passed']} passed, {counts['skipped']} skipped")
    return code


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        sys.exit(worker(Path(sys.argv[2]), sys.argv[3:]))
    with tempfile.TemporaryDirectory(prefix="mt5x-ci-") as work:
        sys.exit(run(Path(work)))
