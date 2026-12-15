"""A montagem da API de leitura não precisa iniciar uma sessão de análise."""
from pathlib import Path
import subprocess
import sys


def test_open_plus_without_initializing_the_research_stack(tmp_path):
    root = Path(__file__).resolve().parents[1]
    command = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from mt5_extracao.api import session
from mt5_extracao.api.context import ApiContext
from mt5_extracao.api.server import create_app
from mt5_extracao.api.terminal import TerminalGateway

path = Path(sys.argv[2]) / 'qa.ini'
gateway = TerminalGateway(str(path), provider=lambda: None)
app = create_app(ApiContext(str(path), gateway=gateway), session.SessionGuard(port=62011))
routes = {r.path: r.endpoint for r in app.routes if "GET" in (getattr(r, "methods", None) or ())}
snapshot = routes['/api/simulation']()
assert snapshot['seq'] == 0
empty = snapshot['performance']['summary']
assert empty['n'] == 0 and empty['small_sample'] and empty['win_rate_decided'] is None
assert not app.state.incremental_jobs.items()
assert '/api/robots/super-atr/signals' in routes
for name in ['mt5_extracao.indicator_calculator', 'mt5_extracao.laboratory.angular', 'pandas', 'mt5_extracao.trade_analytics.stats']:
    assert name not in sys.modules, name
from mt5_extracao.trade_analytics import stats
assert empty['metric_version'] == stats.METRIC_VERSION and empty['min_trades'] == stats.MIN_TRADES
assert stats.metrics([8, -6])['net'] == 2
"""
    subprocess.run([sys.executable, "-I", "-B", "-c", command, str(root), str(tmp_path)], check=True)
