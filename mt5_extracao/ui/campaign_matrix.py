"""Prévia, preparo e execução da matriz completa de Minha base."""
from collections import Counter
import threading
import tkinter as tk
from tkinter import ttk

from mt5_extracao.robots import campaign_matrix
from mt5_extracao.ui.theme import fmt_int, scrolled_tree


class CampaignMatrixWindow:
    def __init__(self, panel, matrix_id):
        self.panel, self.ui, self.matrix_id = panel, panel.ui, matrix_id
        self.stop = threading.Event()
        self.worker = None
        self.window = tk.Toplevel(self.ui.root)
        self.window.title(f"Matriz completa da campanha · {matrix_id}")
        self.window.geometry("980x640")
        self.window.minsize(680, 480)
        self.window.transient(self.ui.root)
        body = ttk.Frame(self.window, padding=12)
        body.pack(fill=tk.BOTH, expand=True)
        self.summary = ttk.Label(body, wraplength=900, justify=tk.LEFT)
        self.summary.pack(anchor="w")
        self.detail = ttk.Label(body, style="Muted.TLabel", wraplength=900, justify=tk.LEFT)
        self.detail.pack(anchor="w", pady=(6, 8))
        tabs = ttk.Notebook(body)
        tabs.pack(fill=tk.BOTH, expand=True)
        frame, self.states = scrolled_tree(tabs, ("Expert", "Combinação", "Timeframe", "Estado", "Motivo"),
                                           (130, 300, 80, 100, 330), height=12, xscroll=True)
        tabs.add(frame, text="Estado por teste")
        frame, self.exclusions = scrolled_tree(tabs, ("Expert", "Dimensão", "Opção", "Motivo"),
                                               (130, 120, 180, 520), height=12, xscroll=True)
        tabs.add(frame, text="Exclusões e pesquisa")
        frame, self.pending = scrolled_tree(tabs, ("Expert", "Opção", "Parâmetros", "Definição necessária"),
                                            (130, 160, 200, 480), height=12, xscroll=True)
        tabs.add(frame, text="Cobertura pendente")
        bottom = ttk.Frame(body)
        bottom.pack(fill=tk.X, pady=(8, 0))
        self.prepare_button = ttk.Button(bottom, text="Preparar lotes", command=self._prepare)
        self.prepare_button.pack(side=tk.LEFT)
        self.run_button = ttk.Button(bottom, text="Executar pendentes", style="Accent.TButton", command=self._run)
        self.run_button.pack(side=tk.RIGHT)
        self.pause_button = ttk.Button(bottom, text="Pausar após o lote", command=self.stop.set)
        self.pause_button.pack(side=tk.RIGHT, padx=8)
        ttk.Button(bottom, text="Presets no Laboratório…", command=self._presets).pack(side=tk.RIGHT)
        ttk.Button(bottom, text="Atualizar", command=self.refresh).pack(side=tk.LEFT, padx=8)
        self.refresh()

    def alive(self):
        return self.window.winfo_exists()

    def _background(self, work, done):
        def target():
            try:
                result, error = work(), None
            except Exception as exc:  # erro exibido na janela; o estado do checkpoint permanece
                result, error = None, exc
            self.ui.call_in_ui(lambda: self.alive() and done(result, error))

        self.worker = threading.Thread(target=target, name="mt5x-campaign-matrix", daemon=True)
        self.worker.start()

    def _busy(self):
        return self.worker is not None and self.worker.is_alive()

    def refresh(self, note=""):
        db, config = self.ui.app.db_manager, self.ui.app.config
        robots = self.ui.robots_panel.robots
        account = self.panel.tester_account()
        offline = getattr(self.ui.app, "offline", False)
        manifest = campaign_matrix.load(db, self.matrix_id)
        prepared = any(combo.get("batch_id") for combo in manifest["combinations"])
        state = campaign_matrix.status(db, config, self.matrix_id, robots, account, offline=offline) if prepared else None
        eligible = [e for e in manifest["experts"] if e["eligible"]]
        counts = state["counts"] if state else {}
        text = (f"{fmt_int(manifest['planned'])} teste(s) previstos · {len(manifest['series'])} série(s) nativas de "
                f"{', '.join(manifest['symbols'])} · {len(eligible)} Expert(s) elegível(is) · "
                f"{len(manifest['combinations'])} combinação(ões) · grade {manifest['grid']['source']}.")
        if state:
            text += " Estado: " + ", ".join(f"{k} {fmt_int(v)}" for k, v in sorted(counts.items())) + "."
        self.summary.configure(text=text)
        windows = manifest.get("windows") or []
        window = "; ".join(f"{w['start']} a {w['end']} ({w['combinations']} combinação(ões))" if w["start"] else
                           w.get("reason", "") for w in windows) or "definida ao preparar os lotes"
        self.detail.configure(text=(note + " " if note else "") +
                              f"Janela comum: {window}. Inelegíveis: " +
                              "; ".join(f"{e['name']} — {e['reason']}" for e in manifest["experts"] if not e["eligible"]))
        self.states.delete(*self.states.get_children())
        names = {e["robot"]: e["name"] for e in manifest["experts"]}
        rows = state["rows"] if state else [
            dict(robot=c["robot"], description=c["description"], timeframe=s["timeframe"], state="prévia", reason="")
            for c in manifest["combinations"] for s in manifest["series"]]
        for index, row in enumerate(rows[:2000]):
            self.states.insert("", tk.END, iid=str(index), values=(names.get(row["robot"], row["robot"]),
                               row.get("description", ""), row["timeframe"], row["state"], row.get("reason", "")))
        self.exclusions.delete(*self.exclusions.get_children())
        for index, row in enumerate(manifest["excluded"]):
            self.exclusions.insert("", tk.END, iid=str(index), values=(names.get(row["robot"], row["robot"]),
                                   row["dimension"], row["label"], row["reason"]))
        self.pending.delete(*self.pending.get_children())
        for index, row in enumerate(manifest["pending"]):
            self.pending.insert("", tk.END, iid=str(index), values=(names.get(row["robot"], row["robot"]), row["label"],
                                ", ".join(row.get("parameters", [])), row["reason"]))
        busy = self._busy()
        self.prepare_button.state(["disabled"] if busy or prepared else ["!disabled"])
        self.run_button.state(["disabled"] if busy or not prepared or offline else ["!disabled"])
        self.pause_button.state(["!disabled"] if busy else ["disabled"])

    def _prepare(self):
        from mt5_extracao.broker_daily import from_connector
        db, config = self.ui.app.db_manager, self.ui.app.config
        robots = self.ui.robots_panel.robots
        calendar = from_connector(getattr(self.ui.app, "mt5_connector", None))
        self._background(lambda: campaign_matrix.materialize(db, config, robots, matrix_id=self.matrix_id,
                                                             read_broker_calendar=calendar),
                         lambda _, error: self.refresh(str(error) if error else "Lotes preparados."))
        self.refresh("Preparando revisões de preset e lotes…")

    def _run(self):
        if self.panel.backtests_running:
            self.refresh("Aguarde o backtest em andamento em Minha base.")
            return
        db, config = self.ui.app.db_manager, self.ui.app.config
        robots = self.ui.robots_panel.robots
        self.stop.clear()

        def check():
            if self.stop.is_set():
                raise InterruptedError("Pausado pelo usuário; retome para executar as pendentes.")

        def done(summary, error):
            self.refresh(str(error) if error else f"Execução encerrada: {Counter(summary or {})}.")

        self._background(lambda: campaign_matrix.run(db, config, self.matrix_id, robots, self.panel.tester_account,
                                                     check=check), done)
        self.refresh("Executando as pendentes com um worker…")

    def _presets(self):
        self.ui.laboratory_panel.open_campaign_presets(f"matrix:{self.matrix_id}")
