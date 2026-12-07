"""Prévia, preparo e execução da campanha operacional de Minha base."""
from collections import Counter
from itertools import islice
import threading
import tkinter as tk
from tkinter import ttk

from mt5_extracao.robots import campaign_matrix, input_presets
from mt5_extracao.ui.theme import fmt_int, scrolled_tree


class CampaignMatrixWindow:
    def __init__(self, panel, matrix_id):
        self.panel, self.ui, self.matrix_id = panel, panel.ui, matrix_id
        self.stop = threading.Event()
        self.worker = None
        self.window = tk.Toplevel(self.ui.root)
        self.window.title(f"Campanha operacional · {matrix_id}")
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
        frame, self.states = scrolled_tree(tabs, ("Ativo", "Expert", "Período", "Braço", "Entrada", "Saídas",
                                                 "Parâmetros alterados", "Estado", "Motivo"),
                                           (90, 125, 65, 130, 135, 185, 165, 95, 330), height=12, xscroll=True)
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
        offline = getattr(self.ui.app, "offline", False)
        manifest = campaign_matrix.load(db, self.matrix_id)
        combos = manifest["combinations"]
        started = any(combo.get("batch_id") for combo in combos)
        prepared = bool(combos) and all(combo.get("batch_id") for combo in combos)
        state = (campaign_matrix.status(db, config, self.matrix_id, robots, self.panel.tester_account(), offline=offline)
                 if started else None)
        eligible = [e for e in manifest["experts"] if e["eligible"]]
        counts = state["counts"] if state else {}
        text = (f"{fmt_int(manifest['planned'])} teste(s) previstos · {len(manifest['series'])} série(s) nativas de "
                f"{', '.join(manifest['symbols'])} · {len(eligible)} Expert(s) elegível(is) · "
                f"{len(manifest['combinations'])} combinação(ões) · grade {manifest['grid']['source']}.")
        if state:
            text += " Estado: " + ", ".join(f"{k} {fmt_int(v)}" for k, v in sorted(counts.items())) + "."
            if state["scope_complete"] and manifest["pending"]:
                text += " Lotes encerrados. Ainda há definições de cobertura pendentes."
        if "design" in manifest:
            progress = (state or {}).get("passes") or {"attempts": 0, "new_passes": manifest["planned"]}
            text += (f" {progress['attempts']}/{manifest['max_attempts']} tentativa(s) · "
                     f"{progress['new_passes']} passe(s) a executar · um worker.")
        if manifest["planned"] > 2000:
            text += " A tabela mostra as primeiras 2.000 linhas; exporte a prévia pela CLI para consultar todas."
        self.summary.configure(text=text)
        windows = manifest.get("windows") or []
        window = "; ".join(f"{w['start']} a {w['end']} ({w['combinations']} combinação(ões))" if w["start"] else
                           w.get("reason", "") for w in windows) or "definida ao preparar os lotes"
        messages = [note, manifest.get("preparation_blocker"), f"Janela comum: {window}."]
        if manifest.get("results_destination"):
            messages.extend((f"Resultados em {manifest['results_destination']}.", manifest["reuse_reason"]))
        messages.extend(f"{e['name']} — {e['reason']}" for e in manifest["experts"] if not e["eligible"])
        self.detail.configure(text=" ".join(filter(None, messages)))
        self.states.delete(*self.states.get_children())
        names = {e["robot"]: e["name"] for e in manifest["experts"]}
        rows = state["rows"] if state else campaign_matrix.planned_rows(manifest)
        by_combo = {(combo["robot"], combo["id"]): combo for combo in combos}
        for index, row in enumerate(islice(rows, 2000)):
            combo = by_combo[(row["robot"], row["combo"])]
            exits = ", ".join(key for key, enabled in combo["exits"].items() if enabled)
            params = ", ".join(f"{name}={value}" for name, value in combo["values"].items())
            if combo.get("entry_calendar"):
                cal = input_presets.EntryCalendar.from_dict(combo["entry_calendar"])
                hours = cal.ranges_text() or "Dia inteiro"
                weekdays = "/".join(("Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom")[day] for day in cal.weekdays)
                month_days = "todos" if len(cal.month_days) == 31 else ", ".join(map(str, cal.month_days))
                calendar = f"Calendário · {hours} · {weekdays} · dias {month_days}"
                params = f"{params} · {calendar}" if params else calendar
            self.states.insert("", tk.END, iid=str(index), values=(
                row["symbol"], names.get(row["robot"], row["robot"]), row["timeframe"], row.get("description", ""),
                combo["entry"], exits, params, row["state"], row.get("reason", "")))
        self.exclusions.delete(*self.exclusions.get_children())
        for index, row in enumerate(manifest["excluded"]):
            self.exclusions.insert("", tk.END, iid=str(index), values=(names.get(row["robot"], row["robot"]),
                                   row["dimension"], row["label"], row["reason"]))
        self.pending.delete(*self.pending.get_children())
        for index, row in enumerate(manifest["pending"]):
            missing = row.get("uncovered_series")
            reason = row["reason"] + (f" Séries sem variante aprovada: {fmt_int(missing)}." if missing else "")
            self.pending.insert("", tk.END, iid=str(index), values=(names.get(row["robot"], row["robot"]), row["label"],
                                ", ".join(row.get("parameters", [])), reason))
        busy = self._busy()
        blocked = manifest.get("preparation_blocker")
        self.prepare_button.state(["disabled"] if busy or prepared or blocked else ["!disabled"])
        self.run_button.state(["disabled"] if busy or not prepared or offline or blocked else ["!disabled"])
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
