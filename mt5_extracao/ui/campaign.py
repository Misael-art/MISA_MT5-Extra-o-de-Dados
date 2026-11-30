"""Prévia consultável e retomada de uma campanha salva em Minha base."""
from collections import Counter
from datetime import datetime, timedelta
import tkinter as tk
from tkinter import ttk

from mt5_extracao.robots import campaign, catalog
from mt5_extracao.ui.theme import fmt_int, scrolled_tree


PAGE_SIZE = 100
ALL = "Todos os estados"
STATES = ("Elegível", "Pendente", "Falhou", "Concluído", "Bloqueado", "Em execução")
PLURAL = {"Elegível": "elegíveis", "Pendente": "pendentes", "Falhou": "com falha",
          "Concluído": "concluídos", "Bloqueado": "bloqueados", "Em execução": "em execução"}
RUNNABLE = frozenset(("Elegível", "Pendente", "Falhou"))


class CampaignPreview:
    def __init__(self, panel, batch_id=None):
        self.panel = panel
        self.ui = panel.ui
        self.rows, self.visible, self.offset = [], [], 0
        self.recent = {}
        self.batch_id = ""
        self.window = tk.Toplevel(self.ui.root)
        self.window.title("Prévia de elegibilidade da campanha")
        self.window.geometry("940x610")
        self.window.minsize(620, 480)
        self.window.transient(self.ui.root)

        body = ttk.Frame(self.window, padding=12)
        body.pack(fill=tk.BOTH, expand=True)
        top = ttk.Frame(body)
        top.pack(fill=tk.X)
        ttk.Label(top, text="Campanha salva").pack(side=tk.LEFT)
        self.selection = ttk.Combobox(top, width=49)
        self.selection.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=8)
        self.selection.bind("<<ComboboxSelected>>", lambda event: self._open_selected())
        self.selection.bind("<Return>", lambda event: self._open_selected())
        self.open_button = ttk.Button(top, text="Abrir", command=self._open_selected)
        self.open_button.pack(side=tk.LEFT)
        self.refresh_button = ttk.Button(top, text="Atualizar", command=self.refresh)
        self.refresh_button.pack(side=tk.LEFT, padx=(8, 0))
        self.summary = ttk.Label(body, style="Muted.TLabel", wraplength=580)
        self.summary.pack(anchor="w", pady=(8, 6))
        ttk.Label(body, text="O Strategy Tester usa o histórico do MT5. A prévia confere a base local e o ambiente.",
                  style="Muted.TLabel", wraplength=580).pack(anchor="w", pady=(0, 8))

        filters = ttk.Frame(body)
        filters.pack(fill=tk.X, pady=(0, 4))
        ttk.Label(filters, text="Estado").pack(side=tk.LEFT)
        self.state_filter = ttk.Combobox(filters, state="readonly", width=20, values=(ALL, *STATES))
        self.state_filter.set(ALL)
        self.state_filter.pack(side=tk.LEFT, padx=(8, 0))
        self.state_filter.bind("<<ComboboxSelected>>", lambda event: self._render(reset=True))
        self.presets_button = ttk.Button(filters, text="Presets no Laboratório…", command=self._presets)
        self.presets_button.pack(side=tk.RIGHT)

        frame, self.tree = scrolled_tree(body, ("Ativo", "Timeframe", "Expert / estratégia", "Motor", "Estado", "Motivo"),
                                         (100, 90, 185, 65, 100, 310), height=11, xscroll=True)
        self.tree.bind("<<TreeviewSelect>>", lambda event: self._detail())
        self.detail = ttk.Label(body, style="Muted.TLabel", wraplength=580, justify=tk.LEFT)
        self.detail.bind("<Configure>", lambda event: self.detail.configure(wraplength=max(200, event.width)))

        bottom = ttk.Frame(body)
        bottom.pack(side=tk.BOTTOM, fill=tk.X, pady=(8, 0))
        self.previous = ttk.Button(bottom, text="Anterior", command=lambda: self._page(-1))
        self.previous.pack(side=tk.LEFT)
        self.following = ttk.Button(bottom, text="Próxima", command=lambda: self._page(1))
        self.following.pack(side=tk.LEFT, padx=6)
        self.page = ttk.Label(bottom, style="Muted.TLabel")
        self.page.pack(side=tk.LEFT)
        self.run_button = ttk.Button(bottom, style="Accent.TButton", text="Executar elegíveis", command=self._run)
        self.run_button.pack(side=tk.RIGHT)
        self.detail.pack(side=tk.BOTTOM, fill=tk.X, pady=(6, 0))
        frame.pack(fill=tk.BOTH, expand=True)
        self._render(reset=True)
        self._load(batch_id, list_recent=True)

    def _open_selected(self):
        value = self.selection.get().strip()
        if value:
            self._load(self.recent.get(value, value))

    def open(self, batch_id):
        self._load(batch_id, list_recent=True)

    def refresh(self, *, error=""):
        self._load(self.batch_id or None, list_recent=True, execution_error=error)

    def _load(self, batch_id, *, list_recent=False, execution_error=""):
        db, config = self.ui.app.db_manager, self.ui.app.config
        robots = list(self.ui.robots_panel.robots)
        offline = getattr(self.ui.app, "offline", False)
        token = self.load_token = object()
        self.rows = []
        self._render(reset=True)
        self.summary.configure(text="Lendo a campanha salva…")
        for button in (self.open_button, self.refresh_button, self.run_button, self.presets_button):
            button.state(["disabled"])
        self.selection.state(["disabled"])

        def work():
            recent = campaign.recent(db) if list_recent else None
            selected = batch_id or (recent[0]["batch_id"] if recent else "")
            review = campaign.review(db, config, selected, robots, self.panel.tester_account(),
                                     offline=offline) if selected else None
            return recent, selected, review

        def done(result, error):
            if self.load_token is not token or not self.window.winfo_exists():
                return
            self.selection.state(["!disabled"])
            self.open_button.state(["!disabled"])
            self.refresh_button.state(["!disabled"])
            if error:
                self.summary.configure(text=str(error))
                return
            recent, self.batch_id, review = result
            if recent is not None:
                self.recent = {f"{datetime.fromisoformat(item['updated_at']).astimezone():%d/%m/%Y %H:%M} · {item['batch_id']}":
                               item["batch_id"] for item in recent}
                self.selection.configure(values=list(self.recent))
            self.selection.set(next((label for label, key in self.recent.items() if key == self.batch_id), self.batch_id))
            if review is None:
                self.summary.configure(text="Nenhuma campanha salva nesta base. Prepare uma prévia em Minha base.")
                return
            self.rows = review["rows"]
            self._render(reset=True)
            counts = Counter(row["state"] for row in self.rows)
            summary = " · ".join(f"{fmt_int(counts[state])} {state.lower() if counts[state] == 1 else PLURAL[state]}"
                                 for state in STATES if counts[state])
            if review["window"] is not None:
                first, end = (datetime.fromisoformat(value) for value in review["window"])
                last = end - timedelta(days=1)
                summary += f"\nJanela nativa comum de {first:%d/%m/%Y} a {last:%d/%m/%Y}."
            if review["active"]:
                summary += "\nA campanha tem um executor ativo. Atualize para consultar o andamento."
            elif execution_error or review["reason"]:
                summary += "\n" + (execution_error or review["reason"])
            self.summary.configure(text=summary)
            runnable = sum(counts[state] for state in RUNNABLE)
            resume = counts["Pendente"] or counts["Falhou"] or counts["Concluído"]
            label = "Retomar pendentes" if resume else "Executar elegíveis"
            self.run_button.configure(text=f"{label} ({fmt_int(runnable)})")
            if runnable and not review["active"] and not self.panel.backtests_running:
                self.run_button.state(["!disabled"])
            if counts["Concluído"]:
                self.presets_button.state(["!disabled"])

        self.ui.run_bg(work, done)

    def _page(self, direction):
        self.offset += direction * PAGE_SIZE
        self._render()

    def _presets(self):
        self.ui.laboratory_panel.open_campaign_presets(self.batch_id)

    def _render(self, *, reset=False):
        if reset:
            self.offset = 0
            state = self.state_filter.get()
            self.visible = self.rows if state == ALL else [row for row in self.rows if row["state"] == state]
        self.tree.delete(*self.tree.get_children())
        size = len(self.visible)
        end = min(self.offset + PAGE_SIZE, size)
        for index in range(self.offset, end):
            row = self.visible[index]
            motor = "MT5" if row["kind"] == catalog.MQL5 else "Python"
            self.tree.insert("", "end", iid=str(index), values=(
                row["symbol"], row["timeframe"], row["name"], motor, row["state"], row["reason"] or ""))
        first = self.offset + 1 if size else 0
        self.page.configure(text=f"{fmt_int(first)}–{fmt_int(end)} de {fmt_int(size)}")
        self.previous.state(["!disabled"] if self.offset else ["disabled"])
        self.following.state(["!disabled"] if end < size else ["disabled"])
        self._detail()

    def _detail(self):
        selected = self.tree.selection()
        value = ""
        if selected:
            row = self.visible[int(selected[0])]
            source = f"Derivado de {row['aggregate_from']}" if "aggregate_from" in row else "Série gravada"
            value = " · ".join(filter(None, (row["symbol"], row["timeframe"], row["name"], source, row["reason"])))
        self.detail.configure(text=value)

    def _run(self):
        if self.panel.run_campaign(self.batch_id, self.rows):
            self.run_button.state(["disabled"])
            self.summary.configure(text="Campanha em execução. Acompanhe o progresso e o cancelamento em Minha base.")
