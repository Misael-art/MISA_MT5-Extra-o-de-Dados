"""Visões de presets do Laboratório (robô, ativo, Ultra e carteira parcial), a partir de uma campanha salva."""
from datetime import datetime, timedelta
import json
import tkinter as tk
from tkinter import filedialog, ttk

from mt5_extracao import timeframes
from mt5_extracao.laboratory import campaign_heatmap, campaign_presets
from mt5_extracao.robots import campaign
from mt5_extracao.trade_analytics.aggregate import DAY_NAMES
from mt5_extracao.ui.theme import fmt_num, scrolled_tree
from mt5_extracao.ui.campaign_comparison import ComparisonView
from mt5_extracao.ui.campaign_heatmap import CampaignHeatmap


STATUSES = {
    "confirmado_na_reserva": "Confirmado na reserva",
    "reprovado_na_reserva": "Reprovado na reserva",
    "sem_candidato": "Sem candidato com amostra e lucro",
    "pesquisa_confirmada": "Carteira confirmada no estudo",
    "sem_ultra_confirmado": "Sem Ultra Preset confirmado",
    "carteira_parcial": "Carteira parcial em construção",
    "carteira_confirmada_no_estudo": "Carteira confirmada no estudo",
    "carteira_reprovada": "Carteira reprovada",
    "sem_carteira": "Sem carteira: faltam dois robôs validados",
}


MATRIX = "matrix:"
LEGEND = ("Do melhor para o pior. Verde forte: melhor do ativo · verde: preset escolhido do robô · "
          "azul: melhor do timeframe · cinza: sem operações.")
# Ordem das linhas: o preset escolhido, os líderes por timeframe e, depois, o critério de seleção (procura).
TIERS = {"confirmado_na_reserva": 0, "reprovado_na_reserva": 1, "sem_candidato": 2}


def _tint(color, base, share):
    """Mistura `share` de `color` sobre `base` (cores #rrggbb), para fundos suaves de destaque."""
    mix = (round(int(color[i:i + 2], 16) * share + int(base[i:i + 2], 16) * (1 - share)) for i in (1, 3, 5))
    return "#" + "".join(f"{value:02x}" for value in mix)


class CampaignPresets:
    def __init__(self, panel, batch_id=None, *, symbol=None, heatmap=False):
        self.ui = panel.ui
        self.report, self.request = None, None
        robots = getattr(getattr(self.ui, "robots_panel", None), "robots", ())
        self.campaigns, self.names = {}, {r.key: r.name for r in robots}
        self.window = tk.Toplevel(self.ui.root)
        self.window.title("Presets da campanha")
        self.window.transient(self.ui.root)
        self.window.geometry("1100x720")
        self.window.minsize(700, 540)
        body = ttk.Frame(self.window, padding=12)
        body.pack(fill=tk.BOTH, expand=True)
        selection = ttk.Frame(body)
        selection.pack(fill=tk.X)
        self.campaign = self._selector(selection, "Campanha", self._load_assets)
        self.asset = self._selector(selection, "Ativo", self._build)
        self.save = ttk.Button(selection, text="Exportar as visões", command=self._save, state="disabled")
        self.save.pack(side=tk.RIGHT, padx=(8, 0))
        comparison = ttk.Frame(body)
        comparison.pack(fill=tk.X, pady=(8, 0))
        self.scope = self._selector(comparison, "Grupo comparável", self._render)
        self.note = ttk.Label(body, style="Muted.TLabel", justify=tk.LEFT)
        self.note.pack(fill=tk.X, pady=8)
        body.bind("<Configure>", lambda event: self.note.configure(wraplength=max(460, event.width - 30)))
        self.tabs = ttk.Notebook(body, style="Compact.TNotebook")
        self.tabs.pack(fill=tk.BOTH, expand=True)
        self.tables, self.summaries = {}, {}
        self._tab("robot", "Melhor preset por robô",
                  ("Robô", "TF", "Preset", "Histórico", "Procura", "Validação", "Reserva", "Estado"),
                  (144, 55, 123, 91, 92, 92, 92, 198))
        self._tab("asset", "Melhor preset por ativo",
                  ("Robô", "TF", "Preset", "Histórico", "Procura", "Validação", "Reserva", "Estado"),
                  (144, 55, 123, 91, 92, 92, 92, 198))
        self._tab("ultra", "Ultra Preset",
                  ("Dia", "Hora da entrada", "Direção", "Padrão", "Robô", "TF", "Configuração",
                   "Prioridade", "Validação", "Reserva"),
                  (57, 115, 83, 125, 140, 55, 134, 77, 115, 105))
        self._tab("portfolio", "Carteira parcial",
                  ("Robô", "TF", "Configuração", "Risco", "Procura", "Validação", "Reserva", "Isolado na reserva"),
                  (144, 55, 160, 60, 92, 92, 92, 130))
        self.comparison = ComparisonView(self.tabs, self.ui, self.names)
        self.tabs.add(self.comparison.frame, text="Comparativo")
        map_frame = self.map_frame = ttk.Frame(self.tabs, padding=8)
        self.tabs.add(map_frame, text="Mapa de calor")
        self.heatmap = CampaignHeatmap(map_frame, self.ui, self.names, self._detail_text)
        detail = ttk.Frame(body)
        detail.pack(fill=tk.X, pady=(8, 0))
        self.details = tk.Text(detail, height=5, wrap="word", state="disabled", relief="flat", font="TkDefaultFont")
        scrollbar = ttk.Scrollbar(detail, command=self.details.yview)
        self.details.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        self.details.pack(side=tk.LEFT, fill=tk.X, expand=True)
        self.open(batch_id, symbol=symbol, heatmap=heatmap)

    def _selector(self, parent, label, on_change):
        box = ttk.Combobox(parent, state="readonly", width=18 if label == "Ativo" else 49)
        ttk.Label(parent, text=label).pack(side=tk.LEFT, padx=(0, 5))
        box.pack(side=tk.LEFT, fill=tk.X, expand=(label != "Ativo"), padx=(0, 8))
        box.bind("<<ComboboxSelected>>", lambda event: on_change())
        return box

    def _tab(self, key, title, columns, widths):
        tab = ttk.Frame(self.tabs, padding=8)
        self.tabs.add(tab, text=title)
        label = ttk.Label(tab, style="Muted.TLabel", justify=tk.LEFT, wraplength=640)
        label.pack(fill=tk.X, pady=(0, 6))
        tab.bind("<Configure>", lambda event: label.configure(wraplength=max(420, event.width - 20)))
        frame, tree = scrolled_tree(tab, columns, widths, height=9, xscroll=True)
        frame.pack(fill=tk.BOTH, expand=True)
        tree.bind("<<TreeviewSelect>>", lambda event: self._detail(tree))
        if key == "robot":
            # Uma linha por robô (o preset escolhido), que abre os demais testes dele.
            tree.configure(show=("tree", "headings"))
            tree.column("#0", width=26, minwidth=26, stretch=False)
        c, bold = self.ui.theme.colors, self.ui.theme.font_bold
        tree.tag_configure("best", background=_tint(c["good"], c["surface"], .26), font=bold)
        tree.tag_configure("leader", background=_tint(c["good"], c["surface"], .12), font=bold)
        tree.tag_configure("timeframe", background=c["select"])
        tree.tag_configure("empty", foreground=c["muted"])
        self.tables[key], self.summaries[key] = tree, label

    def alive(self):
        return bool(self.window.winfo_exists())

    def open(self, batch_id=None, *, symbol=None, heatmap=False):
        self.window.lift()
        self.window.title(f"Dashboard do ativo · {symbol}" if symbol and heatmap else "Presets da campanha")
        self.preferred_asset = symbol
        self.tabs.select(self.map_frame if heatmap else 0)
        self._clear("Lendo campanhas salvas…")

        def done(rows, error):
            if error:
                self.note.configure(text=str(error))
                return
            self.campaigns = {(f"Matriz completa · {datetime.fromisoformat(row['updated_at']).astimezone():%d/%m/%Y %H:%M}"
                               f" · {row['batch_id'][len(MATRIX):]}" if row["batch_id"].startswith(MATRIX) else
                               f"{datetime.fromisoformat(row['updated_at']).astimezone():%d/%m/%Y %H:%M} · {row['batch_id']}"):
                              row["batch_id"] for row in rows}
            if batch_id and batch_id not in self.campaigns.values():
                self.campaigns[batch_id] = batch_id
            self.campaign.configure(values=list(self.campaigns))
            label = next((key for key, value in self.campaigns.items() if value == batch_id), next(iter(self.campaigns), ""))
            self.campaign.set(label)
            self._load_assets()

        def recent():
            from mt5_extracao.robots import campaign_matrix
            db = self.ui.app.db_manager
            matrices = [dict(batch_id=f"{MATRIX}{row['matrix_id']}", updated_at=row["updated_at"])
                        for row in campaign_matrix.recent(db)]
            return matrices + campaign.recent(db, symbol=symbol)

        self._run(recent, done)

    def _run(self, work, done):
        token = self.request = object()

        def current(result, error):
            if self.alive() and self.request is token:
                done(result, error)

        self.ui.run_bg(work, current)

    def _clear(self, note):
        self.save.state(["disabled"])
        self.report = None
        self.scope.set("")
        self.scope.configure(values=[])
        self.note.configure(text=note)
        self._clear_tables()
        self.heatmap.set_group(None)
        self.comparison.set_group(None)

    def _clear_tables(self):
        self.row_candidates = {}
        for key, tree in self.tables.items():
            tree.delete(*tree.get_children())
            self.summaries[key].configure(text="")
        self._detail_text("")

    def _load_assets(self):
        previous = self.preferred_asset or self.asset.get()
        self.asset.set("")
        self.asset.configure(values=[])
        batch_id = self.campaigns.get(self.campaign.get())
        empty = (f"Não há campanha salva para {self.preferred_asset}." if self.preferred_asset else
                 "Prepare uma campanha em Minha base para ver os presets.")
        self._clear("Lendo ativos da campanha…" if batch_id else empty)
        if not batch_id:
            return

        def done(values, error):
            if error or not values:
                self.note.configure(text=str(error or "A campanha está sem ativos."))
                return
            self.asset.configure(values=values)
            self.asset.set(previous if previous in values else values[0])
            self._build()

        def assets():
            if batch_id.startswith(MATRIX):
                from mt5_extracao.robots import campaign_matrix
                return campaign_matrix.load(self.ui.app.db_manager, batch_id[len(MATRIX):])["symbols"]
            return campaign_presets.assets(self.ui.app.db_manager, batch_id)

        self._run(assets, done)

    def _build(self):
        batch_id, symbol = self.campaigns.get(self.campaign.get()), self.asset.get()
        if not batch_id or not symbol:
            return
        self._clear("Conferindo as tentativas e calculando as visões…")

        def done(report, error):
            if error:
                self.note.configure(text=str(error))
                return
            self.report = report
            self.save.state(["!disabled"])
            labels = [self._group_label(group, index) for index, group in enumerate(report["groups"], start=1)]
            self.scope.configure(values=labels)
            if labels:
                self.scope.current(0)
            self._render()

        def build():
            db, config = self.ui.app.db_manager, self.ui.app.config
            if batch_id.startswith(MATRIX):
                return campaign_presets.build_matrix(db, config, batch_id[len(MATRIX):], symbol)
            return campaign_presets.build(db, config, batch_id, symbol)

        self._run(build, done)

    @staticmethod
    def _group_label(group, index):
        start = datetime.fromisoformat(group["start"])
        end = datetime.fromisoformat(group["end"]) - timedelta(microseconds=1)
        return f"{index}. {group['engine']} · {start:%d/%m/%Y} a {end:%d/%m/%Y} · {group['currency']}"

    def _render(self):
        self._clear_tables()
        if self.report is None:
            return
        report = self.report
        finished = report["coverage"].get("concluído", 0)
        index = self.scope.current()
        if index < 0:
            self.note.configure(text=f"{report['asset']} · {finished}/{report['planned']} testes concluídos · "
                                     "Nenhuma tentativa com janela, parâmetros e livro conciliados.")
            return
        group = report["groups"][index]
        self.heatmap.set_group(group)
        self.comparison.set_group(group)
        options = {item["run_id"]: item for item in group["candidates"]}
        first, second = (datetime.fromisoformat(value) for value in group["cut_points"])
        self.note.configure(text=(f"{report['asset']} · {finished}/{report['eligible']} testes elegíveis concluídos · "
                                  f"{len(group['by_robot'])}/{len(report['planned_robots'])} robôs e {len(options)} testes "
                                  f"neste grupo · {len(report['excluded'])} tentativas sem evidência válida.\n"
                                  f"Validação desde {first:%d/%m/%Y} e reserva desde {second:%d/%m/%Y}. "
                                  f"Mínimo de {report['min_trades_per_segment']} operações por etapa."))
        self.summaries["robot"].configure(text="Cada robô tem sua própria seleção de preset e timeframe; abra a "
                                               "linha do robô para ver todos os testes dele. " + LEGEND)
        best = group["by_asset"]["leader"]

        def strength(view):
            top = options[self._ordered(view, options)[0]] if view["ranking"] else None
            return TIERS.get(view["status"], 3), -(top["metrics"]["search"]["net"] if top else float("-inf"))
        for view in sorted(group["by_robot"].values(), key=strength):
            self._rank_rows("robot", view, options, best)
        self.summaries["asset"].configure(text=f"{STATUSES[group['by_asset']['status']]}. {LEGEND}")
        chosen = {view["leader"] for view in group["by_robot"].values() if view["leader"]}
        self._rank_rows("asset", group["by_asset"], options, best, chosen)
        ultra = group["ultra"]
        result = ultra["measures"]["holdout"]
        patterns = ultra["pattern_coverage"]
        baseline = options.get(ultra["static_baseline"])
        comparison = (f"Referência estática · {self._name(baseline)} {baseline['timeframe']} · "
                      f"{baseline['configuration']}.") if baseline else "Sem referência estática validada."
        self.summaries["ultra"].configure(text="\n".join((
            f"{STATUSES[ultra['status']]} · Reserva com {result['n']} operações e resultado líquido {fmt_num(result['net'])}.",
            comparison, *ultra["reasons"], f"Simulação do livro com posição única. Padrão registrado em {patterns['tagged']} de "
                               f"{patterns['total']} operações.")))
        for rule in ultra["rules"]:
            for priority, option in enumerate(rule["options"], start=1):
                item = options[option["run_id"]]
                hour = rule["hour_start"]
                values = (DAY_NAMES[rule["weekday"]], f"{hour:02d}h–{hour + ultra['period_hours']:02d}h",
                          "Compra" if rule["direction"] == 1 else "Venda", rule["entry_pattern"] or "Sem registro",
                          self._name(item), item["timeframe"], item["configuration"], priority,
                          fmt_num(option["validation"]["net"]), fmt_num(option["holdout"]["net"]))
                self._row("ultra", item, values)

        portfolio = group.get("portfolio")
        if portfolio:
            self._render_portfolio(portfolio, options)

    def _render_portfolio(self, portfolio, options):
        measure = lambda m: f"{fmt_num(m['net'])} ({m['n']})"
        periods = " · ".join(f"{label} {measure(portfolio['measures'][name])}" for label, name in
                             zip(("Procura", "Validação", "Reserva"), campaign_presets.PERIODS))
        dd = fmt_num(portfolio["full"]["max_drawdown_pct"] * 100, suffix="%")
        self.summaries["portfolio"].configure(text="\n".join((
            f"{STATUSES[portfolio['status']]} · {len(portfolio['members'])} robô(s) na mesma conta · "
            f"total {measure(portfolio['full'])} · queda máxima {dd}.",
            periods,
            f"Teto de risco aberto {fmt_num(portfolio['cap_pct'])}% · {portfolio['opened_together']} entradas com outra "
            f"posição aberta · {portfolio['blocked_by_cap']} bloqueadas pelo teto · até "
            f"{portfolio['max_open_positions']} posições juntas.",
            *portfolio["reasons"],
            f"Membros escolhidos pela procura e validação; a reserva só mede. Confirmação no Tester: "
            f"{portfolio['tester_confirmation']}.")))
        for ident in portfolio["members"]:
            item = options[ident]
            share = portfolio["contribution"][ident]
            self._row("portfolio", item, (self._name(item), item["timeframe"], item["configuration"],
                                          fmt_num(portfolio["risk_pct"][ident], suffix="%"),
                                          *(fmt_num(share[name]) for name in campaign_presets.PERIODS),
                                          measure(item["metrics"]["holdout"])))

    def _name(self, item):
        return self.names.get(item["robot"], item["robot"].split(":", 1)[-1])

    @staticmethod
    def _ordered(view, options, chosen=()):
        """O escolhido, os escolhidos dos robôs e líderes confirmados, os demais líderes e o resto pela procura."""
        ranking = {ident: index for index, ident in enumerate(view["ranking"])}
        leaders = {item["leader"]: item["status"] for item in view.get("by_timeframe", {}).values() if item.get("leader")}

        def order(ident):
            tier = (0 if ident == view["leader"] else 1 if ident in chosen or
                    leaders.get(ident) == "confirmado_na_reserva" else
                    2 if ident in leaders else 3 if options[ident]["trades"] else 4)
            return tier, ranking[ident]
        return sorted(view["ranking"], key=order)

    def _rank_rows(self, table, view, options, best=None, chosen=()):
        """Linhas do melhor para o pior: o preset escolhido, os líderes por timeframe e o restante pela procura.

        Na aba por robô a primeira linha resume o robô e abre os demais testes dele; `chosen` destaca, na aba por
        ativo, o preset escolhido de cada robô.
        """
        timing = view.get("by_timeframe", {})
        parent = ""
        for ident in self._ordered(view, options, chosen):
            item = options[ident]
            measures = [f"{fmt_num(measure['net'])} ({measure['n']})"
                        for measure in (item["full"], *(item["metrics"][name] for name in campaign_presets.PERIODS))]
            frame = timing.get(item["timeframe"], {})
            status, tag = ("Avaliado", "") if item["trades"] else ("Sem operações", "empty")
            if ident == view["leader"]:
                status, tag = STATUSES[view["status"]], "leader"
            elif ident == frame.get("leader"):
                status = "TF confirmado" if frame["status"] == "confirmado_na_reserva" else "TF reprovado na reserva"
                tag = "timeframe"
            elif ident == frame.get("historical_leader"):
                status = "Líder histórico do TF"
            elif ident == view["historical_leader"]:
                status = "Líder histórico"
            if ident in chosen and ident != view["leader"]:
                status, tag = "Escolhido do robô", "leader"
            if ident == best:
                status, tag = f"Melhor do ativo · {status[0].lower()}{status[1:]}", "best"
            values = (self._name(item), item["timeframe"], item["configuration"], *measures, status)
            row = self._row(table, item, values, tag, parent)
            if table == "robot" and not parent:
                parent = row

    def _row(self, table, item, values, tag="", parent=""):
        tree = self.tables[table]
        identifier = tree.insert(parent, "end", values=values, tags=(tag,) if tag else ())
        self.row_candidates[tree, identifier] = item
        return identifier

    def _detail(self, tree):
        selected = tree.selection()
        item = self.row_candidates.get((tree, selected[0])) if selected else None
        if item:
            dd = fmt_num(item["full"]["max_drawdown_pct"] * 100, suffix="%")
            route = item["route"]
            labels = [f"{campaign_heatmap.AXES[key]} " + ("ativado" if route[key] else "desativado")
                      for key in ("gradient", "trailing", "target") if route[key] is not None]
            if route["order"]:
                labels.append(f"Tipo de ordem {route['order']}")
            evidence = ("\nConfiguração operacional · " + " · ".join(labels)) if labels else ""
            self._detail_text(f"{self._name(item)} · {item['timeframe']} · {item['input_source']} · "
                              f"Queda histórica {dd}{evidence}\n"
                              + json.dumps(item["parameters"], indent=2, ensure_ascii=False))

    def _detail_text(self, value):
        self.details.configure(state="normal")
        self.details.delete("1.0", "end")
        self.details.insert("1.0", value)
        self.details.configure(state="disabled")

    def _save(self):
        path = filedialog.asksaveasfilename(parent=self.window, defaultextension=".json",
                                           initialfile=f"{self.report['asset']}-presets.json",
                                           filetypes=(("Relatório de presets", "*.json"),))
        if path:
            try:
                campaign_presets.write(path, self.report)
            except OSError as error:
                self.note.configure(text=f"A exportação não foi gravada. Escolha um novo arquivo. {error}")
            else:
                self.note.configure(text=f"As visões foram exportadas em {path}.")
