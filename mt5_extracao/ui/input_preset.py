"""Editor de presets para Experts com inputs nativos."""
import tkinter as tk
from tkinter import ttk

from mt5_extracao.robots import controls, input_presets, operational_methods as methods
from .components import ScrollableContent


class InputPresetEditor:
    def __init__(self, parent, controller, robot, preset):
        self.robot, self.controller, self.preset = robot, controller, preset
        self.saved_inputs = robot.presets.get(preset, {})
        self.initial = controls.effective_values(robot, preset)
        self.window = tk.Toplevel(parent)
        saved = methods.saved(robot, preset)
        revision = f" · reaberto de {preset} (revisão {saved['revision']})" if saved and saved.get("revision") else ""
        self.window.title(f"Novo preset · {robot.name}{revision}")
        self.window.transient(parent)
        self.window.geometry("760x690")
        self.window.minsize(540, 450)
        from .robot_controls import _modal_when_mapped
        _modal_when_mapped(self.window)

        frame = ttk.Frame(self.window, padding=14)
        frame.pack(fill=tk.BOTH, expand=True)
        ttk.Label(frame, text="Nome do novo preset").pack(anchor="w")
        self.name = tk.StringVar()
        ttk.Entry(frame, textvariable=self.name).pack(fill=tk.X, pady=(3, 10))
        footer = ttk.Frame(frame)
        footer.pack(side=tk.BOTTOM, fill=tk.X, pady=(8, 0))
        self.status = ttk.Label(footer, style="Muted.TLabel", wraplength=640, justify="left")
        self.status.pack(fill=tk.X, pady=(0, 6))
        self.save = ttk.Button(footer, text="Salvar e aplicar", style="Accent.TButton", command=self.confirm)
        self.save.pack(side=tk.RIGHT)
        ttk.Button(footer, text="Cancelar", command=self.window.destroy).pack(side=tk.RIGHT, padx=(0, 8))
        deck = ttk.Notebook(frame)
        deck.pack(fill=tk.BOTH, expand=True)
        self.values = {}
        self._parameters(deck)
        tab = ttk.Frame(deck, padding=14)
        deck.add(tab, text="Calendário de entradas")
        self.calendar = EntryCalendarFields(tab, changed=lambda: getattr(self, "methods", None) and self.methods.refresh())
        self.calendar.set(input_presets.calendar_for(robot, preset))
        scroll = ScrollableContent(deck, self.controller.ui.theme)
        deck.insert(0, scroll, text="Métodos de entrada e saída")
        deck.select(0)
        self.methods = OperationalMethodsFields(scroll.content, robot, self.values, self.calendar,
                                                saved or methods.default_selection(robot, self.initial))

    def _parameters(self, deck):
        scroll = ScrollableContent(deck, self.controller.ui.theme)
        deck.add(scroll, text="Parâmetros do Expert")
        parent = scroll.content
        groups = {}
        for item in input_presets.editable_inputs(self.robot).values():
            group = item.group or "Parâmetros gerais"
            if group not in groups:
                box = ttk.LabelFrame(parent, text=group, padding=8)
                box.pack(fill=tk.X, padx=8, pady=5)
                box.columnconfigure(0, weight=1)
                groups[group] = box
            box = groups[group]
            row = len(box.grid_slaves()) // 2
            label = f"{item.comment}  ·  {item.name}" if item.comment else item.name
            ttk.Label(box, text=label, wraplength=410, justify="left").grid(row=row, column=0, sticky="w", pady=4)
            var = tk.StringVar(value=self.initial[item.name])
            self.values[item.name] = var
            members = input_presets.choices(self.robot, item)
            if item.type == "bool":
                widget = ttk.Combobox(box, textvariable=var, values=("true", "false"), state="readonly", width=22)
            elif members:
                if self.initial[item.name] in {str(value) for value in members.values()}:
                    var.set(next(key for key, value in members.items() if str(value) == self.initial[item.name]))
                widget = ttk.Combobox(box, textvariable=var, values=tuple(members), state="readonly", width=22)
            else:
                widget = ttk.Entry(box, textvariable=var, width=24)
            widget.grid(row=row, column=1, sticky="ew", padx=(8, 0), pady=4)

    def confirm(self):
        try:
            changes = input_presets.changed_values(self.robot, {key: var.get() for key, var in self.values.items()},
                                                   self.initial)
            values = {key: value for key, value in self.saved_inputs.items()
                      if key in input_presets.editable_inputs(self.robot)}
            values.update(changes)
            db = self.controller.ui.app.db_manager
            name, payload = input_presets.save(db, self.robot, self.name.get(), values, self.calendar.get(),
                                               self.methods.selection())
        except (TypeError, ValueError) as error:
            self.status.configure(text=str(error))
            return
        except Exception:
            self.status.configure(text="Não foi possível salvar no banco. Confira se a base permite gravação.")
            return
        self.robot.presets[name] = payload
        self.window.destroy()
        self.controller._select(self.robot, "SELETOR · preset", name)


class OperationalMethodsFields:
    """Combinação de entrada, saídas/proteções e filtros que o Expert executa no Strategy Tester."""

    def __init__(self, box, robot, values, calendar, selection):
        self.robot, self.values, self.calendar = robot, values, calendar
        self.profile = methods.profile(robot)
        self.entry = tk.StringVar(value=selection.get("entry") or "")
        self.exits = {}
        ttk.Label(box, text=f"Motor do Expert: {self.profile.engine}. Cada método mostra o estado no executor "
                            "nativo; o motivo explica o que está indisponível.", wraplength=640,
                  justify="left").pack(anchor="w")
        body = ttk.Frame(box)
        body.pack(fill=tk.BOTH, expand=True, pady=(8, 0))
        entries = ttk.LabelFrame(body, text="Entrada", padding=8)
        entries.pack(fill=tk.X, pady=4)
        for method in self.profile.slot(methods.ENTRY):
            button = ttk.Radiobutton(entries, text=method.label, value=method.key, variable=self.entry,
                                     command=self.refresh)
            button.grid(row=entries.grid_size()[1], column=0, sticky="w")
            if method.status != methods.AVAILABLE:
                button.state(["disabled"])
            self._note(entries, method, button.grid_info()["row"])
        exits = ttk.LabelFrame(body, text="Saídas e proteções", padding=8)
        exits.pack(fill=tk.X, pady=4)
        for method in self.profile.slot(methods.EXIT):
            row = exits.grid_size()[1]
            if method.optional:
                var = tk.BooleanVar(value=bool(selection.get("exits", {}).get(method.key)))
                self.exits[method.key] = var
                widget = ttk.Checkbutton(exits, text=method.label, variable=var, command=self.refresh)
            else:
                widget = ttk.Label(exits, text=("✓ " if method.status == methods.FIXED else "— ") + method.label)
            widget.grid(row=row, column=0, sticky="w")
            self._note(exits, method, row)
        filters = ttk.LabelFrame(body, text="Filtros", padding=8)
        filters.pack(fill=tk.X, pady=4)
        for method in self.profile.slot(methods.FILTER):
            widget = ttk.Checkbutton(filters, text=method.label, variable=calendar.active, command=self.refresh)
            widget.grid(row=0, column=0, sticky="w")
            if method.status != methods.AVAILABLE:
                widget.state(["disabled"])
            self._note(filters, method, 0, extra="Configure as faixas na aba Calendário de entradas.")
        if self.profile.research:
            research = ttk.LabelFrame(body, text="Capacidades de pesquisa (fora do Strategy Tester)", padding=8)
            research.pack(fill=tk.X, pady=4)
            for method in self.profile.research:
                ttk.Label(research, text=f"{method.label}: {method.reason}", wraplength=600,
                          justify="left", style="Muted.TLabel").pack(anchor="w")
        self.status = ttk.Label(body, wraplength=640, justify="left")
        self.status.pack(anchor="w", pady=(8, 0))
        for name in {p.input for m in self.profile.methods for p in m.params} | {
                m.toggle for m in self.profile.methods if m.toggle}:
            if name in values:
                values[name].trace_add("write", lambda *_: self.refresh())
        self.refresh()

    def _note(self, parent, method, row, extra=""):
        parent.columnconfigure(1, weight=1)
        if method.status == methods.UNAVAILABLE:
            text = method.reason
        else:
            names = [f"{p.input} ({p.domain})" for p in method.params]
            text = " ".join(filter(None, (method.detail, method.reason if method.status == methods.FIXED else "",
                                          ("Parâmetros: " + ", ".join(names) + ".") if names else "", extra)))
        ttk.Label(parent, text=text, style="Muted.TLabel", wraplength=430, justify="left").grid(
            row=row, column=1, sticky="w", padx=(10, 0), pady=2)

    def selection(self):
        """None quando o Expert não executa entradas automáticas: o preset guarda só os inputs."""
        if not any(m.status == methods.AVAILABLE for m in self.profile.slot(methods.ENTRY)):
            return None
        exits = {key: var.get() for key, var in self.exits.items()}
        exits.update({m.key: True for m in self.profile.slot(methods.EXIT) if m.status == methods.FIXED})
        return dict(version=methods.VERSION, entry=self.entry.get() or None, exits=exits,
                    filters={"entry_calendar": bool(self.calendar.active.get())})

    def current_values(self):
        values = {i.name: str(i.default) for i in self.robot.inputs}
        values.update({name: var.get() for name, var in self.values.items()})
        return values

    def refresh(self):
        selection = self.selection()
        if selection is None:
            self.status.configure(text="Este Expert não oferece métodos operacionais neste editor; "
                                       "o preset guarda somente os parâmetros.")
            return
        problems = methods.validate(self.robot, selection, self.current_values())
        text = ("Combinação indisponível: " + " ".join(problems) if problems else
                "Combinação válida: " + methods.describe(self.robot, selection) + ".")
        self.status.configure(text=text, style="Muted.TLabel" if not problems else "TLabel")


class EntryCalendarFields:
    def __init__(self, box, changed=lambda: None):
        self.changed = changed
        self.editable = True
        self.active = tk.BooleanVar(value=False)
        self.toggle = ttk.Checkbutton(box, text="Filtrar novas ordens pelo calendário da corretora", variable=self.active)
        self.toggle.pack(anchor="w")
        ttk.Label(box, text="Faixas de horário separadas por vírgula. Vazio permite o dia inteiro.",
                  wraplength=580).pack(anchor="w", pady=(12, 4))
        self.ranges = tk.StringVar()
        ranges = ttk.Entry(box, textvariable=self.ranges)
        ranges.pack(fill=tk.X)
        self.widgets = [ranges]
        ttk.Label(box, text="Exemplo 09:00-12:00, 14:00-16:30 ou 22:00-02:00").pack(anchor="w", pady=(4, 12))
        days = ttk.Frame(box)
        days.pack(fill=tk.X)
        self.weekdays = []
        for label in ("Seg", "Ter", "Qua", "Qui", "Sex", "Sáb", "Dom"):
            var = tk.BooleanVar(value=True)
            self.weekdays.append(var)
            widget = ttk.Checkbutton(days, text=label, variable=var)
            widget.pack(side=tk.LEFT)
            self.widgets.append(widget)
        ttk.Label(box, text="Dias do mês separados por vírgula. Vazio permite todos.",
                  wraplength=580).pack(anchor="w", pady=(12, 4))
        self.month_days = tk.StringVar()
        month_days = ttk.Entry(box, textvariable=self.month_days)
        month_days.pack(fill=tk.X)
        self.widgets.append(month_days)
        ttk.Label(box, text="Uma faixa noturna usa os dias da data em que começa. O filtro atua no envio de novas "
                            "ordens quando o preset é executado pelo aplicativo. Stops, saídas e ordens já aceitas "
                            "seguem as regras do Expert.",
                  wraplength=580, justify="left").pack(anchor="w", pady=(14, 0))
        for var in (self.active, self.ranges, self.month_days, *self.weekdays):
            var.trace_add("write", self._changed)
        self.enable(True)

    def _changed(self, *_):
        self.enable(self.editable)
        self.changed()

    def enable(self, editable):
        self.editable = editable
        self.toggle.state(["!disabled" if editable else "disabled"])
        for widget in self.widgets:
            widget.state(["!disabled" if editable and self.active.get() else "disabled"])

    def get(self):
        return (input_presets.EntryCalendar.parse(self.ranges.get(),
                (index for index, value in enumerate(self.weekdays) if value.get()), self.month_days.get())
                if self.active.get() else None)

    def set(self, calendar):
        self.ranges.set(calendar.ranges_text() if calendar else "")
        self.month_days.set(", ".join(map(str, calendar.month_days)) if calendar and len(calendar.month_days) != 31 else "")
        for index, value in enumerate(self.weekdays):
            value.set(calendar is None or index in calendar.weekdays)
        self.active.set(calendar is not None)
