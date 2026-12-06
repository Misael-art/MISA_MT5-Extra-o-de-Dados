# Diagnóstico — qualquer ativo e qualquer agente

Registrado em 05/12/2026 a partir da leitura do código em `repos/app`,
`repos/hadouken` e `repos/safety`. As três preparações foram implementadas
no mesmo dia, no App. Este texto continua sendo o registro das lacunas e o
contrato de aceite. Não houve execução em Windows nem no MetaTrader 5 real.

Módulos: `mt5_extracao/instrument_dossier.py` (sessão, apelidos e fatos de
vencimento/rolagem), `robots/agent_profile.py` com o contrato 2, e
`laboratory/ultra_evidence.py`. O contrato 1 permanece fechado. A fila P0
de 13/11/2026 não foi reordenada. Os testes sem MT5 real estão em
`tests/test_platform_prep.py`, junto das regressões de contrato, esqueleto,
catálogo Ultra, custo e especificação: 100 testes no Linux.

As ações estão em
[ROADMAP.md](../ROADMAP.md#preparação-para-qualquer-ativo-e-qualquer-agente--05122026)
e no [painel](../PLANO_DE_TRABALHO.md#diag-plataforma--ativo-e-agente-genéricos-05122026).

O produto precisa extrair qualquer símbolo que o terminal passar a oferecer e
receber qualquer Expert ou estratégia que ainda será escrito. As listas atuais
(WIN, WDO, PETR4, EURUSD e os Experts HADOUKEN já instalados) são amostras e
implementações conhecidas. Não são o universo da plataforma.

## O que já serve

- A extração, a especificação e o backtest recebem o símbolo informado.
  `mt5x extract --symbols` e `fetch_and_save_specs` não exigem um código fixo.
- Cada par símbolo/timeframe tem tabela própria (`_symbol_tables`).
- `_symbol_specs` grava ponto, dígitos, tick, lote, contrato, moeda de lucro,
  spread e swap lidos do `symbol_info`.
- O catálogo MQL5 varre `[ROBOTS] library_dirs`. Um `.mq5` novo aparece em
  `robots list` sem edição do App (`robots/catalog.py`).
- O nome portátil do preset já inclui robô, símbolo, timeframe, categoria,
  orientação, revisão e hash (`presets/names.py`).
- `analytics/instruments.py` já tem fatos de especificação, ajuste, vencimento,
  rolagem, universo e série, com vigência e conhecimento separados.
- `ExternalDataSource` é a porta de uma fonte M1 externa. O CSV por símbolo
  já segue essa porta.
- O Python não envia ordens. Isso permanece.

## Lacunas do ativo

Um símbolo novo entra na extração como texto. Sessão, identidade, custo e
modo de conta continuam globais ou escritos para a amostra atual.

| Leitura de hoje | Onde | Consequência para um ativo futuro |
|---|---|---|
| Pregão único 09:00–18:30 | `[APP] session_start/end` em `bootstrap/config_builder.py`, consumido por `data_quality.py`, `historical_extractor.py`, `strategies/asset_screener.py` e `ui/analysis.py` | Forex, cripto e futuros fora dessa janela são julgados com um horário só. |
| Autocorreção fixa | `mt5_connector.auto_correct_symbol` | O remapeamento conhece WIN, DOL e IND e ainda tenta o sufixo `USD`. Outro contínuo ou sufixo de corretora não tem tabela. |
| Especificação curta | `_symbol_specs` em `database_manager.py` | Filling, margem, moedas de base e de margem, vencimento e modo de negociação ficam de fora. `analytics/calendar.symbol_info_snapshot` já lê parte disso e não alimenta o backtest. |
| Fato de especificação fechado | `analytics/instruments.py` | A especificação histórica só aceita `SPEC_FIELDS` mais `spread_profile`. Sessão e filling não cabem no fato. |
| Calendário inferido | `analytics/calendar.py`, buraco de 60 min na M1 | Pausa de leilão ou intervalo vira outra sessão. A grade semanal do terminal não entra por este módulo. |
| Um relógio por banco | `database_manager`: `time_basis` e `broker_timezone` | Duas corretoras, ou o mesmo ativo com outro relógio, não compartilham o arquivo. |
| Spread por hora UTC | `strategies/specs.spread_profile` | A hora do custo não é a hora da sessão do instrumento. |
| Vencimento de exemplo | `market_data_analyzer.py` | WIN, DOL e IND com datas de 2025 e sessão B3 fixa. É um segundo modelo, paralelo aos fatos de instrumento. |
| Replay em hedging e dia UTC | `composition/ultra.py`; `laboratory/ultra_catalog.py` marca `market_account_modes: ["hedging"]` | Netting e exchange não herdam esse replay. O bloqueio já está na fila de 13/11/2026. |
| Amostra de interface | `config/default_symbols.json` e o fallback em `app.py` | WIN$N, WDO$N, EURUSD, PETR4 e AAPL ilustram a tela. Não definem o universo. |

Extrair um vencimento como `WINZ26` cria outra tabela. A série contínua, com
rolagem documentada, não nasce dessa extração. O papel `series` já existe no
fato de instrumento e ainda não é o identificador que a extração usa.

## Lacunas do agente

O catálogo enxerga o arquivo. Os portões seguintes reconhecem uma lista de
nomes. Estratégia Python fora de `strategies/__init__.py` `REGISTRY` não existe
para backtest, composição nem laboratório. Expert fora dos mapas abaixo é
listado e fica sem preset, campanha ou Ultra.

Allowlist do preset nativo (`presets/__init__.py`, `NATIVE_PRESET_KEYS`):

- `mql5:hdk_s09_referencia`
- `mql5:hdk_pullback_nativo`
- `mql5:hdk_stochema9`
- `mql5:hdk_vwapbands`
- `mql5:hdk_madrid`
- `mql5:hdk_hahilo`
- `mql5:hdk_superatrtriplo`

BbRsi, Donchian, EmaAtr, Orb, Squeeze e o Pullback de pasta usam outro caminho.
O livro Ultra que emite sinal é menor ainda (`laboratory/ultra.py`):

`SIGNALS = ("donchian", "s09_reference", "pattern_definition")`.

Em `laboratory/ultra_catalog.py`, `full_reference_execution` está falso para
todas as estratégias do catálogo. A evidência citada em `EVIDENCE` cobre
Donchian e S09 em fita sintética M1, mais um subconjunto de padrão. O escopo
dos demais é `eurusd_m1_tester` ou `missing`.

Cadeia que um Expert novo atravessa hoje:

1. `robots/operational_methods.py` só reconhece o include `HDK_StrategyRobot.mqh`
   e as funções `StrategySignal` e `StrategyRules`. Outro motor volta como
   "sem estratégia". Limite, stop e gradiente linear permanecem indisponíveis
   nesse motor.
2. `robots/campaign_matrix.py` exige esse motor e desvia quem está em
   `NATIVE_PRESET_KEYS` para o pacote manual.
3. A mesma allowlist fecha a interface e o workflow de preset. Estar nela não
   compila sozinho. Fora dela, o preset revisado não abre.
4. `composition/adapter.py` declara o adaptador nativo genérico indisponível.
   Cada estratégia ganhou módulo e leitor de diário próprios
   (`composition/*_native.py`, `presets/*_events.py`).
5. `composition/registry.py` fecha `STRATEGY_PARAMETERS` e `MODULE_PARAMETERS`.
   Parâmetro novo é edição desse dicionário.
6. `robots/contract.py`, contrato versão 1, recusa campo desconhecido no
   `robot.json`. Uma capacidade nova quebra a validação.
7. `mt5x robots new` (`robots/scaffold.py` e `robots/templates/robot.json.tmpl`)
   gera o esqueleto da Safety, sem perfil que o operacional saiba ler.
8. `laboratory/ultra_catalog.py` repete os nomes em `DETAILS`, `MARKET_NATIVE`
   e `EVIDENCE`. Estratégia sem essas entradas sai com `ultra_scope: "missing"`.

A categoria Ultra existe em `presets/names.py`. O arquivo `.set` exportável
nasce para Default e Manual. Ultra, no código de execução, é a família
`robots/templates/Ultra*.mq5.tmpl` e os módulos `robots/ultra_*`.

## Ações de preparação

As três ações abaixo são a preparação. Nenhum símbolo de outra classe e
nenhum agente fora das listas atuais devem ser tratados como integrados antes
delas. A fila P0 de 13/11/2026 (E14, IND, SA) continua na frente quando
compartilhar arquivo ou resultado. A implementação está nos módulos citados no topo.

### PREP-INS-01 — Dossiê do instrumento

Dono: Dados. Um registro por símbolo, lido pela qualidade, pelo extrator, pela
triagem, pelo backtest, pelo preset e pela campanha.

O registro reúne identidade da corretora (símbolo e servidor), sessão própria,
filling, margem, moedas, vencimento e rolagem. A sessão 09:00–18:30 permanece
apenas como fallback do símbolo que ainda não tem sessão. Apelidos de
corretora ficam em dado versionado. O mapa WIN/DOL/IND do conector deixa de
ser o único caminho. `market_data_analyzer.py` deixa de ser fonte de
vencimento. Schema aditivo: base antiga abre. Um banco continua com um
`time_basis`; misturar relógio exige arquivo ou fonte separados, com recusa
explícita.

Aceite conferido sem MT5 real: símbolo com sessão
própria, símbolo sem sessão usando o fallback, apelido novo sem edição de
código, especificação antiga ainda carregável e vencimento/rolagem gravados
como fato. A hora do spread calibrado acompanha o relógio declarado da base.

### PREP-AGN-01 — Perfil do agente

Dono: SDK e Robôs. O robô declara motor, entradas, saídas, filtros e papéis
de input. Contrato versão 1 continua válido e fechado. A versão seguinte
acrescenta o perfil e convive com os `robot.json` atuais.

`operational_methods`, campanha, preset e catálogo Ultra leem o perfil.
`NATIVE_PRESET_KEYS` e o reconhecimento de `HDK_StrategyRobot` cobrem os
Experts já instalados como implementação conhecida. Um agente com perfil
declarado e adaptador presente segue o mesmo percurso. Um agente sem perfil
permanece no caminho atual, com o motivo visível. `robots new` grava o perfil
mínimo, inclusive quando ainda não há sinal e o robô não opera.

Aceite conferido sem MT5 real: um Expert de teste, com motor diferente do
`HDK_StrategyRobot`, é recusado com motivo enquanto não declara perfil; ao
declarar perfil e adaptador, entra em catálogo, preset e campanha sem nova
chave manual. Os sete Experts da allowlist atual continuam operando. O Python
continua sem `order_send`.

### PREP-ULT-01 — Ultra por tríade

Dono: Presets e Laboratório. Depende de PREP-INS-01 e PREP-AGN-01.

Ultra é categoria de preset com evidência de uma tríade: robô, símbolo e
timeframe, mais o modo de conta (hedging, netting ou exchange) e o custo
usado. Sem essa evidência o catálogo diz "sem evidência". Número de outro
símbolo, de outra corretora ou da fita sintética não preenche a tríade.
`SIGNALS`, `DETAILS` e `EVIDENCE` deixam de conceder suporte por nome.

Aceite conferido sem MT5 real: Donchian e S09 permanecem com a evidência
sintética M1 que já têm, rotulada como tal. Um par robô/símbolo sem passe
aparece como sem evidência. A exportação Ultra não nasce para uma tríade
sem esse registro. Nenhum Expert atual passa a "cobertura completa" por
causa desta ação.

## Fora deste diagnóstico

- O combo dinâmico do Ultra, com cinco agentes para implementação, está em
  [COMBO_ULTRA_AGENTES_20261205](COMBO_ULTRA_AGENTES_20261205.md).
- Uma leitura posterior do laboratório, não definitiva, está em
  [ESTUDO_LAB_FILTRO_20261206](ESTUDO_LAB_FILTRO_20261206.md). Outro agente
  pode explorar as mesmas funções.
- Não promove a fila P0, não escolhe implementação pelo lucro de backtest e
  não autoriza conta real.
- Não adiciona símbolo, Expert, fonte de dados nem adaptador.
- Não cria segundo motor de extração, cache, scheduler ou executor.
- A interface de Ativos não foi exercitada nesta leitura. Falta confirmar se
  o Market Watch inteiro aparece sem cair na lista de exemplo.
