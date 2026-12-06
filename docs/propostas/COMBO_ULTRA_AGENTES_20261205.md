# Combo dinâmico do Ultra — agentes para implementação

Registrado em 05/12/2026. O código correspondente está no App desde a mesma
data. **Este documento continua sendo o contrato e não altera runtime por
si só.** O teste focado `tests/test_combo_agents.py` ainda não foi executado
neste host. A fila está em
[ROADMAP.md](../ROADMAP.md#combo-dinâmico-do-ultra--agentes-para-implementação--05122026)
e no [painel](../PLANO_DE_TRABALHO.md#combo-ultra--agentes-para-implementação-05122026).

O livro atual repete a mesma decisão. As estratégias Python em
`strategies/__init__.py` (`ema_atr`, `donchian`, `orb`, `squeeze`,
`s09_reference`, `madrid`, `ha_hilo`, `pullback`) e o Super ATR são tendência
por média ou rompimento de canal. `bb_rsi`, `vwap_bands` e `stoch_ema9`
ocupam a reversão à banda. O replay Ultra que emite sinal está em
`laboratory/ultra.py`: `SIGNALS = ("donchian", "s09_reference",
"pattern_definition")`, em M1, com stop, alvo e breakeven fixos.
`full_reference_execution` permanece falso.

Mais um cruzamento de média não muda o combo. O resultado melhor deste plano
é um livro que arma uma família por vez, recusa entrada quando o custo da
hora consome o stop, e só exporta o nome Ultra com evidência da tríade
robô × símbolo × timeframe, modo de conta e custo. Lucro de backtest não
escolhe agente, parâmetro nem ordem de implementação.

As três preparações já entregues são a porta de entrada:
[DIAG_PLATAFORMA_ATIVO_AGENTE_20261205](DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md).
Cada agente novo usa o contrato 2 (`profile`: motor, entradas, saídas,
filtros, adaptador). O contrato 1 continua fechado. `robots new` já grava o
perfil vazio. A campanha só admite perfil com adaptador instalado e ao menos
uma entrada operável. Sem adaptador, o motivo visível continua
"Perfil sem adaptador instalado." Os sete Experts de `NATIVE_PRESET_KEYS`
seguem pelo pacote. O Python continua sem `order_send`.

## Ordem

| Onda | ID | Pode seguir em paralelo |
|---|---|---|
| 1 | AGT-REG-01 e AGT-CUSTO-01 | Sim, se não editarem o mesmo arquivo. O porteiro mexe na seleção de família. O corte de custo mexe na recusa de entrada pelo spread já calibrado. |
| 2 | AGT-FALHO-01 | Depois da onda 1. É o primeiro sinal novo. |
| 3 | AGT-PREG-01 e AGT-SAIDA-01 | Sim, entre si, depois da onda 2. Os dois leem a sessão do dossiê. |

Cada ID é uma PR. A fila P0 de 13/11/2026 (E14, IND, SA) continua na frente
quando o mesmo arquivo ou o mesmo resultado forem tocados. Schema aditivo.
Uma base, um `time_basis`.

## AGT-REG-01 — Porteiro de regime

Dono: Estratégias e Laboratório. Depende de PREP-AGN-01.

Classifica a barra já fechada em tendência, lateral ou compressão e arma só
a família compatível:

- Tendência: `donchian`, `ema_atr`, `madrid`, `ha_hilo`, `s09_reference`, `pullback`.
- Lateral: `bb_rsi`, `vwap_bands`, `stoch_ema9`.
- Compressão saindo: `squeeze`.

O porteiro é filtro e seletor. Ele não abre uma décima segunda entrada de
média. A classe da barra vem de regra causal declarada no perfil (janela e
limiares no `robot.json`), aplicada à barra fechada. O resultado financeiro
da série não calibra esses limiares.

Aceite da implementação: teste sem MT5 real com barras e regime declarados
na fixture. Em tendência, a família lateral fica desarmada e a de tendência
permanece elegível. No lateral, o inverso. Na compressão, só `squeeze` fica
elegível entre as três famílias. Fora da classe, o porteiro não emite ordem.
O catálogo dos Experts atuais permanece. `full_reference_execution` continua
falso.

## AGT-CUSTO-01 — Corte de custo

Dono: Dados e Presets. Depende de PREP-INS-01 e PREP-AGN-01.

Lê a hora do spread calibrado no relógio declarado da base
(`spread_profile` com `time_context`). Recusa entrada nova quando o spread
dessa hora consome o stop declarado no perfil. Não altera o sinal das
estratégias já instaladas e não envia ordem.

Com `offset_state` diferente de `declared`, a hora usada continua sendo a
hora UTC já gravada no perfil. O corte não inventa hora de corretora.

Aceite da implementação: teste sem MT5 real. Hora UTC 12 com offset
declarado −3 cai na hora 9; spread dessa hora acima do limiar do perfil
bloqueia a entrada; spread abaixo deixa a entrada seguir. Sem offset
declarado, o balde permanece UTC. Símbolo sem spread calibrado não é
aprovado por omissão: a entrada fica recusada, com motivo visível.

## AGT-FALHO-01 — Rompimento falho

Dono: Estratégias. Depende de AGT-REG-01.

Novo sinal, chave própria no `REGISTRY`. Entra quando o preço volta para
dentro do canal ou da faixa de abertura depois de ter rompido, com
invalidação no extremo que falhou. Stop definido na mesma barra do sinal.
Donchian, ORB e Squeeze continuam rompendo quando o preço segue fora.

A chave entra no `REGISTRY` e em `ultra_catalog.DETAILS` no mesmo passo, para
o inventário não ficar `unmapped`. `physical_signal_supported` e `SIGNALS`
só a incluem quando houver evidência da tríade exata em
`laboratory/ultra_evidence.py`. Até lá, `market_triad` é "sem evidência" e
`name_list_grants_support` permanece falso. A fita `fita-sintetica` de
Donchian e S09 não preenche esta chave.

Aceite da implementação: teste sem MT5 real. Rompimento que volta para
dentro gera o sinal oposto e o stop no extremo falho. Rompimento que
permanece fora não gera esse sinal. A mesma série ainda produz o rompimento
das estratégias já existentes. Exportar nome Ultra sem o registro da tríade
levanta erro. Nenhum Expert atual passa a cobertura completa.

## AGT-PREG-01 — Pregão do símbolo

Dono: Dados e Estratégias. Depende de PREP-INS-01, AGT-REG-01 e AGT-CUSTO-01.

Usa `instrument_dossier.session_window`. Três fases dentro da sessão
gravada: impulso na abertura, silêncio no miolo, zeragem no fim. Símbolo
sem sessão própria usa 09:00–18:30 só como fallback. O ORB continua dono da
faixa de abertura. Este agente cobre o miolo e a zeragem.

Aceite da implementação: teste sem MT5 real. Símbolo com sessão 08:00–17:00
não herda o fallback. Barra fora da sessão não abre entrada. No miolo
declarado, o agente não abre entrada. Na fase final, emite zeragem e não
escolhe direção nova. Símbolo sem sessão cai em 09:00–18:30.

## AGT-SAIDA-01 — Saída de tempo e de sessão

Dono: Presets e Laboratório. Depende de PREP-INS-01 e PREP-AGN-01.

Perfil de saída, sem direção. Declara `time_exit` e `session_exit` no
contrato 2 e respeita o teto de perda diária já exigido pelo contrato. Fecha
depois de N barras na operação, no fim da sessão do dossiê, ou quando a
perda do dia atinge o teto. A gestão do replay Ultra continua stop, alvo e
breakeven até que a tríade tenha evidência e uma PR posterior ligue estas
saídas ao replay. Esta ação não coloca a chave em `SIGNALS` por nome.

Aceite da implementação: teste sem MT5 real. Posição com mais barras que o
N declarado pede saída. Barra após `session_end` pede zeragem. A direção da
posição permanece a mesma. Sem sessão própria, o fim usado é o fallback
09:00–18:30. Sem evidência da tríade, `export_name` recusa o arquivo Ultra.

## Fora deste plano

- Martingale, grade sem stop, scalping de poucos pontos, arbitragem de
  latência e modelo opaco. Já estão em `strategies/__init__.py` `AVOID`.
- Escolha de limiar, família ou parâmetro pelo lucro de um backtest.
- Promover a fila P0, abrir conta real ou enviar ordem pelo Python.
- Segundo motor de extração, cache, scheduler ou executor.
- Tratar Donchian ou S09 em `fita-sintetica` como evidência de outro símbolo,
  outro timeframe ou outro modo de conta.
- Marcar `full_reference_execution` como verdadeiro.
