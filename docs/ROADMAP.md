# Roadmap: construtor de bases MT5 completo (Windows + Linux)

**Diretriz de 15/12/2026.** Direcionar a evolução da interface ao MT5 Plus.
O [arquivo do Tkinter e o parecer por fase](repasse/MT5_PLUS_PARECER_20261215.md) registram
o congelamento do cliente legado. As referências anteriores a melhorias de tela no Tk são históricas.
A retirada permanece condicionada a D9.

## MT5 Plus · Pesquisa, backtests e carteira · dezembro de 2026

[Estado das fases e grau de confiança](ESTADO_MT5_PLUS_BACKTESTS.md) · [Critérios de aceite do fluxo de pesquisa](INTEGRIDADE_BACKTESTS_PLUS.md). As revisões #605 a #635 ampliam a prévia do Plus. Leia os registros mais antigos no contexto de suas versões. O confronto no terminal, a confirmação em dados inéditos e a avaliação conjunta da carteira continuam pendentes.

<a id="mt5-plus-ux"></a>
## MT5 Plus · experiência e interpretação dos resultados · 20/12/2026

**Fila em revisão.** A avaliação da prévia `29c0583b1c49` cobriu 11 áreas e 54 estados.
A primeira entrega é a correção do recorte entre Performance e Calendário. A auditoria encontrou totais coerentes
em janelas diferentes, com o mesmo período selecionado na barra. Os valores abaixo pertencem ao ensaio sintético.

Seguir a ordem de 01 a 13 do [prompt de execução](repasse/PROMPT_MT5_PLUS_UX.md).
Os números da última coluna são as capturas principais do ensaio. O prompt também identifica as regressões entre telas.
Manter a [situação de cada entrega](PLANO_DE_TRABALHO.md#mt5-plus-ux) e respeitar as dependências da
[especificação do Plus](propostas/MT5_PLUS_ESPECIFICACAO.md). A ordem organiza as melhorias de interface dentro das fases vigentes.

| Ordem e frente | Responsável e referência | Resultado a demonstrar | Capturas |
|---|---|---|---|
| [UX-01 · Contexto](repasse/PROMPT_MT5_PLUS_UX.md#ux-01) | Interface e serviços · F2/F4 · MP-CAL-01, MP-PERF-03 | Unificar o recorte e identificar exceções, relógio e sessão. Mostrar −6 em 6 saídas nos 7 dias e +53 em 15 no mês, inclusive ao voltar. | 10, 12, 54 · [#592](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/592) · Validada em Linux |
| [UX-02 · Escopo das ações](repasse/PROMPT_MT5_PLUS_UX.md#ux-02) | Dados e Backtests · F9 · MP-PAR-01, MP-PAR-04 | Revisar séries visíveis e ocultas antes do lote. Só processar as chaves confirmadas. Invalidar a revisão se a seleção mudar. | 15, 16, 17 · [#593](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/593) · Validada em Linux |
| [UX-03 · Significado dos números](repasse/PROMPT_MT5_PLUS_UX.md#ux-03) | Performance e Calendário · F4 · MP-PERF-02, MP-PERF-09 | Distinguir atividade manual, robôs, negócios, operações e dias. Conciliar bruto, custos e líquido. Diferenciar ausência, zero e revisão pendente. | 05, 07, 08, 11, 51 · [#594](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/594) · Validada em Linux |
| [UX-04 · Legibilidade](repasse/PROMPT_MT5_PLUS_UX.md#ux-04) | Design e interface · F2/F4 · MP-CAL-02, §11.13 | Ampliar tipografia e gráficos de fato. Medir contraste nos dois temas e abrir o detalhe com título e Fechar visíveis. | 03, 13, 14, 40 · [#595](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/595) · Validada em Linux |
| [UX-05 · Recuperação](repasse/PROMPT_MT5_PLUS_UX.md#ux-05) | Navegação e conexão · F1–F3 · MP-INS-03, MP-DAT-02 | Diferenciar serviço, terminal, coletor e base. Levar à subseção correta e dar saídas locais. Explicar o bloqueio de preço sem contorná-lo. | 01, 02, 04, 22, 41, 42 · [#596](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/596) · Validada em Linux |
| [UX-06 · Modos de operação](repasse/PROMPT_MT5_PLUS_UX.md#ux-06) | Operar e simulação · F2/F5 · MP-INS-06, MP-CHT-08 | Distinguir gráfico, replay, cenário e fonte da cotação. Identificar carteira e efeito antes de agir. Manter o alcance local de Emergência SIM. | 19, 20, 21, 23, 45 · [#597](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/597) · Validada em Linux |
| [UX-07 · Versão do resultado](repasse/PROMPT_MT5_PLUS_UX.md#ux-07) | Dossiê e navegação · F2/F9 · MP-PAR-08 | Vincular abrir, baixar e voltar ao objeto, ao corte e à revisão corretos. Trocar parâmetros sem manter conteúdo de outra rota. | 33, 34, 35, 36, 52, 53 · [#598](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/598) · Validada em Linux |
| [UX-08 · Estado da simulação](repasse/PROMPT_MT5_PLUS_UX.md#ux-08) | Interface e serviço SIM · F2 · SIM · MP-PLN-05, MP-RSK-01 | Separar prazo, reserva, execução e proteção. Conciliar expiração e ciclo de +3 pelos recibos. Impedir aceite vencido e reenvio indevido. | 44, 46, 47, 48, 49 · [#599](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/599) · Validada em Linux |
| [UX-09 · Acesso por teclado](repasse/PROMPT_MT5_PLUS_UX.md#ux-09) | Design e interface · F2 · MP-CMD-01, §13.5 | Garantir nomes dos 11 destinos, teclado, foco e retorno no menu, paleta e catálogo. Validar em torno de 900 px. | 31, 38, 39 · [#600](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/600) · Validada em Linux |
| [UX-10 · Continuidade do estudo](repasse/PROMPT_MT5_PLUS_UX.md#ux-10) | Laboratório e Dados · F9 · MP-PAR-03, MP-PAR-09 | Separar tarefas do Laboratório. Manter o estudo, a série e a janela ou motivar a troca de M5, M15 e D1. Eliminar o corte lateral. | 24, 25, 26, 27 · [#601](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/601) · Validada em Linux |
| [UX-11 · Preparação e cobertura](repasse/PROMPT_MT5_PLUS_UX.md#ux-11) | Pesquisa e Backtests · F3/F9 · MP-DAT-02, MP-PAR-04 | Distinguir barras e laudo. Antecipar cobertura, aquecimento, motor, parâmetros e custos. Retirar taxas sem fonte ou justificar a referência. | 18, 28, 29, 32 · [#602](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/602) · Validada em Linux |
| [UX-12 · Exploração](repasse/PROMPT_MT5_PLUS_UX.md#ux-12) | Resultados e catálogo · F4/F5/F9 · MP-PERF-05, MP-PAR-05 | Ligar curva, dia, linha e recibo. Fixar contexto nas tabelas, oferecer busca, ordenação e colunas úteis. Conferir a saída 6 e as duas linhas de 18/12. | 06, 09, 30, 50 · [#603](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/603) · Validada em Linux |
| [UX-13 · Retomada](repasse/PROMPT_MT5_PLUS_UX.md#ux-13) | Atividade e Performance · F2/F9 · MP-PAR-07, MP-PAR-04 | Abrir o resultado pelo evento. Remover caminhos impossíveis no livro vazio. Repetir interrupção, pausa e retorno sem duplicar o trabalho. | 37, 43 · [PR da UX-13](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pulls?q=is%3Apr+head%3Atarefa%2Fmt5-plus-ux-13-retomada) · Validada em Linux |

**Critério de conclusão.** Para cada alteração, apresentar o par de capturas reais com estado comparável, o comportamento
anterior e o observado após a mudança, a revisão, o teste e seu resultado. Conferir efeitos na fonte, na exportação e no
retorno quando aplicáveis. Se a interface já tiver mudado, comprovar a situação na revisão atual. Manter como pendente
qualquer parte sem prova. Guardar o painel visual e dados de ensaio em armazenamento privado.

**Integrações previstas.** A [última etapa do prompt](repasse/PROMPT_MT5_PLUS_UX.md#dependencias) vincula patrimônio,
proteções, extratos, MFE/MAE, motores, carteiras, fontes de dados, layouts e implantação aos respectivos requisitos.
Avançar apenas quando as dependências forem atendidas. As restrições para negociação, os contratos de cálculo, a
qualificação de Safety e o congelamento do Tkinter permanecem em vigor.

## Diretrizes de avanço do MT5 Plus · 15/12/2026

A unidade de entrega é uma jornada que o usuário consegue repetir no Plus. Para escolher o próximo lote, priorizar perda de dados, exposição indevida, resultado errado e impossibilidade de retomar uma tarefa. Usar a [especificação](propostas/MT5_PLUS_ESPECIFICACAO.md) para conferir as dependências. O [parecer de 15/12](repasse/MT5_PLUS_PARECER_20261215.md) é o marco de comparação.

| Ordem de trabalho | Responsável e escopo | Prova que libera o avanço |
|---|---|---|
| 1 · F0–F2 | App e QA · jornada simulada e estabilidade da interface | Da confirmação ao Dossiê com a mesma identidade. Perder a resposta, reiniciar, recuperar sem duplicar e reproduzir o saldo. Testar em duas abas, duas carteiras, tela pequena e teclado. |
| 2 · F3–F4 | Coleta e dados · fonte, conta e conciliação | Repetir a sincronização em cópia, corrigir um ticket antigo e reproduzir líquido, curva, ranking, calendário e exportação. Verificar PostgreSQL, migração, lacunas e retomada do coletor por 8 h em duas instâncias. |
| 3 · F5 e F9 | Mesa e pesquisa · do gráfico ao preset | Reabrir um estudo após atualizar a base. Repetir campanha com revisão e custos congelados, rastrear o resultado à série e comparar com o legado. Registrar recusas e limites por mercado. |
| 4 · F6–F8 | Execução, Safety e QA · por capacidade e modo de conta | Exigir F3–F5 e Safety qualificados antes da execução nativa. Comprovar limites concorrentes, posse, parada independente, recuperação e conciliação no simulador. Tester e DEMO isolada dependem de autorização própria e evidência separada. |
| 5 · F10 | Integração e proprietário · distribuição e reversão | Confirmar CI no SHA, Linux/Wine, Windows físico, acessibilidade, P1–P11 e reversão. Conferir manifesto, versão aberta e restauração. Preservar Tk até D9. Manter REAL desligado. |

Para cada entrega, reproduzir a falha ou registrar o comportamento de referência. Vincular ação, requisito MP, revisão, teste de serviço, teste de interface, fonte e plataforma. Conferir falha parcial, repetição, reinício, versão obsoleta e isolamento. Separar implementação, simulação, evidência nativa, integração e instalação. Manter o que estiver bloqueado na fila com causa, responsável e primeiro teste de retomada. O CI precisa ser lido no SHA de cada PR. Só ampliar a matriz de paridade com evidência da ação original e do equivalente exercitado.

## Drive — revisão sintética de 07/11/2026

SQLite/uma conta: PR302 com entrada privada de recuperação, retry sem duplicata e restauração isolada. 99 testes integrados e 28 focados no ajuste final do cofre (sobrepostos), launcher Linux/Xvfb e doctor offline aprovados. Múltiplas contas, pacotes por ativo e reunião serão PRs próprias dependentes, ainda pendentes. Teste real do proprietário só depois da composição sintética completa. [Contrato e aceites](PLANO_DE_TRABALHO.md#t2030-host1-drive--estado-de-revisão-em-07112026).

**Atualização de 03/11/2026:** P00 foi reconciliado com App E14 `0993ae7`,
HADOUKEN `d4d389e` e Safety `27b8599`. P01–P07 estão implementados em branches
locais encadeadas até o consumo de recibos persistidos em SDK, CLI, Laboratório,
GUI e Dashboard. Os testes sintéticos e o launcher offline de QA passaram nos
recortes registrados em [continuidade](continuidade.md). Publicação das PRs,
Windows CI/físico, PostgreSQL da campanha, fonte real elegível e seus gates nativos
permanecem abertos; o marco T13.4-M1 não está aceito. P08–P11 seguem planejados.
A prévia instalada continua em `57d13ee`, anterior à ponta E14 e ao estudo.
Em LAB-03, a matriz já alinhava cabeçalho e corpo nesta fonte e uma regressão
de rolagem/resize passou; em LAB-04, os testes existentes de cores por magnitude,
zero/ausência e amostra no detalhe passaram (3 casos). LAB-01…10 ainda têm os
critérios físicos/funcionais declarados abaixo.

**Descoberta de padrões — estudo de 02/11/2026:** o proprietário pediu primeiro
o estudo e o roadmap para outro agente implementar. A
[especificação de execução T13.4-P00](analytics/DESCOBERTA_PADROES.md) confronta
o código e organiza P01–P11 nos donos F13/Dados/F18/F19/F20. Primeiro marco:
catálogo → regras/eventos → validação temporal → simulação → evidências/preset,
com reversão, continuação por horário, gaps e rompimento/falha. Implementação
pendente naquele lote documental; nenhuma negociação foi autorizada pelo estudo.

**Dashboard Contínuo — plano registrado em 30/10/2026:**
[Inteligência de Ativos e Robôs](../mt5_extracao/dashboard/PROMPT_DASHBOARD.md)
detalha a apresentação aditiva da T13.6: narrativa visual contínua, evidências
temporais, HTML offline e entregas DASH-00…14. DASH-00 é somente documentação;
implementação e aceites do Dashboard permanecem pendentes, sem promover as
dependências T13.4/T13.5/T13.8 a concluídas.

**Fechamento em 2026-10-19:** cadeia #108–#117 integrada em master; EXTR-01
concluída no Linux/Wine com DEMO CLI/UI, recuperação e Cancelar conferidos em
master. [Evidência e limites](extrator/EXTR-01_VALIDACAO_NATIVA.md). Persistência
da ponte em segundo plano e Windows físico continuam pendências delimitadas.

**BD16-LAB-LINKS (30/10/2026):** fontes explícitas, menções/atividade/indicadores/TFs
na visão do candle e relatório local implementados sobre MEN-08, com relógios
e indisponibilidade preservados. [Contrato e aceite do recorte](dados/PLANO_ESTRUTURA_DADOS.md#1819-cruzamentos-no-candle-e-relatório--bd16-lab-links).
Demais aceites LAB/Dados/Expert permanecem separados.

Visão: com um duplo clique (Windows) ou `./install.sh` (Linux), o usuário instala
tudo e constrói e mantém bases históricas confiáveis (OHLCV, indicadores, ticks)
do MetaTrader 5, pela interface gráfica ou por linha de comando agendada.

A partir da Fase 10 o projeto é também um **SDK para desenvolver robôs MQL5 de alto padrão**: um contrato
escrito, um ponto de partida (`mt5x robots new`), um ciclo de desenvolvimento em um comando e uma API estável.
O aplicativo amigável (automação, análise e gestão) continua sendo o mesmo; o SDK é uma camada a mais.

O detalhamento de cada tarefa (arquivos, passos, código de referência, critérios
de aceite e testes) está em [PLANO_DE_TRABALHO.md](PLANO_DE_TRABALHO.md).
As regras para agentes estão em [../AGENTS.md](../AGENTS.md).

**Prioridade do proprietário (2026-10-18):** fechar T13.3b/PR116 sem duplicar
suíte; depois EXTR-01, ciclo de extração/atualização/persistência/consulta/exportação
e recuperação. [Diretriz e limites](propostas/PROMPT_RETOMADA_EXTRATOR.md).

**G19.5 — Estudo:** notas no gráfico com texto em coluna própria e fotografia imutável de buffers nativos/cálculos do extrator. [Contrato e validação](propostas/G19_5_NOTAS_E_FOTOGRAFIA.md). Implementação em validação; lápis, coloração e indicadores múltiplos permanecem G19.6/7, com entregas próprias.
**Pedido G-19 (2026-10-22):** Play do painel manual independente de backtest, etiquetas compactas com fonte ajustável, proveniência A/B, sinais ignorados amarelos e ferramentas de Estudo (notas/fotografia, lápis, coloração e indicadores agrupáveis). [Tarefas e aceites](propostas/G19_ESTUDO_NO_GRAFICO.md). G19.1 validado no Linux/Wine; demais tarefas com entregas próprias.

## Prioridade SDK para agentes — 2026-10-23

AIA-01 fecha o percurso por CLI/SDK para descoberta, sessões, gráficos/indicadores,
presets e os serviços existentes de dados/laboratório/backtest/implantação local.
[Contrato, matriz de capacidades e pendências](agente.md). UI é cliente dos mesmos
serviços; um workflow não cria scheduler, executor, cache ou journal financeiro.
Indicador estratégico/armazenamento, OMNI e estratégia ficam em frentes próprias,
sem antecipar sua implementação nesta tarefa.

## Reteste do Laboratório e próximas frentes — 2026-10-24

**Laboratório incompleto; aceite funcional reaberto pelo proprietário após o
teste no atalho central.** A implementação inicial da PR210 não encerrou os
percursos. [Backlog completo, donos e critérios de aceite](propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md).

| Frente | Pendências registradas | Dono / sequência |
|---|---|---|
| LAB-01/02 | Indicador × indicador e Indicador × alvo com inventário real completo; corrigir geração de Séries/confluências e estado vazio/NaN | Laboratório; começar por reprodução no atalho e integração ao serviço de Dados |
| LAB-03/04 | Sincronizar cabeçalho de Horários; modernizar Dia do mês e demais visões com valores horizontais, amostra contextual e gradientes intensos→claros | Laboratório; componentes/tema comuns, sem alterar métricas |
| LAB-05/06 | Mesmo ativo com estratégias/robôs diferentes; mesmo robô e revisão exata de preset em diferentes ativos | Laboratório; runs/contextos comparáveis, sem backtest automático ao abrir |
| LAB-07/08 | Mesma estratégia entre TFs com relação preditiva distinguida de correlação; gráfico do ativo com todos os indicadores qualificados e ferramentas de estudo | Laboratório; T20.22/23 e contratos de Dados/G19, método temporal próprio |
| LAB-09/10 | Presets integrados/closure qualificada, SDK/CLI completo, monitores/ampliação e teste real pela entrada central | Laboratório + integrador; preservar pins, config/dados/rollback |
| SA-01 | Expert Super ATR com confirmação causal entre TFs | Agente paralelo do Expert; contrato versionado antes das regras de operação, risco/executor existentes, primeiro Tester+DEMO |
| SA-02 | Cálculo e coluna/projeção Super ATR na base, consulta e disponibilidade/revisão | **Agente de Dados já existente**; consumidores não criam storage/cálculo concorrentes |

LAB-SA-00 entrega somente este registro e dois prompts prontos:
[agente Laboratório](repasse/PROMPT_LABORATORIO_GRAFICOS_20261024.md) e
[agente Expert Super ATR](repasse/PROMPT_EXPERT_SUPER_ATR_MTF_20261024.md).
Essa divisão de frentes foi registrada em 24/10; neste host a raiz MT5X é um
checkout único por componente, sem worktrees. Arquivos compartilhados e prévia
são compostos serialmente. Cada correção/capacidade tem PR e aceite próprios.
Super ATR indicador, estratégia e persistência mantêm contratos distintos.

## Menções na internet — implementação e aceite delimitado

Extensão MEN do pilar de dados: **Quantidade, Positivo e Negativo** por objeto,
fonte e intervalo. Médias, derivações e correlações permanecem nos indicadores,
Analytics/Strator e Laboratório existentes; menções não validam uma estratégia
isoladamente. Fontes, contratos, donos, incrementos MEN-00…08 e aceites ficam no
[capítulo18 do plano canônico de dados](dados/PLANO_ESTRUTURA_DADOS.md#18-menções-na-internet--quantidade-positivo-e-negativo).
[Prompt de implementação](repasse/PROMPT_MENCOES_MERCADO_20261029.md).
**Núcleo MEN implementado em PRs236…243, com fechamento MEN-08 na branch
`codex/mencoes-aceite`; cadeia aberta, sem merge em master.** Duas APIs públicas
exercitadas, Q/P/N versionados, snapshot/Laboratório e médias/relações existentes.
Classificador qualificado somente no benchmark inglês controlado, sem precisão
geral nas fontes/português ou utilidade financeira. Proteção/restore e pendências
por fornecedor/cruzamento ficam no [aceite MEN-08](dados/PLANO_ESTRUTURA_DADOS.md#1818-aceite-integrado-proteção-e-continuidade-men-08).
Não cria outro motor/store/scheduler nem altera as posses LAB/Expert/Dados.

## Retomada em host limpo sem SD — T20.30-HOST1

Por instrução posterior de24/10/2026, o SD e o host antigo não estarão disponíveis.
[Entrada única](../CONTINUAR_AQUI.md): wrappers de bootstrap Linux/Windows,
manifesto de fontes, recuperação privada pela conta ChatGPT e prompt completo
do novo agente. Reutiliza instaladores/shortcuts e `.venv` do projeto; não cria
outro stack de instalação ou automação financeira. O novo host precisa validar
seu ambiente e os dados restaurados antes da sequência LAB/Expert/Dados acima.
Instalação/preparação não altera o aceite reaberto nem remove gates operacionais.

## Fases

**Pedido do proprietário — 2026-10-21:** planejar TFs em ordem crescente nos
cards, opção **Todos** para backtest do ativo, seleção de vários ativos e uma
visão gráfica limpa da estratégia com a mesma revisão de preset em todos os TFs.
[Escopo e aceites](propostas/BACKTEST_MULTITF_COMPARACAO.md): T19.33 (seleção),
T20.24/25 (fila, orçamento e isolamento) e T20.22/23 (comparação). Reutilizar os
serviços existentes. Três ou seis ativos são tamanhos de seleção; simultaneidade
depende de medição no host e MQL5 continua serial até qualificação específica.
Recursos planejados, sem implementação neste registro; correção do painel no
REPLAY tem prioridade imediata e entrega própria.

```
F0 Fundação ──► F1 Integridade dos dados ──► F3 CLI/automação ──► F5 Escala e novos dados
    │                                             ▲
    └─────────► F2 Núcleo desacoplado + Linux ────┘   F6 Estratégias e triagem (usa a base de F1)
                         │
                         └────────► F4 Qualidade e manutenção (contínua)
```

| Fase | Objetivo | Tarefas | Depende de | Status |
|---|---|---|---|---|
| **F0** Fundação | Instalação automática Win/Linux, configuração inicial, diagnóstico, CI | T0.1–T0.3 | — | T0.1 ✅, T0.2 ✅, T0.3 ⏳ (validação manual) |
| **F1** Integridade | Reextrair sem erro, retomar extrações, atualização incremental, dados corretos | T1.1–T1.8 | F0 | ✅ |
| **F2** Núcleo + Linux | Núcleo sem MetaTrader5/Tkinter no import; o app funciona no Linux via ponte | T2.1–T2.6 | F0 | T2.1–T2.5 ✅, T2.6 ⏳ (paridade com MT5 real) |
| **F3** CLI e automação | `mt5x extract/update/export/doctor`, agendamento, `pyproject.toml` | T3.1–T3.4 | F1, F2 | ✅ (agendamento: cron e schtasks) |
| **F4** Qualidade | Limpeza de arquivos, logging central, testes com provedor falso, docs | T4.1–T4.5 | F0 (pode ir em paralelo) | ✅ |
| **F5** Escala | Parquet/DuckDB, PostgreSQL/TimescaleDB, ticks, book, fonte externa real | T5.1–T5.6 | F1, F3 | ✅ (TimescaleDB: hypertable automática, conferida em servidor com a extensão) |
| **F6** Estratégias | Seis estratégias, backtest com custos, walk-forward/Monte Carlo (Filtro C), triagem de ativos (Filtros A e B), relatório HTML, menu na GUI | T6.1–T6.8 | F1, F3 | ✅ |
| **F7** Interface | Janela principal em abas (Ativos, Minha base, Análise, Atividade), tema claro/escuro, gráficos e números de estudo; tabelas de ativos com favorito, volume, resultado dos robôs, status e benchmark, e bateria de backtests em segundo plano | T7.1–T7.2 | F1, F6 | ✅ |
| **F8** Robôs | Catálogo de robôs (MQL5 e Python) em cards, backtest, bateria de segurança e operação em demo/real pelo robô MQL5 | T8.0–T8.9 | F6, F7 | T8.0–T8.6 ✅; T8.7 ⏳ (só simulada, falta validar com o MT5 real em demo); demais a fazer |
| **F9** Agentes e segurança | Operação sem tela (`--json`, `status`, `analyze`), auditoria `mt5x audit` e ponte do Linux restrita a funções de leitura | T9.1–T9.3 | F3, F8 (T8.3) | ✅ |
| **F10** SDK de robôs | Contrato do robô, biblioteca de segurança MQL5 versionada, `robots new`, ciclo `robots check`, bateria completa para MQL5, paridade Python × MQL5, API pública, documentação e pacote; como funções opcionais, geração de MQL5 a partir de uma estratégia declarada em Python e preparação para o MQL5 Market | T10.0–T10.12 + T10.W | F8 (T8.4–T8.6), F9 | T10.0–T10.8 e T10.10 ✅; demais a fazer (T10.9 pacote, T10.11 Market, T10.12 custo do backtester, T10.W Windows). Lacunas conhecidas em docs/sdk/exatidao.md; a do custo do backtester Python foi resolvida na T10.12 (swap e spread medido nos ticks). Opcionais: T10.10 (gerar MQL5 a partir de Python) e T10.11 (preparar para o MQL5 Market). **T10.W (validação no Windows) é pendência: não bloqueia o desenvolvimento no host atual** |
| **F11** Testes amplos e operação discreta | Montar um timeframe maior a partir de uma base menor (M5 de M1...), backtest em vários ativos de uma vez, MT5 oculto (sem ocupar a tela) e avisos em pop-up no computador a cada ação executada | T11.0–T11.10 | F1, F8, F10 | T11.0–T11.4 ✅ (T11.3 e T11.4 só validadas no Linux; avisos de operações do robô só com MT5 simulado); T11.5–T11.8 (lote, matriz, painel visual e botão na interface) ✅; T11.9–T11.10 (painel vivo, com ações) ✅ |
| **F12** HADOUKEN 2.0 | Carteira da conta, guardião global, Gradiente Linear, painel recolhível com abas, estatísticas e copiloto de IA só de leitura | T12.0–T12.8 | F8, F10 | T12.0, T12.L (janela organizada) e T12.P (painel responsivo) ✅; T12.1 e T12.2 ⏳; T12.6a ✅ (normal, tema claro, ajuste abaixo de 100%, tela física, vocabulário e linha de base de um gráfico); G-02 (arquitetura modular do painel) é a próxima tarefa elegível; T12.6b aguarda G-02, e T12.3 e demais etapas aguardam suas dependências. T12.L1–T12.L3 ✅ |
| **F13** MT5x Analytics | Catálogo de evidências sobre ativos: barras por sessão, características point-in-time e hipóteses com validação temporal. [Especificação](analytics/ESPECIFICACAO.md) e [roteiro ampliado de padrões](analytics/DESCOBERTA_PADROES.md) | T13.0–T13.8; recortes T13.4-P00–P11 | F11; Dados/F18/F19/F20 por capacidade; F12 para integração nativa | T13.2/3/3b integradas conforme painel central; T13.1 tem aceite delimitado. T13.4-P00 documental concluída; P01–P07 implementados localmente em revisão, sem PR/CI nem aceite M1; P08–P11 planejados. T13.5/7/8 não concluídas; T13.6 tem consumidores parciais |
| **F14** Plataforma modular | Backlog integrado do HADOUKEN e do mt5x: framework modular de estratégias, mecanismos de execução, gestão de posições e de carteira, painel, estatísticas, pesquisa e validação, IA. Índice em [propostas/README.md](propostas/README.md) | T14.0 (registro); as tarefas têm identificador próprio (`A-01` a `J-09`) | F12, F13 | T14.0 ✅ (backlog registrado). **Nada implementado**: cada tarefa entra no plano quando for a próxima |
| **F17** Modernização visual do mt5x | Sistema visual e tipográfico, componentes reutilizáveis, Laboratório e gráficos, aplicação progressiva às abas e validação visual | T17.1–T17.5 | F7, F8, F15, F16 | T17.1–T17.5 ✅ Linux; validação Windows pendente |
| **F18** Relações e aderência | Indicador × indicador, movimentos futuros, ganhos/perdas, convergências e estabilidade temporal; UI, candidatos e API de leitura | T18.0–T18.9 | F13, F16, F15; F17 para UI | T18.0 documental; T18.1 integrada em master791f15c pela PR124, Linux e seis checks CI aprovados; T18.8 sintética; BD15a integra pares referenciais congelados no SDK/CLI, BD15b acrescenta persistência referencial e BD19b consulta/cria/transfere pares referenciais no Laboratório e BD19c2 transfere seus recibos/origens congelados por SDK/CLI; BD16-WINDOWS acrescenta janelas referenciais e seleção de recorte em DTO3; atualização por trecho, cruzamento entre bases, demais tipos/alvos e consumo completo continuam pendentes |
| **F19** Pilares e presets | Dados de mercado/operações; entrada/orientação, lotes/parciais, ganho, stop e filtros; Default primeiro, Manual nomeado/Defensivo/Maximalista(PF)/Ultra; setups HADOUKEN e UI coerente | T19.0–T19.57 | F13/F16/F18 conforme capacidade; contratos B e Safety para consumo MQL5; F17 para UI | T19.0 documental com adendos; T19.1 integrada pela PR120 ([inventário](propostas/INVENTARIO_F19.md)); T19.3 aceita na PR125 sobre master791f15c, com materialização/contexto/CSV do registry; demais capacidades runtime seguem por ficha. Gestão da conta posterior, sem adiar travas |
| **F20** Robustez transversal | Cálculos certificados, dados/experimentos reproduzíveis, fidelidade econômica/eventos, evidências/presets, observação/recuperação, UI investigativa, recursos/SDK/restore e carteira posterior | T20.0–T20.30 | F19 e donos F1/F5/F12–18/B–J por capacidade; não espera todas as fases | T20.0 documental; T20.1 em revisão local no mapa único; T20.2–30 planejadas, sem capacidade nova implementada |

## Fase 18 — Relações entre indicadores e aderência dos setups

**Planejada em 2026-10-15; execução parcial.** T18.0 registra a especificação e os prompts. T18.8 já tem uma apresentação
local para validação, com fixture identificada como sintética e componentes da F17. Registry/DTO T18.1 integrados pela PR124;
associações entre indicadores e movimentos/resultados, convergências, janelas temporais, serviço local, candidatos a
presets e API somente leitura permanecem pendentes das tarefas de Analytics.

Plano completo: [Relações e aderência](propostas/RELACOES_INDICADORES_SETUP.md).
Ordem: T18.1 → T18.2 → T18.3 → T18.4; T18.5 → T18.6 → T18.7/T18.9;
T18.8 em paralelo com fixture após T18.1; o DTO T18.1 está disponível; a apresentação local aguarda o serviço T18.6.
Ver dependências detalhadas no plano.
Dados insuficientes não são incompatibilidade; associação não implica causalidade ou lucro.
Primeiro consumo na base/CLI e Laboratório; depois propostas de pesquisa para presets/agentes e API opt-in.
Nenhuma mudança automática de risco, preset ou ordem.

## Marcos (cada marco = versão publicável)

| Marco | Versão | Critério de pronto |
|---|---|---|
| M0 — Instala sozinho | 0.2.0 | `install.bat` e `install.sh` concluem em máquinas limpas (checklist T0.3); CI verde |
| M1 — Base confiável | 0.3.0 | T1.1–T1.6 concluídas; reextrair o mesmo período não duplica nem falha; extração interrompida retoma de onde parou |
| M2 — Linux de verdade | 0.4.0 | T2.1–T2.5; extração M1 de 1 mês no Linux gera o mesmo resultado que no Windows (teste de paridade) |
| M3 — Sem cliques | 0.5.0 | T3.1–T3.3; `mt5x update` agendado via cron / Agendador de Tarefas mantém a base em dia |
| M4 — Manutenível | 0.6.0 | T4.1–T4.4; cobertura de testes ≥ 60% no núcleo (`database_manager`, `historical_extractor`, `mt5_backend`) |
| M5 — Escala | 1.0.0 | T5.1–T5.4; exportação Parquet, TimescaleDB opcional, ticks |
| M6 — SDK no host atual | 1.1.0 | T10.1–T10.8 concluídas e verificadas no Linux (Wine); um robô criado com `mt5x robots new` passa por `mt5x robots check` do zero |
| M7 — SDK publicado | 1.2.0 | M6 + T10.W (checklist do Windows cumprido) + T10.9 (pacote publicado) |

## Ordem recomendada de execução (uma tarefa = um PR)

1. T0.3 (validação manual dos instaladores; pode ser feita por um humano)
2. T1.1 → T1.5 → T1.4 → T1.2 → T1.3 → T1.6 → T1.7 → T1.8
3. T2.1 → T2.2 → T2.3 → T2.4 → T2.5 → T2.6
4. T4.3 (provedor falso; facilita testar as fases seguintes) → T4.1 → T4.2
5. T3.3 → T3.1 → T3.2 → T3.4
6. T4.4, T4.5
7. T5.x conforme a necessidade
8. F6 (T6.1 → T6.8) já concluída; novas estratégias seguem o roteiro em docs/estrategias.md ("Para desenvolvedores")
9. F7 (T7.1 → T7.2) já concluída; novos painéis entram em `mt5_extracao/ui/`
10. F8: T8.0 → T8.1 → T8.2 → T8.3 → T8.4 → T8.5 → T8.6 → T8.7 → T8.8 (T8.9 em paralelo depois da T8.5)
11. F9 (T9.1 → T9.3) já concluída
12. F10, em três trilhas que podem andar em paralelo (arquivos diferentes):
    - ciclo e qualidade: T10.1 → T10.4 → T10.5
    - lado MQL5: T10.2 → T10.3 → T10.6
    - superfície pública: T10.7 → T10.8 → T10.9 (a T10.9 só depois da T10.W)
    - opcionais, depois das trilhas: T10.10 (depende de T10.3 e T10.6) e T10.11 (depende de T10.4)
    - F11, pedida pelo dono do projeto antes da T10.11: T11.1 → T11.2 → T11.3 → T11.4
    - T10.W quando houver uma máquina Windows; até lá, cada tarefa acrescenta o que falta conferir ao
      checklist em [validacao_instaladores.md](validacao_instaladores.md)
13. F13 (MT5x Analytics), planejada: T13.1 → T13.2 → T13.3 → T13.4 só em Python, em paralelo com a F12; T13.5 → T13.6 → T13.7 → T13.8
    mexem no HADOUKEN e dependem da F12 (veja as dependências de cada tarefa)
14. F14 (plataforma modular), backlog: a ordem em dez etapas está em [propostas/README.md](propostas/README.md); começa pelas decisões e travas
    (etapa 0) e pelos dados (etapa 1, que é a F13)
15. F17 (modernização visual): T17.1 → T17.2 → T17.3 → T17.4 → T17.5; apresentação somente, sem alterar cálculos, contratos ou regras operacionais

As fases F1 e F2 são independentes e podem ser executadas em paralelo por
agentes diferentes, **desde que não editem os mesmos arquivos ao mesmo tempo**
(conflitos esperados: `mt5_connector.py`, `historical_extractor.py`).

## Fora do escopo (por ora)

- macOS: o pacote MetaTrader5 não existe e o Wine no macOS é instável. A arquitetura da ponte (F2) permitiria suportá-lo no futuro.
- Envio de ordens **pelo Python**: o código deste projeto nunca chama `order_send`. A partir da F8 o aplicativo
  instala, inicia, monitora e para robôs MQL5, e quem opera é o robô dentro do MT5, pela camada `Safety/` do
  HADOUKEN (veja [robos.md](robos.md)). Conta real fica desligada por padrão. O SDK (F10) não muda isso:
  ele ajuda a escrever o robô MQL5; o envio de ordens continua sendo só do robô.
- Tradução de código Python **livre** para MQL5: a T10.10 gera MQL5 só a partir de estratégias **declaradas**
  (indicadores e condições de um conjunto suportado). `gerar_sinais` escrito à mão continua sendo portado por quem
  desenvolve.
- Envio automático ao MQL5 Market e licenciamento: a T10.11 confere e empacota; o envio é feito pela pessoa, na
  área do vendedor do MQL5.com.
- Bases em nuvem gerenciadas (AWS RDS etc.): basta apontar T5.2 para o host.
- Otimização de parâmetros por ativo, a partir das características do backtest: ideia registrada pelo dono do
  projeto em 2026-10-12, para pensar depois. Sem tarefa nem desenho ainda; hoje os parâmetros só variam na
  grade pequena do walk-forward (`param_grid`).


## Fase 19 — Dados, operação, estratégias e presets

Pedido do proprietário em 2026-10-17. **T19.0 documental; T19.1 com
[inventário reconciliado](propostas/INVENTARIO_F19.md) em revisão local, sem runtime novo.**
A publicação depende da base documental preexistente. T20.1 estende o mesmo mapa
após integração; store/registry localizados em branches não são dependências integradas.
Integra as frentes já existentes, com dois ramos de dados (histórico extraído e operações de
backtest/demo/real), blocos operacionais de entrada/orientação, lotes/parciais, ganho,
stop e filtros, e módulos
de estratégia compatíveis com o HADOUKEN. O resultado é um preset manual ou selecionado
automaticamente por objetivo defensivo/fator de lucro ou uma política **Ultra** condicional,
com composição e evidência reproduzíveis. Default vem primeiro como referência da estratégia;
as quatro categorias de trabalho têm nome padronizado, incluindo o nome escolhido no Manual.

- [Especificação funcional e técnica](propostas/PILARES_DADOS_OPERACAO_PRESETS.md).
- [Catálogo integral dos indicadores, gestão temporal e setups](propostas/CATALOGO_F19_INDICADORES_SETUPS.md).
- [Tarefas, dependências, marcos e critérios de aceite](propostas/PLANO_F19_PILARES_PRESETS.md).

Começar por T19.1 (reconciliação), contratos e um percurso simples completo com S09/T19.37
e preset manual. Depois gestão temporal, objetivos automáticos e ampliação do catálogo.
Não exigir fluxo/Renko para o piloto nem presumir contratos F13/F18/B implementados.
A T17.28 já oferece timeframe em “Ativo / TF”; T19.33 verifica descoberta e coerência
em Play/Replay/Backtest e presets. Gestão global da conta fica para etapa posterior;
grades/scale-in mantêm os pré-requisitos próprios de risco, reserva e política.

Re-simulação das entradas antigas e backtest completo são evidências diferentes.
Geração de preset não inicia operação nem altera os critérios de bateria/autorização.
Sem dados/regras/candidato elegível, o resultado registra a limitação; não inventa capacidade.
O catálogo cobre os 18 indicadores distintos do TXT, métricas temporais e os 11 itens
detalhados do Markdown; os alegados 37/48 setups não enumerados permanecem lacuna explícita.
A ideia de otimização por ativo, registrada em 2026-10-12 como futura, passa a este escopo
planejado. A grade atual do walk-forward (`param_grid`) não equivale ao gerador novo.

**Adendo de 2026-10-17:** T19.50 define nomes claros e portáveis; T19.51 acrescenta a flag
experimental de inversão compra↔venda, desligada por padrão. T19.52–54 entregam o Ultra:
regras por hora/dia/semana/mês e contexto causal, que escolhem configurações suportadas
com prioridade, fallback e rastreio. Avaliar a política inteira em backtest completo/OOS;
não concatenar vencedores escolhidos retrospectivamente. Inversão de intenção não é
reversão de posição aberta. O primeiro preset manual não depende da conclusão do Ultra.

**Complemento:** T19.55 entrega o Default versionado e prioritário; T19.26/50 incluem Nome do
preset informado pelo usuário e identificação automática por metadados. Maximalista é o
rótulo do perfil FatorLucro. [Prompt único F19/F20/UI](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md) e
[matriz de validação](propostas/VALIDACAO_F19.md) aceitam replay operacional nativo MT5/DEMO
com recorte histórico ágil quando o ativo estiver indisponível online, sem exigir operação
ao vivo para cálculos/estrutura e sem substituir backtest estatístico por replay de QA.

**Lotes e parciais:** T19.56/57 estruturam volume fixo/por risco, entrada com mais de um
lote e agenda de reduções por quantidade/% com saldo e proteção explícitos. Reaproveitar
dimensionamento e parcial simples existentes; validar parciais múltiplas/gradiente antes
de declarar suporte. Implementação inclui UI/preset/Expert e reconciliação de custos/PnL,
sem inflar contagem de operações a partir das parcelas. Detalhe na especificação §6.3.

### Pesquisa futura — FRP, Fluxo Relativo do Preço

Registrar grupos de 3/4 indicadores correlacionados entre si e com movimento do preço,
com concordância direcional e possível utilidade no Expert. Coeficientes exemplificativos
0,60/0,70/0,80/0,90 serão estudados; não representam taxa de acerto ou segurança operacional.
[Conceito e etapas FRP-00–04](pesquisa/FRP_FLUXO_RELATIVO_PRECO.md).
**ESTUDO FUTURO/P3, após consolidação da base F13/F18.** Sem implementação ou fórmula
definitiva e sem bloquear F19/presets/Ultra; primeiro avaliar redundância e contribuição OOS.


## Fase 20 — Robustez da pesquisa, execução e ciclo de estratégias

**Todas as dezesseis sugestões da avaliação foram aceitas pelo proprietário em
2026-10-17. Entrega atual: documentação T20.0, sem implementação.**
F20 qualifica as frentes existentes, com mapa de cobertura Q01–Q16 e trinta fichas
T20.1–T20.30. Não cria outros backtester/store/ledger/registro de presets/executor/fila.
Cada extensão tem dono único e consome a base anterior integrada; o backlog A–J conserva
sua identidade. As 57 fichas F19 não foram renumeradas nem substituídas.

- [Requisitos, contratos, rastreabilidade e marcos](propostas/ROBUSTEZ_PESQUISA_EXECUCAO.md).
- [Fichas de implementação e verificação](propostas/PLANO_F20_ROBUSTEZ.md).
- [Prompt único para o agente executor](propostas/PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md).
- [UI: requisitos atuais, refinamentos posteriores e experimento gráfico](propostas/UI_ORGANIZACAO_GRAFICOS_PRIORIDADES.md).

Ordem de investimento: referências de cálculo/patrimônio flutuante e dados identificáveis;
compatibilidade/margem/custos/paridade por evento; reprodução e protocolo de pesquisa;
percurso completo até preset validado/UI; acompanhamento/recuperação; carteira no segundo
momento. Recursos podem antecipar lotes pesados. Primeiro passo T19.1 se pendente; T20.1
estende seu mesmo mapa. Inventário já comprovado não é refeito.

T20.3 distingue drawdown patrimonial de saldo encerrado; T20.6 registra qualidade efetiva
e cobertura desconhecida de ticks; T20.12/13 controlam tentativas/reserva e revisam
critérios estatísticos sem prometer zero falso positivo ou uma ordenação universal de
Monte Carlo. T20.14/15 expõem compromissos e contribuição incremental, preservando as
categorias/objetivos F19. Pacotes e evidências T20.16/17 são versionados e invalidados
por dependência; aprovação não equivale a autorização operacional.

O piloto Manual T20.30 não espera Ultra, carteira, FRP ou todo o catálogo; não conclui
o piloto ampliado T19.35, que também exige seleção automática. Seleção automática só é
aceita com protocolo/registro qualificados, e alegação defensiva exige risco patrimonial
explicitado. T20.18–29 tratam acompanhamento, falhas, UI investigativa, recursos, módulos,
terceiros, restauração e release conforme o recorte e suas dependências.

Replay MT5 nativo continua aceito para QA operacional quando o ativo estiver fora de
pregão; rede/fill ao vivo mantêm prova DEMO própria quando necessária. Sem testes REAL.
FRP, agentes autônomos de criação/promoção, aprendizado por reforço, reotimização contínua,
alta frequência e expansão indiscriminada de indicadores permanecem posteriores/P3.

**Priorização da UI:** UI-A01–A10 entram em T19.30–34/T20.22/23 com seus serviços:
modos Analisar/Compor/Validar e comparar, contexto compacto, editor operacional por grupos,
gráfico principal, tabela/inspetor ligados, hierarquia visual, estados/seleção preservados
e adaptação/teclado/performance. A primeira tela de referência usa o percurso simples;
gráficos de sensibilidade, comparação e relações entram quando suas análises existirem.
T20.22 define o padrão de layout e T20.23 conecta inspeção temporal, sem ciclo de dependência.
Continuam Tkinter/ttk/Matplotlib. Densidade alternável e perfis completos de disposição
(UI-P01/P02) são refinamentos P2; Lightweight Charts (UI-X01) é experimento P3 não iniciado,
com futura prova comparável/decisão arquitetural. Nenhum desses itens futuros bloqueia
o aceite atual ou autoriza migração de tecnologia agora.

**Execução consolidada:** enviar somente o bloco do prompt único, sem concatenar os
antigos prompts F19/F20 ou mensagens do chat. Inclui Default/Manual nomeado/lotes/parciais,
Q01–Q16/UI e a retificação de validação: replay nativo pode concluir aceite funcional
histórico fora do pregão; só aspectos específicos de execução ao vivo ficam pendentes.
Prompts parciais mantêm seus caminhos como referências para o documento único.

## Marcos (cada marco = versão publicável)

| Marco | Versão | Critério de pronto |
|---|---|---|
| M0 — Instala sozinho | 0.2.0 | `install.bat` e `install.sh` concluem em máquinas limpas (checklist T0.3); CI verde |
| M1 — Base confiável | 0.3.0 | T1.1–T1.6 concluídas; reextrair o mesmo período não duplica nem falha; extração interrompida retoma de onde parou |
| M2 — Linux de verdade | 0.4.0 | T2.1–T2.5; extração M1 de 1 mês no Linux gera o mesmo resultado que no Windows (teste de paridade) |
| M3 — Sem cliques | 0.5.0 | T3.1–T3.3; `mt5x update` agendado via cron / Agendador de Tarefas mantém a base em dia |
| M4 — Manutenível | 0.6.0 | T4.1–T4.4; cobertura de testes ≥ 60% no núcleo (`database_manager`, `historical_extractor`, `mt5_backend`) |
| M5 — Escala | 1.0.0 | T5.1–T5.4; exportação Parquet, TimescaleDB opcional, ticks |
| M6 — SDK no host atual | 1.1.0 | T10.1–T10.8 concluídas e verificadas no Linux (Wine); um robô criado com `mt5x robots new` passa por `mt5x robots check` do zero |
| M7 — SDK publicado | 1.2.0 | M6 + T10.W (checklist do Windows cumprido) + T10.9 (pacote publicado) |

## Ordem recomendada de execução (uma tarefa = um PR)

1. T0.3 (validação manual dos instaladores; pode ser feita por um humano)
2. T1.1 → T1.5 → T1.4 → T1.2 → T1.3 → T1.6 → T1.7 → T1.8
3. T2.1 → T2.2 → T2.3 → T2.4 → T2.5 → T2.6
4. T4.3 (provedor falso; facilita testar as fases seguintes) → T4.1 → T4.2
5. T3.3 → T3.1 → T3.2 → T3.4
6. T4.4, T4.5
7. T5.x conforme a necessidade
8. F6 (T6.1 → T6.8) já concluída; novas estratégias seguem o roteiro em docs/estrategias.md ("Para desenvolvedores")
9. F7 (T7.1 → T7.2) já concluída; novos painéis entram em `mt5_extracao/ui/`
10. F8: T8.0 → T8.1 → T8.2 → T8.3 → T8.4 → T8.5 → T8.6 → T8.7 → T8.8 (T8.9 em paralelo depois da T8.5)
11. F9 (T9.1 → T9.3) já concluída
12. F10, em três trilhas que podem andar em paralelo (arquivos diferentes):
    - ciclo e qualidade: T10.1 → T10.4 → T10.5
    - lado MQL5: T10.2 → T10.3 → T10.6
    - superfície pública: T10.7 → T10.8 → T10.9 (a T10.9 só depois da T10.W)
    - opcionais, depois das trilhas: T10.10 (depende de T10.3 e T10.6) e T10.11 (depende de T10.4)
    - F11, pedida pelo dono do projeto antes da T10.11: T11.1 → T11.2 → T11.3 → T11.4
    - T10.W quando houver uma máquina Windows; até lá, cada tarefa acrescenta o que falta conferir ao
      checklist em [validacao_instaladores.md](validacao_instaladores.md)
13. F13 (MT5x Analytics), planejada: T13.1 → T13.2 → T13.3 → T13.4 só em Python, em paralelo com a F12; T13.5 → T13.6 → T13.7 → T13.8
    mexem no HADOUKEN e dependem da F12 (veja as dependências de cada tarefa)
14. F14 (plataforma modular), backlog: a ordem em dez etapas está em [propostas/README.md](propostas/README.md); começa pelas decisões e travas
    (etapa 0) e pelos dados (etapa 1, que é a F13)
15. F17 (modernização visual): T17.1 → T17.2 → T17.3 → T17.4 → T17.5; apresentação somente, sem alterar cálculos, contratos ou regras operacionais
16. F19, evolução pedida em 2026-10-17: T19.1 → contratos/dados → piloto manual → gestão temporal
    e geração defensiva/PF → catálogo completo e UI integrada. A ordem por capacidade e os
    gates entre repositórios estão no [plano F19](propostas/PLANO_F19_PILARES_PRESETS.md).
17. F20, qualificação transversal aceita em 2026-10-17: mapa T20.1 sobre T19.1 → cálculos/
    dados/fidelidade → protocolo/reprodução → percurso Manual com UI/replay → observação/
    recuperação; carteira posterior. Não esperar toda F19 para iniciar referências e
    recursos; seguir [as dependências por ficha](propostas/PLANO_F20_ROBUSTEZ.md).
18. MT5 Plus, a nova interface ([especificação](propostas/MT5_PLUS_ESPECIFICACAO.md), fases F0–F10 do Plus): F0–F2, o
    Analisar da F9 (T20.22-LAB1), o Compor completo, a triagem A/B/C, os experimentos, as campanhas por ativos × TFs, a matriz de
    resultados e as campanhas de padrões T13.4 de Validar, o primeiro recorte de Dados (qualidade, resample offline e
    exportação), Configurações › Recursos, o primeiro recorte de Robôs, a Atividade (trabalhos, retrato, auditoria e comandos) Backtests (estratégia, lote e guia) a Visão geral (carteira com risco até o stop, alertas e trava) o Dossiê (fotografia DASH de ativo ou robô) as ações de risco maior de Recursos com o diagnóstico a leitura do Operar (gráfico e histórico do dia) a Performance (recortes da conta e o livro de operações dos robôs) o Calendário (visão anual e o dia por robô e ativo) a Minha base de Dados (colunas do Tk, favoritos, benchmark e bateria de backtests) as Características do Laboratório (store de `analytics features`) a segurança de Robôs (bateria, contrato, arquivos e Dossiê do robô) a automação de Recursos (limites, automação opt-in e pastas) as Consultas da base do Laboratório (catálogo, inventário, derivadas, execuções e matrizes do estudo) a consulta de Relações salvas (recibos gravados) as Séries congeladas no corte (observações e SMA canônicas) e a inspeção das capacidades do Super ATR estão em revisão nos PRs #441 → #477, em rascunho e sem negociação. Qualificar e os pendentes de Validar
    dependem da linha do Pilar Operacional (#429 → #435) chegar a master. O piloto de MP-DAT-02 cobre
    primeira carga e atualização de séries nativas por ativo e timeframe, gráfico com origem explícita e estudo salvo
    e reproduzido. O relógio sazonal automático cobre a MetaQuotes-Demo de M1 a H1
    ([§18.2.1ap](propostas/MT5_PLUS_ESPECIFICACAO.md#1821ap-dados-e-laboratório--extração-e-estudo-por-ativo-e-timeframe-11122026)).
    Em Dados, o relatório de qualidade por bloco exibe os horários repetidos recebidos da fonte,
    além das lacunas na janela de sessão e das duplicidades medidas na série persistida.
    BD05 observou aberturas H4/D1 reais de EURUSD e GBPUSD na MetaQuotes-Demo em março e outubro.
    O fechamento em UTC e o primeiro recebimento da barra finalizada aguardam evidência por símbolo e sessão.
    Analisar informa essa pendência para o perfil sazonal legado. [Registro BD05](dados/BD05_TEMPO.md).
    O PR #483 estende a apresentação de Operar a Analisar e aplica os controles de curvas a
    Preset × ativos, Performance, Calendário, Backtests e Robôs. [Escopo por tela](propostas/MT5_PLUS_ESPECIFICACAO.md#controles-de-gráfico-nas-outras-áreas-do-plus).
    O calendário dos demais períodos, outros servidores e a recuperação de minutos ambíguos seguem no pilar de Dados. As fases seguintes
    usam os donos e gates já registrados, sem fila paralela (tabela §18): F4 espera E14-CALC-01/METRIC-01; F6 e F7
    esperam Safety qualificada por modo de conta e E14-SCOPE/EXEC desde o primeiro envio em netting/exchange; F10
    depende de T8.8 e da decisão D9 do proprietário.

As fases F1 e F2 são independentes e podem ser executadas em paralelo por
agentes diferentes, **desde que não editem os mesmos arquivos ao mesmo tempo**
(conflitos esperados: `mt5_connector.py`, `historical_extractor.py`).

## Fora do escopo (por ora)

- macOS: o pacote MetaTrader5 não existe e o Wine no macOS é instável. A arquitetura da ponte (F2) permitiria suportá-lo no futuro.
- Envio de ordens **pelo Python**: o código deste projeto nunca chama `order_send`. A partir da F8 o aplicativo
  instala, inicia, monitora e para robôs MQL5, e quem opera é o robô dentro do MT5, pela camada `Safety/` do
  HADOUKEN (veja [robos.md](robos.md)). Conta real fica desligada por padrão. O SDK (F10) não muda isso:
  ele ajuda a escrever o robô MQL5; o envio de ordens continua sendo só do robô.
- Tradução de código Python **livre** para MQL5: a T10.10 gera MQL5 só a partir de estratégias **declaradas**
  (indicadores e condições de um conjunto suportado). `gerar_sinais` escrito à mão continua sendo portado por quem
  desenvolve.
- Envio automático ao MQL5 Market e licenciamento: a T10.11 confere e empacota; o envio é feito pela pessoa, na
  área do vendedor do MQL5.com.
- Bases em nuvem gerenciadas (AWS RDS etc.): basta apontar T5.2 para o host.

**G19.6 — Lápis/coloração:** catálogo prioritário do extrator, séries reais e dependência MQL5 instalada/compilada pelo SDK. [Contrato e evidências](propostas/G19_6_LAPIS_COLORACAO.md). Indicadores múltiplos/agrupamento permanecem G19.7.

**G19.7 — Indicadores múltiplos:** dependência de séries revisada e compilada junto ao Expert, conservando bibliotecas anteriores. [Contrato](propostas/G19_7_INDICADORES_AGRUPADOS.md); composição e validação nativa em andamento.

**G19.8 — Distribuição:** composição identificada para o atalho habitual, com ativos gráficos, fingerprint manual e preservação do canal aceito/dados. [Procedimento e evidências](propostas/G19_8_DISTRIBUICAO.md). Validação final em andamento.
## Laboratório — extensão inicial solicitada em24/10/2026

**Atualização após o reteste:** implementação parcial, correções e expansões
pendentes conforme LAB-01…10 acima. T20.22-LAB1 acrescentou a exploração de séries
reais no Laboratório existente:
mesma estratégia entre TFs, preço/indicador, matriz direcional, defasagens e
cobertura, com CLI/SDK e ampliação por monitor. Acesso ao gerador Default/Manual
reutiliza os contratos operacionais; correlações não aplicam regras automaticamente.
[Contrato, inventário e próximas frentes](sdk/laboratorio_series.md).
Comparação financeira da mesma revisão de preset, inspetor temporal vinculado,
convergência dos catálogos nativo/histórico e gerador automático mantêm seus donos,
dependências e aceites próprios. O pilar de dados não é reimplementado nesta frente.
