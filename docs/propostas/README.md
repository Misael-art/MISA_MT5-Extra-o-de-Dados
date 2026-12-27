# Roadmap integrado HADOUKEN + mt5x: plataforma modular

> **Situação: backlog de planejamento. Nada aqui foi implementado por causa deste documento.** Registrado em
> 2026-10-13 a pedido do dono do projeto. Cada tarefa começa em `PROPOSTO` (ou `PLANEJADO`, quando já existe como
> tarefa do plano) e só muda de estado com evidência verificável.

Objetivo: evoluir o HADOUKEN (robôs MQL5) e o mt5x (dados, pesquisa e validação em Python) para uma plataforma
modular de pesquisa, desenvolvimento, validação e operação de robôs, **sem mudar o comportamento atual** enquanto
cada passo não for validado.

## Extensão — qualquer ativo e qualquer agente (05/12/2026)

Diagnóstico e três preparações, implementadas no App em 05/12/2026:
[DIAG_PLATAFORMA_ATIVO_AGENTE_20261205](DIAG_PLATAFORMA_ATIVO_AGENTE_20261205.md).
PREP-INS-01 (dossiê do instrumento), PREP-AGN-01 (perfil do agente, contrato
versão 1 ainda válido) e PREP-ULT-01 (Ultra por tríade). Testes sem MT5 real
no Linux. Windows e o terminal real não foram executados.
A fila P0 de 13/11/2026 permanece na frente quando compartilhar arquivo ou
resultado. Listas atuais de símbolos e Experts são amostras, não o universo.

## Extensão — combo dinâmico do Ultra (05/12/2026)

Cinco agentes com código no App e aceite automatizado ainda sem execução
neste host: [COMBO_ULTRA_AGENTES_20261205](COMBO_ULTRA_AGENTES_20261205.md).
Onda 1: AGT-REG-01 (porteiro de regime) e AGT-CUSTO-01 (corte de custo).
Onda 2: AGT-FALHO-01 (rompimento falho). Onda 3: AGT-PREG-01 (pregão do
símbolo) e AGT-SAIDA-01 (saída de tempo e de sessão). Cada ID é uma PR.
A fila P0 de 13/11/2026 permanece na frente quando compartilhar arquivo ou
resultado. Este registro não altera o runtime.

## Extensão — estudo do laboratório (06/12/2026)

Avaliação não definitiva de filtro e de saída:
[ESTUDO_LAB_FILTRO_20261206](ESTUDO_LAB_FILTRO_20261206.md).
EST-LAB-01 (uma admissão por família e por direção; a contagem está em
`combo_book.family_admission` e o filtro continua hipótese), EST-LAB-02
(fração do MFE ainda presente no fechamento, com a saída por devolução como
hipótese separada) e EST-LAB-03 (a pausa do Expert já está na régua). Outro
agente pode explorar as mesmas funções. A contagem não recusa entrada. O
teste focado dela não foi executado neste host. Este registro não desloca
a fila P0 de 13/11/2026.

## Extensão Fase 18 — relações e aderência dos setups

Planejada a pedido do dono em 2026-10-15: indicadores entre si, com movimentos futuros e com ganhos/perdas dos
Experts; estabilidade temporal, convergências, candidatos a presets, consulta local e API posterior.
Não altera a contagem original dos dez épicos; é uma frente detalhada ligada aos épicos A/I e às Fases 13/16/17.
Especificação e tarefas T18.0–T18.9: [RELACOES_INDICADORES_SETUP.md](RELACOES_INDICADORES_SETUP.md).
**Só o planejamento foi entregue; as funcionalidades estão pendentes.**

## Extensão Fase 19 — pilares, presets e catálogo de estudos

Planejada em 2026-10-17 para integrar os pilares de dados (mercado e operações), operacional
(entrada, orientação normal/invertida, ganho, stop, filtros) e estratégico (setups HADOUKEN),
com Default como primeiro preset e categorias Manual, Defensivo, Maximalista (Fator de lucro)
e Ultra, nome do Manual escolhido pelo usuário e padronização portável para identificação.
Gestão da conta tem etapa posterior.
Não muda a contagem histórica dos dez épicos nem duplica seus contratos/store/Composer.

Referências: [especificação](PILARES_DADOS_OPERACAO_PRESETS.md),
[catálogo completo](CATALOGO_F19_INDICADORES_SETUPS.md) e
[plano T19.0–T19.57](PLANO_F19_PILARES_PRESETS.md),
[prompt único para o executor](PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md) e [matriz de validação](VALIDACAO_F19.md).
Só documentação entregue; cada capacidade nova precisa de implementação e evidência própria.
Primeiro passo: T19.1 reconcilia donos e dependências com B/C/D/E/F/H/I e F13/F16/F18.
A seleção de timeframe já existe pela T17.28; a integração de presets será verificada sem
criar seletor duplicado. Regras ausentes de Madrid/Black Box/37–48 setups ficam explícitas.
T19.50–54 detalham o adendo de nomes, inversão experimental e Ultra condicional;
Ultra exige política causal reproduzível, não seleção retrospectiva dos melhores intervalos.
T19.55 define o Default; T19.26/50 detalham o nome informado no Manual.
Replay operacional nativo é aceito quando o ativo não estiver disponível online;
estrutura e cálculos usam suas verificações/testes/backtests, conforme a matriz.
T19.56/57 detalham gestão de lotes/exposição e saídas parciais simples/múltiplas, com
saldo protegido, UI/preset/HADOUKEN compatíveis e reconciliação de volumes/custos/métricas.

## Extensão Fase 20 — robustez transversal

As dezesseis sugestões de qualificação da plataforma foram aceitas em 2026-10-17.
[Requisitos Q01–Q16](ROBUSTEZ_PESQUISA_EXECUCAO.md), [fichas T20.1–T20.30](PLANO_F20_ROBUSTEZ.md)
e [prompt único executor](PROMPT_CONSOLIDADO_DESENVOLVIMENTO_MT5.md) detalham cálculos/patrimônio, dados/experimentos
reproduzíveis, qualidade/compatibilidade, margem/custos/capacidade, paridade por evento,
protocolo/seleção/ablação, pacote/evidências, observação/recuperação, carteira posterior,
UI investigativa, recursos e conformidade/segurança/restore/release.

**T20.0 entregue como documentação; implementação e qualificação pendentes.** O mapa T20.1
estende T19.1 e vincula cada alteração ao dono anterior ou à extensão F20, sem dois PRs
para o mesmo escopo. Não altera a contagem histórica de 10 épicos/133 tarefas nem as
57 fichas F19. O primeiro ciclo Manual não espera catálogo completo/Ultra/carteira/FRP;
seleção automática exige registro/protocolo qualificados e risco defensivo considera
patrimônio aberto. Cálculos/estrutura, OOS, replay funcional e DEMO ao vivo mantêm aceites
próprios. Não há autorização de operação REAL nem promoção automática por este registro.

**UI priorizada:** [requisitos atuais e propostas posteriores](UI_ORGANIZACAO_GRAFICOS_PRIORIDADES.md)
detalham UI-A01–A10 nos donos T19.30–34/T20.22/23. Organização por modos/contexto/editor,
gráficos e inspeção ligados, legibilidade, adaptação e recuperação acompanham capacidades
reais. Alternância de densidade/perfis completos UI-P01/P02 ficam P2; componente financeiro
especializado UI-X01 fica EXPERIMENTO/P3 não iniciado. Sem nova fase, alteração de contagem,
migração ou troca de renderer agora; primeiro validar a tela de referência na base atual.

O prompt único reúne F19/F20/UI, nomes/Default/lotes/parciais e validação em ambiente
MT5 DEMO com replay aceito fora do pregão. Enviar apenas seu bloco ao agente; os caminhos
PROMPT_F19_EXECUCAO.md/PROMPT_F20_EXECUCAO.md são referências de compatibilidade, sem
blocos concorrentes. O anexo antigo que exigia execução ao vivo em todos os casos foi
retificado; replay histórico não comprova condições específicas de rede/fill ao vivo.

## Painel modular — design aprovado e cobertura

[Painel modular — design aprovado, cobertura e atividades](PAINEL_MODULAR_COBERTURA.md):
mockup aprovado e 13 recortes PM-00–PM-12 com donos, dependências e critérios de aceite.
Planejamento documental; implementação começa por G-02, sem promover capacidades
operacionais pelo inventário.

## Onde está cada épico

| Épico | Assunto | Repositório responsável | Documento | Tarefas |
|---|---|---|---|---|
| A | Base de dados e inteligência de mercado | mt5x | [EPICO_A_ANALYTICS.md](EPICO_A_ANALYTICS.md) | 15 |
| B | Framework modular de estratégias | HADOUKEN (integração: mt5x) | `Documentation/HADOUKEN_2/propostas/EPICO_B_FRAMEWORK_MODULAR.md` no HADOUKEN | 11 |
| C | Estratégias e indicadores | HADOUKEN e mt5x (par Python) | `.../EPICO_C_ESTRATEGIAS.md` no HADOUKEN | 12 |
| D | Mecanismos de entrada e execução | HADOUKEN (`Safety/`) | `.../EPICO_D_EXECUCAO.md` no HADOUKEN | 16 |
| E | Gestão de posições e saídas | HADOUKEN | `.../EPICO_E_POSICOES.md` no HADOUKEN | 13 |
| F | Gestão global de carteira | HADOUKEN (leitura: mt5x) | `.../EPICO_F_CARTEIRA.md` no HADOUKEN | 12 |
| G | Painel HADOUKEN | HADOUKEN (abertura e travas: mt5x) | `.../EPICO_G_PAINEL.md` no HADOUKEN | 17 |
| H | Estatísticas avançadas | HADOUKEN e mt5x | `.../EPICO_H_ESTATISTICAS.md` no HADOUKEN | 15 |
| I | Pesquisa, otimização e validação | mt5x | [EPICO_I_PESQUISA_VALIDACAO.md](EPICO_I_PESQUISA_VALIDACAO.md) | 13 |
| J | IA e agentes de desenvolvimento | mt5x e HADOUKEN | [EPICO_J_IA_AGENTES.md](EPICO_J_IA_AGENTES.md) | 9 |

Total: **10 épicos, 133 tarefas** (131 no registro inicial; A-15 e G-17 acrescentadas em 2026-10-13). O repositório HADOUKEN é `Misael-art/projeto-indicadores-mt5`; a evolução da
biblioteca `Misael-art/mt5x-safety` está descrita no `ROADMAP.md` de lá. As referências de estudo estão em
[REFERENCIAS.md](REFERENCIAS.md).

## Convenções do backlog

- **Identificador:** letra do épico e número (`A-03`, `D-07`). Não reaproveita a numeração `T<fase>.<n>` do
  [PLANO_DE_TRABALHO.md](../PLANO_DE_TRABALHO.md). Quando a proposta **já é** uma tarefa do plano, a entrada diz
  qual (`é a T13.1`) e não repete os passos: o detalhe mora no plano.
- **Campos de cada tarefa:** o quê e por quê, repositório, prioridade, complexidade, status, módulos existentes,
  dependências, pré-requisitos, riscos, critérios de aceite e testes.
- **Estados:** `PROPOSTO → PLANEJADO → EM DESENVOLVIMENTO → EM TESTE → VALIDADO → CONCLUÍDO`. `PLANEJADO` exige
  tarefa detalhada no plano; `VALIDADO` exige a evidência citada; `CONCLUÍDO` exige o merge.
- **Prioridade:** `P0` destrava ou protege as demais (segurança, contrato, decisão); `P1` caminho principal; `P2`
  importante, depois do caminho principal; `P3` experimental ou opcional.
- **Complexidade:** `P` (dias), `M` (uma a duas semanas), `G` (várias semanas), `GG` (precisa ser quebrada antes de
  começar). São estimativas de ordem de grandeza, não prazos.

## Ordem de implementação

Na ordem de dependência técnica. Uma etapa não começa interface que dependa de componente ainda inexistente.

| Etapa | O que entrega | Tarefas principais | Depende de |
|---|---|---|---|
| 0. Decisões e travas | Decisões abaixo tomadas; critério de bateria para o que hoje ela não cobre; pendências da Safety 7.1 fechadas | B-01, B-11, I-13, G-16, G-01 | — |
| 1. Dados confiáveis | Calendário, barras por sessão, guarda de características com data de disponibilidade | A-01, A-02, A-04, A-05, I-07 | 0 |
| 2. Contratos, sem mudar comportamento | Os seis contratos e o adaptador dos robôs atuais, com a paridade intacta | B-02 a B-08, D-01, E-01, E-05, E-06 | 0 |
| 3. Execução e carteira de base | Ordens pendentes no executor, cancelamento, recuperação após reinício, orçamento e reserva de risco | D-02, E-10, E-13, F-01 a F-05, F-09 a F-12 | 2 |
| 4. Livro de estatísticas | Negócio, ordem, posição, operação e ciclo como coisas distintas; KPIs conciliados | H-01 a H-10, H-14 | 3 |
| 5. Conteúdo analítico e publicação | Volume, sazonalidade, regimes, hipóteses, notícias no histórico; retrato lido pelos robôs | A-06 a A-10, A-13, A-15, C-12 | 1, 2 |
| 6. Estratégias de referência e Composer | Módulos de sinal novos, combinação sem duplicar código, teste de execução separado do sinal | C-01 a C-10, B-09, B-10, I-02, I-06 | 2, 4 |
| 7. Gradiente Linear | Grade fixa e dinâmica, ciclo e cesta, com orçamento agregado | D-06, D-07, E-11, E-12, F-06 a F-08, H-12 | 3, 4 |
| 8. Painel completo e inteligência | Painel modular recolhível com as abas; tela de inteligência dos ativos | G-02 a G-15, A-14, H-11, H-13, H-15 | 4, 5, 7 |
| 9. Avançados e experimentais | Execução algorítmica, grades de hedge, anti-martingale, aprendizado de máquina, agentes | D-08 a D-16, C-11, A-03, A-11, A-12, I-09 a I-12, J-01 a J-09 | 6, 7, 8 |

## Dependências críticas

1. ~~O executor não cria ordem pendente.~~ **Resolvida em 2026-10-13 (D-02):** o `HDK_SafeExecutor` cria, altera
   e cancela ordens limite, stop e stop-limite, validadas no Strategy Tester. Boleta, reteste, níveis fixos e
   Gradiente deixam de estar travados por isso; continuam dependendo do orçamento agregado (item 2).
2. **Não há orçamento de risco agregado.** O guardião (`HDK_AccountGuardian`) só observa. F-04 e F-05 são
   pré-requisito de qualquer mecanismo que abra mais de uma ordem por decisão (grade, fracionamento, scale-in).
3. **Conta netting nunca foi testada** e não há ativo da B3 no host. Tudo o que depende de posição por nível
   (alvo e stop por nível, grade de hedge, estatística por contribuição) fica bloqueado em netting até F-11.
4. **A paridade dos seis robôs é a régua da refatoração.** B-08 só é aceito com os mesmos números do lado MQL5.
5. **A bateria de segurança não tem critério para o que não é robô de sinal automático** (painel manual, grade,
   execução fracionada). I-13 e G-16 vêm antes de qualquer um deles operar.
6. **O backtester Python é otimista em custo e não limita margem.** A evidência que libera operação vem do
   Strategy Tester com ticks reais (I-07, I-08).
7. **A T13.1 fornece calendário histórico observado em M1** para as barras derivadas (A-02). A grade semanal futura
   do terminal e feriados externos ainda não foram enriquecidos.

## Compatibilidade e segurança (valem para todas as tarefas)

- **A arquitetura atual é preservada.** Módulo novo entra ao lado; nada existente é renomeado ou substituído sem
  necessidade registrada.
- **Compatibilidade retroativa dos robôs existentes:** os seis robôs de estratégia, o painel e o sentinela
  continuam compilando e com a mesma paridade a cada passo.
- **Contratos versionados.** O contrato do robô versão 1 ([sdk/contrato.md](../sdk/contrato.md)) **continua
  válido** até existir uma migração formalmente especificada (B-11).
- **Evolução controlada da `mt5x-safety`:** ela segue sendo cópia versionada da `Safety/` do HADOUKEN. Toda mudança
  na camada pede versão nova da biblioteca, teste do SDK e nova paridade dos seis robôs.
- **Risco individual e global:** toda entrada passa no limite do robô (`HDK_RiskGuard`) e, quando existir, no da
  conta (guardião).
- **Toda ordem é enviada, alterada ou cancelada pelo `HDK_SafeExecutor`.** Nenhum módulo novo chama `OrderSend`.
  O Python nunca envia ordens.
- **Netting e hedging:** todo mecanismo declara em qual tipo de conta vale e é testado nos dois, ou fica bloqueado
  no que não foi testado.
- **Estado persistente e reconciliação:** o que gere mais de uma ordem grava estado e se reconcilia com o
  terminal ao reiniciar.
- **Regras de validação para estratégias avançadas:** definidas em I-13 antes de qualquer uso; conta real nunca é
  o padrão.
- **As restrições atuais de martingale, grid e preço médio não são removidas nesta etapa.** O que hoje é proibido
  pelo contrato e pela bateria continua proibido; as propostas que tocam nisso (D-06 a D-10, D-15) dependem de
  uma política aprovada (`AveragingPolicy`, plano do HADOUKEN 2.0) e de avaliação própria.
- **Histórico e bases de dados preservados:** mudanças de schema são aditivas; barras, execuções e validações
  gravadas continuam legíveis.
- **Windows e Linux/Wine** são plataformas de primeira classe; o que só o Windows confirma vai para o checklist de
  [validacao_instaladores.md](../validacao_instaladores.md).

## Lacunas identificadas no código atual

Levantadas lendo o código em 2026-10-13. "Existe" quer dizer que o arquivo está lá, não que foi validado em operação.

| Assunto | O que existe | O que falta |
|---|---|---|
| Agregação de timeframes | `mt5x resample` (pelo relógio, até D1, só timeframes do MT5) | Sessão, calendário, cobertura por barra, timeframes customizados, Renko |
| Guarda de características | Indicadores calculados na hora (`strategies/indicators.py`, `study.py`) | Persistência versionada com data de disponibilidade |
| Estratégias Python | Seis (`ema_atr`, `donchian`, `bb_rsi`, `orb`, `pullback`, `squeeze`) e estratégias declaradas (`declared.py`) | MACD, retorno à média dedicado, price action, candlestick, Renko, VWAP, aprendizado de máquina |
| Motor MQL5 | `HDK_StrategyRobot.mqh`: sinal (`HDKSignal`) e saídas (`HDKExitRules`) no mesmo robô | Separação em contexto, sinal, execução, posição e risco; Composer |
| Execução | Mercado, ordens pendentes (desde a `mt5x-safety` 1.2.0), fechamento total e parcial, alteração de stop, break-even e trailing por ATR | Quem use as pendentes além da boleta do painel (níveis, reteste), grade, fracionamento, TWAP/VWAP |
| Carteira | `HDK_PortfolioRegistry` e sentinela que só observam; `mt5x portfolio` | Orçamento, reserva, líder, bloqueio, reconciliação, netting |
| Permissões | `ENUM_HDK_PERMISSION` e operações supervisionadas no executor | Nunca foram executadas; dependem do guardião |
| Painel | v7 com cinco abas (a quinta é a boleta de ordem pendente limite e stop, G-05) e três disposições | Recolhido, as outras abas novas e boletas, módulos |
| Estatísticas | `HDK_TradeStats` por magic; matriz de resultados no mt5x | Livro por operação e ciclo, custos, comparação com backtest |
| Validação | Walk-forward, robustez e Monte Carlo para estratégias; bateria; paridade | Múltiplos testes, sobreajuste, teste de execução separado do sinal, critério para painel e grade |
| IA | CLI para agentes (`mt5x --json`), scripts antigos em `Tools/` do HADOUKEN | Agentes com permissão definida, diagnóstico, explicações com evidência |

## Decisões que exigem aprovação do dono do projeto

| # | Decisão | Trava |
|---|---|---|
| 1 | Um painel de operação manual pode operar em demo só com a leitura do código aprovada, ou a bateria ganha critério próprio para painéis. **Respondida em 2026-10-13: em conta demo o painel manual opera sem bloqueio, salvo se a pessoa religar o bloqueio** (T12.L4 do plano). Conta real segue sem critério | G-16 |
| 2 | Política para preço médio controlado (`AveragingPolicy`): quem pode usar, com quais tetos e qual avaliação | D-06 a D-10, D-15 |
| 3 | Onde moram os contratos do framework (no HADOUKEN, na `mt5x-safety` ou em biblioteca nova) e como versionam. **Proposta em [DECISOES_CONTRATOS_E_CALENDARIO.md](DECISOES_CONTRATOS_E_CALENDARIO.md)**: duas pastas, uma biblioteca, uma versão | B-02 a B-07, B-11 |
| 4 | De onde vem o calendário de sessões e quem mantém feriados. **Respondida em 2026-10-14 para T13.1:** passado observado em M1, metadados de `symbol_info`, âncora de sessão configurável; sem enriquecimento externo nesta etapa. A grade semanal e feriados ficam para depois | A-02 |
| 5 | Série contínua de futuros só para estudo ou também para características de execução | A-01, A-03 |
| 6 | Conta netting: abrir uma conta de teste com ativos da B3 antes de qualquer mecanismo por nível | F-11 |
| 7 | Limite de autonomia dos agentes de IA: o que podem fazer sem confirmação humana | J-09 |
| 8 | Aprendizado de máquina: só como filtro de pesquisa ou também como sinal em demo | C-11 |
| 9 | Ordem entre a Fase 12 (HADOUKEN 2.0) e a Fase 13 (Analytics) quando disputarem o mesmo tempo | etapas 1 e 3 |

## Pré-requisitos da primeira implementação

A T13.1 é Python-only e usa a decisão 4 registrada acima; ela não depende dos contratos MQL5 da decisão 3 nem exercita
operações supervisionadas. A decisão 3 e a operação supervisionada da T12.1 continuam pré-requisitos das etapas que
integram contratos e execução. A paridade dos seis robôs foi medida novamente como linha de base na Fase 12.
