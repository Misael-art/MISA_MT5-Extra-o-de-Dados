# MT5 Plus · implementar e demonstrar as correções da auditoria de 20/12/2026

Você é o agente designado para corrigir a experiência do MT5 Plus. Execute as 13 frentes na ordem do
[roadmap](../ROADMAP.md#mt5-plus-ux), valide cada alteração e entregue um painel de **antes e depois** das telas.
O objetivo é que a pessoa consiga identificar a fonte e a validade de cada número, controlar o que será processado,
interpretar o resultado e voltar à origem sem perder a seleção. Use os 54 casos deste documento como roteiro de aceitação.

**Comece por UX-01.** Em uma conta sintética, selecione “7 dias” em Performance, abra Calendário e volte.
Registre o período efetivo e os valores antes de editar. No ensaio histórico, um resultado de −6 em 6 operações dava
lugar a +53 em 15. O primeiro era o intervalo selecionado e o segundo, o mês. Preserve os dois valores e mostre
claramente o que cada um representa. Não altere fatos ou fórmulas para produzir coincidência.

## Preparação

1. Leia os `AGENTS.md` aplicáveis, o [handoff](../../CONTINUAR_AQUI.md), a [continuidade](../continuidade.md),
   o [plano de trabalho](../PLANO_DE_TRABALHO.md#mt5-plus-ux), a
   [especificação](../propostas/MT5_PLUS_ESPECIFICACAO.md) §§11, 13, 14, 17 e 18 e a
   [matriz de paridade](../../tests/fixtures/mt5_plus_parity.json). Confirme no código o comportamento de cada tela.
2. A referência visual foi a prévia `29c0583b1c49bc7d10375c496f010bff718245d0` do PR #590 na linha
   `tarefa/mt5-plus-retomada-avulsa`. Verifique a revisão atual, as mudanças posteriores, o remoto, os PRs e o destino do
   atalho. O checkout aberto pode pertencer a outra frente e conter edições locais. Preserve-as. Use a raiz oficial,
   o ambiente gerenciado e o método de isolamento previsto no projeto. Evolua o Plus e respeite o congelamento do Tkinter.
3. Na raiz MT5X, procure `state/linux/auditoria-ux-20261220/`. Consulte `MT5-Plus-avaliacao.html`, `Plano-de-acao.csv`,
   `Roteiro-de-verificacao.csv`, `telas/` e `ensaio/LEIA-ME.md`. Use `Validacao-antes-depois.csv` como modelo e
   preserve os originais. As capturas são referências históricas. A imagem
   `proposta-visual.jpg` é uma proposta de leitura. Produza todas as evidências da nova execução com a aplicação real.
   Se o acervo privado estiver em outro host, use a receita abaixo e identifique o que foi reproduzido.
4. Use configuração e dados de teste isolados. Preserve a auditoria original e a base habitual. Mantenha a ponte e a
   negociação nativa desligadas no ensaio. Não envie ordens nem altere permissões, proteções ou políticas para obter
   uma demonstração. Não modifique estratégia, regra de cálculo, custo ou risco para melhorar o resultado aparente.
   Se uma alteração passar a envolver pesquisa de indicadores ou estratégias, aplique antes a metodologia do projeto.
5. Faça a verificação de capacidade do host antes de cargas pesadas. Respeite o Fôlego, as reservas, a fila única e os
   limites de CPU, RAM, disco e temperatura. Execute as validações em série. Use os comandos do projeto com as proteções
   existentes. Avance nas partes independentes se um ambiente ou requisito estiver indisponível.

## Cenário de referência e resultados esperados

Reutilize a receita de `ensaio/cenario.py` em um local novo de ensaio. Se ela faltar, reproduza esses fatos sintéticos pelo
serviço canônico. Mantenha a data de referência de **20/12/2026** em um relógio de teste ou um intervalo equivalente
reproduzível. Não altere o relógio do host. Registre as duas extremidades da janela, a convenção de inclusão e o fuso.

- **Mercado.** Três séries entre 14 e 15/12, EURUSD M5 com 400 barras, EURUSD M15 com 135 e GBPUSD M5 com 400.
  GBPUSD M15 ausente. Sem laudo de extração. Separe o caso de precisão inválida do caso com preços válidos.
  Estes dados e o histórico da conta são conjuntos independentes.
- **Conta gravada.** Conta fictícia 42, servidor de ensaio UTC+0, sem moeda comprovada e sem recibo de sincronização.
  Os pares abaixo indicam dia de dezembro e líquido por operação. Para cada posição, lance entrada e saída de uma unidade
  no mesmo dia, com 20 minutos de intervalo, comissão de −1 em cada negócio e bruto na saída igual ao líquido mais 2.
  Comece às 10h UTC e acrescente uma hora por posição em ciclos de cinco. Alterne EURUSD e GBPUSD a partir de EURUSD.
  Repita as origens 0, 7 e 23 nessa ordem.

  `01/+20  02/−12  03/0  04/+35  07/−18  08/+15  09/−6  10/+17  11/+8  14/−20  15/+14  16/+6  17/−11  18/+12  18/−7`

| Recorte | Resultado de controle |
|---|---|
| Histórico completo | 30 negócios, 15 operações, bruto +83, custos −30, líquido +53. Manual +18, Magic 7 +13 e Magic 23 +22. |
| Denominadores | 8 ganhos, 6 perdas, 1 zerada. Acerto 8/15 = 53,3% e 8/14 = 57,1% entre as decididas. Em 14 dias com operação, 8 positivos, 5 negativos e 1 neutro. |
| Sete dias por saída | 6 operações, 3 ganhos, 3 perdas, bruto +6, custos −12 e líquido −6. A atividade manual totaliza −31. |
| 18/12 | GBPUSD +12 e EURUSD −7, bruto +9 e custos −4. Um dia com duas operações e líquido +5. |
| SIM manual isolado | Capital inicial 10.000. Limite 60. Reserva 12, restam 48. Ao expirar sem execução, voltar a 60 após recibo. Em nova intenção aceita no prazo, entrar a 100 e sair a 105 com duas comissões de 1. Líquido +3, saldo e patrimônio 10.003, exposição 0. A conta gravada mantém +53. |

O ensaio original chegou à revisão 6 do diário de SIM. Use a revisão realmente emitida no novo percurso. Reproduza ainda
operação cruzando datas, zero válido, ausência de amostra, sincronização incompleta e correção pendente. Trate “Hoje”,
“Últimas 24 horas”, “Ano até hoje” e “Últimos 365 dias” como recortes diferentes. Declare quando a sessão do instrumento
ainda não estiver qualificada e qual referência de tempo foi usada.

### Medidas de partida a repetir

| Tela | O que ocorreu na prévia | Como avaliar a diferença |
|---|---|---|
| Escala | De 100% a 130%, a raiz passou de 16 para 20,8 px. Corpo, título, seção, seletor e menu ficaram em 14, 22, 16, 12,5 e 14 px. | Comparar valores calculados e disponibilidade dos controles em cada escala. |
| Calendário | Em +35, texto do valor com contraste de 2,42 para 1 no escuro e 2,50 para 1 no claro. Em −20, 3,56 e 3,47 para 1. O título de 18/12 ficou a 13 px do topo atrás da barra de 56 px. | Medir data, valor e contagem no fundo composto. Conferir foco e altura real da barra após quebras de linha. |
| Laboratório | Página de 9.175 px antes do cálculo. Seletor terminando em x = 1.370 para 1.265 px úteis. | Comparar acesso às etapas, largura visível, deslocamento necessário e retenção dos campos. |
| Tabelas | Ranking ocupava 1.509 de 987 px disponíveis, operações 1.381 de 987, catálogo 1.795 de 1.017 e eventos 604 de 473. | Medir a largura útil após a mudança. Confirmar identificação durante a leitura e acesso ao conteúdo integral. |
| Navegação | A 880 px, 11 de 11 destinos estavam sem nome na árvore de acessibilidade. Em 1280 × 800 o detalhe do primeiro robô surgia a 889 px do topo. | Conferir nomes e página ativa. Registrar a posição e o elemento em foco imediatamente após a ação e no retorno. |

As medidas acima caracterizam o ensaio de referência. Meça novamente a versão encontrada. Derive rótulos, moedas,
quantidades, datas, totais e prazos da fonte em uso. As frases e números dos casos são exemplos de aceite.

## Ciclo obrigatório por alteração

1. **Reproduzir.** Confirmar a tela e a causa na versão de partida. Capturar o estado anterior estabilizado, registrar o
   comando ou clique, o resultado efetivo e a métrica a verificar. Para interações, guardar também o estado de transição
   e o desfecho. Se o caso já estiver resolvido, demonstrá-lo e preservar o teste de regressão.
2. **Corrigir.** Trabalhar no componente ou serviço responsável. Preservar a fonte oficial dos valores e as ações já úteis.
   Manter uma tarefa do plano por PR. Uma correção transversal pode cobrir vários casos, desde que todos recebam evidência.
   Resolver primeiro os riscos de escopo e significado. Guardar a edição ou comunicar o descarte antes de mudar de contexto.
3. **Testar.** Criar ou ampliar a regressão que falha antes da correção, onde aplicável. Executar os testes relevantes e
   conferir o fluxo pelo launcher oficial, incluindo falha e recuperação. Comparar o que aparece com a resposta do serviço,
   a seleção efetiva, o recibo e o arquivo reaberto quando houver. Em ações assíncronas, ensaiar mudança durante a espera,
   resposta atrasada, duas abas e reinício quando pertinentes. Impedir aplicação ao alvo errado ou reenvio duplicado.
4. **Comparar.** Repetir o mesmo roteiro com a versão corrigida, na mesma janela e com o mesmo perfil, dados, tema,
   densidade, escala, zoom, seleção e posição inicial. Guardar evidência de desfecho e de retorno. Para rolagem e foco,
   comparar a posição produzida pela ação, sem reposicionar manualmente a tela para favorecer o resultado.
5. **Registrar.** Inspecionar as imagens salvas, conferir alvo e legibilidade, atualizar o painel e o quadro de status.
   Corrigir regressões e repetir os casos afetados pelos componentes comuns. Seguir a ordem abaixo. Havendo bloqueio real,
   manter a parte pendente com causa e próximo ensaio e continuar nas tarefas independentes.

## Correções e regressões na ordem do roadmap

Cada caso pertence a uma frente principal. Os números adicionais são repetições obrigatórias quando o componente afetado
for compartilhado. Os arquivos indicados são pontos de partida da versão auditada. Procure as telas em
`mt5_extracao/api/web/js/views/`, os componentes comuns em `web/js/` e `web/css/` sob a mesma API e os serviços em
`mt5_extracao/api/`. Confira a implementação atual antes de alterar.

<a id="ux-01"></a>
### UX-01 · Contexto

**Interface e serviços · F2/F4 · MP-CAL-01, MP-PERF-03.** Unificar o recorte e identificar exceções, relógio e sessão. Mostrar −6 em 6 saídas nos 7 dias e +53 em 15 no mês, inclusive ao voltar.

Definir uma única seleção de conta, período, fuso, origem, ativo e robô. Indicar em cada painel a seleção efetiva. Se o painel tiver calendário próprio, mostrar a exceção onde se escolhe o período.

**Aceite conjunto.** Reconciliar cartões, curvas, tabela, CSV e detalhe com as mesmas chaves. Testar virada de dia e ano, entrada e saída em datas diferentes, e restauração após voltar.

**Regressões relacionadas** · 11, 13. Revisar `app.js`, `performance.js`, `calendar.js` e `performance_view.py`. Os testes iniciais em `tests/` incluem `test_mt5_plus_facts_browser.py`, `test_mt5_plus_palette_browser.py`, `test_mt5_plus_api.py`.

- [ ] **Caso 10 · Performance.** Hoje não é o mesmo que as últimas 24 horas.
  Separar Hoje, Últimas 24 h e Ano até hoje de intervalos móveis. Mostrar limites, fuso, total da base e N do recorte. Usar “sem amostra” para quedas não estimáveis.
  **Verificar.** Criar saída às 23h50 de ontem e consultar às 00h10. Só Últimas 24 h deve incluí-la. Ensaiar N=0, uma operação zerada e histórico incompleto separadamente.

- [ ] **Caso 12 · Calendário.** Sete dias continuam no topo, mas o total volta ao mês inteiro.
  Manter mês e ano como referência e realçar o intervalo escolhido com seu total. Ao mostrar uma referência mensal independente, deixar explícito que o filtro só incide sobre o recorte. Incluir os dias zerados e trazer a legenda de cores para o topo.
  **Verificar.** Na mesma conta e por saída, ver −6,00 em seis operações no recorte e +53,00 em 15 no mês. Explicar 14 dias por 8 positivos, 5 negativos e 1 zerado.

- [ ] **Caso 54 · Calendário SIM.** Há continuidade numérica entre três telas.
  Mostrar a grade ou resumo diário primeiro na área de Calendário. Dar a cada ambiente seu relógio e fonte junto ao título. Ligar saldo e curva aos detalhes de Performance.
  **Verificar.** Selecionar o dia da saída em SIM e alcançar os dois negócios em uma ação. Ler o fuso antes do total e voltar ao histórico da conta sem trocar ou somar registros.

<a id="ux-02"></a>
### UX-02 · Escopo das ações

**Dados e Backtests · F9 · MP-PAR-01, MP-PAR-04.** Revisar séries visíveis e ocultas antes do lote. Só processar as chaves confirmadas. Invalidar a revisão se a seleção mudar.

Fixar uma lista revisável de ativo e intervalo até a confirmação. Se a seleção mudar, atualizar o resumo e pedir nova revisão. Separar “Desmarcar visíveis” de “Limpar tudo”.

**Aceite conjunto.** Filtrar EUR, marcar os dois intervalos e depois filtrar GBP. O resumo antes de iniciar precisa listar EURUSD M5 e M15 e informar que estão ocultas. O pedido deve corresponder ao resumo.

**Regressões relacionadas** · 28, 29. Revisar `data.js` e `backtests.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_data_browser.py`, `test_mt5_plus_api.py`, `test_mt5_plus_monitor.py`.

- [ ] **Caso 15 · Dados.** É possível sair de uma série para cinco destinos.
  Separar base local de coleta no terminal. Preencher a coleta pela linha escolhida e explicar o requisito de conexão no próprio botão. Priorizar origem, cobertura, lacunas e atualidade na tabela.
  **Verificar.** Sem terminal, abrir o histórico local em dois passos, sem tentativa de conexão. Identificar qual intervalo será atualizado antes de confirmar.

- [ ] **Caso 16 · Dados.** A seleção visível funciona, mas o botão muda de lugar.
  Reservar uma área fixa para revisar o lote, com visíveis, ocultas, intervalos e alertas. Renomear a seleção para “Marcar visíveis”.
  **Verificar.** Alternar filtros com a seleção ativa. Confirmar no resumo as duas séries corretas e o aviso de defasagem, sem deslocamento do controle.

- [ ] **Caso 17 · Dados.** O botão de lote permanece ativo com toda a seleção escondida.
  Mostrar junto ao botão “2 selecionadas fora do filtro · EURUSD M5, M15”, Ver seleção e Limpar tudo. Manter a confirmação final por série.
  **Verificar.** Com “gbp” na busca e nenhuma linha visível marcada, as duas séries de EURUSD precisam estar identificadas antes de abrir o lote. No ensaio original, a execução não foi iniciada.

<a id="ux-03"></a>
### UX-03 · Significado dos números

**Performance e Calendário · F4 · MP-PERF-02, MP-PERF-09.** Distinguir atividade manual, robôs, negócios, operações e dias. Conciliar bruto, custos e líquido. Diferenciar ausência, zero e revisão pendente.

Separar origens e robôs. Apresentar valores com moeda ou “moeda não informada”. Declarar contagens por etapa. Preservar resultado, custos, operações excluídas e explicação da exclusão.

**Aceite conjunto.** Usar casos com manual isolado, um robô, dois robôs, nenhuma operação, zero efetivo e revisão pendente. Cada título e denominador deve continuar verdadeiro.

**Regressões relacionadas** · 10, 12, 49. Revisar `performance.js`, `calendar.js`, `simulation.js` e a projeção de conta. Os testes iniciais em `tests/` incluem `test_mt5_plus_account_facts.py`, `test_mt5_plus_facts_browser.py`, `test_mt5_plus_simulation_browser.py`.

- [ ] **Caso 05 · Performance.** O total confere. A confiabilidade recebe pouco destaque.
  Colocar líquido, custos, drawdown e amostra na primeira faixa com uma curva compacta. Exibir “moeda não informada” quando faltar. Destacar cobertura e ausência de recibo. Chamar os extremos de maior e menor resultado, reservando cor para o sinal do valor.
  **Verificar.** Ver líquido, risco, N, ressalva e tendência em 1280 × 800. Conferir +53,00 e os dois denominadores, com e sem operação zerada.

- [ ] **Caso 07 · Performance.** As séries se distinguem bem, mas a linha sugere movimento entre operações.
  Usar degraus para o realizado, marcadores de fechamento e uma leitura conjunta no mesmo instante. Renomear para “Por origem” ou “Robôs e manual”.
  **Verificar.** Em horário sem fechamento de uma série, a leitura mantém o último acumulado. A soma dos três no último ponto é 53 e ocultar séries não muda a amostra.

- [ ] **Caso 08 · Performance.** O dia zerado quase desaparece no eixo.
  Exibir “14 dias com operações · 15 operações” e marcar zero com um ponto neutro. Permitir abrir o dia pelas barras, com quantidade e componentes do líquido. Manter tabela acessível.
  **Verificar.** Distinguir 03/12 zerado de um dia sem observação. Abrir 18/12 e conferir +12 e −7 em duas linhas.

- [ ] **Caso 11 · Performance.** Em sete dias, o sinal muda e a origem manual vira “robô”.
  Comparar apenas robôs nos cartões de robôs ou assumir “Melhor e pior origem”. Unir bruto, custos e líquido numa decomposição compacta com sinais e unidade.
  **Verificar.** Neste ensaio, identificar Magic 0 como atividade manual. Ao filtrar sete dias, o total permanece −6,00, com 3 ganhos e 3 perdas. Os custos que inverteram o resultado ficam visíveis.

- [ ] **Caso 51 · Simulação.** Os recibos explicam a diferença entre negócio e operação.
  Renomear para “Líquido dos ciclos fechados” e mostrar contagem em campo distinto. Levar hora, preço, quantidade, comissão e saldo para a primeira vista. Manter identificadores completos disponíveis para cópia.
  **Verificar.** Diferenciar um ciclo fechado, dois negócios e três unidades líquidas sem rolar lateralmente. Repetir com entrada e saída em dias distintos.

<a id="ux-04"></a>
### UX-04 · Legibilidade

**Design e interface · F2/F4 · MP-CAL-02, §11.13.** Ampliar tipografia e gráficos de fato. Medir contraste nos dois temas e abrir o detalhe com título e Fechar visíveis.

Usar tipografia relativa, texto adaptado ao preenchimento, margem de rolagem dinâmica e foco no destino. Respeitar redução de movimento também na rolagem programática.

**Aceite conjunto.** Testar 100/115/130%, temas claro e escuro, uma e duas linhas de cabeçalho, teclado e zoom real. Preservar o conteúdo e atender aos contrastes do §11.13.

**Regressões relacionadas** · 06, 25, 39. Revisar `app.css`, `app.js`, `calendar.js` e componentes de gráfico. Os testes iniciais em `tests/` incluem `test_mt5_plus_palette_browser.py`, `test_mt5_plus_data_browser.py`, `test_mt5_plus_facts_browser.py`.

- [ ] **Caso 03 · Configurações.** A escala muda, mas o texto medido fica igual.
  Converter tamanhos centrais em unidades relativas e repassar a escala aos gráficos. Permitir que textos e barras quebrem linha sem cobrir controles.
  **Verificar.** Comparar 100%, 115% e 130%. A 130%, o corpo de 14 deve se aproximar de 18,2 px e o seletor de 16,25 px. Verificar eixos, foco e tabelas.

- [ ] **Caso 13 · Calendário.** O detalhe abre com a data e o botão Fechar encobertos.
  Reservar a altura real do cabeçalho na rolagem, mover o foco ao título e restaurá-lo na célula ao fechar. Mostrar junto ao dia a unidade e o horário de referência.
  **Verificar.** Com barra em uma e duas linhas, abrir o dia por teclado e mouse. Data, Fechar e primeiro total devem estar totalmente visíveis. Retornar à célula de origem.

- [ ] **Caso 14 · Calendário.** A cor mais forte esconde o valor mais importante.
  Escolher tinta pelo fundo já composto ou reduzir a saturação do preenchimento. Reservar cor forte para uma faixa e manter os sinais. Levar a legenda até o topo da grade.
  **Verificar.** Medir texto em ambos os temas, em todos os níveis de intensidade e estados de foco. Exigir pelo menos 4,5 para 1 para data, valor e quantidade.

- [ ] **Caso 40 · Calendário.** O tema claro repete o problema de contraste.
  Usar o contraste da cor composta, incluindo fundo e opacidade, nos testes do componente. Manter cada quantidade ao lado do respectivo sinal e usar termos completos quando couberem.
  **Verificar.** Comparar as capturas 14 e 40. Garantir leitura sem cor e sem separação entre sinal e contagem. Confirmar também com escala maior e cores de alto contraste do sistema.

<a id="ux-05"></a>
### UX-05 · Recuperação

**Navegação e conexão · F1–F3 · MP-INS-03, MP-DAT-02.** Diferenciar serviço, terminal, coletor e base. Levar à subseção correta e dar saídas locais. Explicar o bloqueio de preço sem contorná-lo.

Endereçar tela e subseção diretamente. Distinguir serviço local, terminal, coletor, base e simulador. Para cada erro mostrar causa, consequência, ação segura e detalhes opcionais.

**Aceite conjunto.** Seguir um aviso até a seção exata em uma janela nova e numa já usada. Testar conexão perdida e recuperação sem dados antigos apresentados como atuais.

**Regressões relacionadas** · 15, 18, 19. Revisar `overview.js`, `settings.js`, `instances.js`, `equity.js` e `market_desk.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_instances.py`, `test_mt5_plus_instance_probe.py`, `test_mt5_plus_facts_browser.py`, `test_mt5_plus_equity.py`.

- [ ] **Caso 01 · Visão geral.** O aviso explica a desconexão, mas esconde a saída local.
  Concentrar o problema em um aviso com estado das proteções e duas ações visíveis, Conectar e Explorar base local. Vincular cada alerta à correção do ativo afetado.
  **Verificar.** Sem terminal e com três séries, enxergar as duas saídas e o estado da trava sem rolar. Nenhuma posição desconhecida pode aparecer como encerrada.

- [ ] **Caso 02 · Configurações.** O link para Conexão abriu Aparência.
  Fazer o link endereçar a aba e focar seu título, mesmo com outra preferência salva. Usar “Serviço local conectado” e “Terminal indisponível” com objetos explícitos.
  **Verificar.** Abrir o aviso em janela nova e após visitar outra aba. Os dois caminhos devem abrir Conexão e instâncias sem acionar o terminal.

- [ ] **Caso 04 · Configurações.** A tela promete menos do que já oferece.
  Dizer “Só a principal fornece dados às telas” junto de Instâncias. Traduzir o estado, oferecer diagnóstico e mostrar detalhes técnicos sob demanda. Separar conexão, visibilidade da janela e fuso SIM.
  **Verificar.** Com duas instâncias, identificar a fonte em uso e o efeito de Ver, Ocultar e Conectar antes de clicar. O ensaio original não abriu o MT5.

- [ ] **Caso 22 · Operar.** O bloqueio de SIM é correto, mas faltam instruções de reparo.
  Mostrar fonte, condição que falhou, último dado válido e ação de diagnóstico. Vincular à revisão da série sem arredondar preços por conveniência e manter a suspensão.
  **Verificar.** Uma série de precisão inválida permanece bloqueada, com motivo e caminho de inspeção. Outra série válida permite entrar no replay somente após nova leitura e validação.

- [ ] **Caso 41 · Performance.** Patrimônio bloqueia gravações sem identidade.
  Explicar “A conta gravada permite consultar operações. Para coletar patrimônio, conecte a mesma conta e confirme a moeda”. Oferecer o link direto à conexão e uma ação para o histórico quando disponível.
  **Verificar.** Sem conta, identificar o impedimento e como corrigi-lo. Com conta de teste, verificar amostra atrasada, quebra da curva nas lacunas e troca de identidade.

- [ ] **Caso 42 · Performance.** Ordens ainda não lidas aparecem como desconhecidas.
  Identificar a conta resolvida na própria barra. Expor pré-requisitos da sincronização, intervalo e diferença entre atualizar e reconciliar. Vincular Pendentes e Negócios diretamente.
  **Verificar.** Em três estados, mostrar mensagens próprias para nunca sincronizada, sincronizada sem ordens e sincronizada com ordens. A auditoria cobriu o primeiro.

<a id="ux-06"></a>
### UX-06 · Modos de operação

**Operar e simulação · F2/F5 · MP-INS-06, MP-CHT-08.** Distinguir gráfico, replay, cenário e fonte da cotação. Identificar carteira e efeito antes de agir. Manter o alcance local de Emergência SIM.

Reunir a seleção de modo e explicitar identificação, origem do preço, unidade, revisão e efeito de cada ação. Manter restrições nativas e confirmações. Separar bloquear novas entradas, cancelar pendências e encerrar posições.

**Aceite conjunto.** Em sessão exclusivamente fictícia, comparar duas carteiras e um cenário bloqueado. Conferir destino e recuperação do recibo. A interface nunca deve sugerir que a parada local alcança o terminal.

**Regressões relacionadas** · 22, 44, 46. Revisar `operate.js`, `indicator_chart.js`, `market_desk.js` e `simulation.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_operate_visual.py`, `test_mt5_plus_chart_trading.py`, `test_mt5_plus_simulation_browser.py`.

- [ ] **Caso 19 · Operar.** A série chega certa, mas a tela abre deslocada.
  Ao trocar de tela, posicionar o título ou o painel solicitado abaixo da barra. Colocar “Base · 400 de 1000 · servidor · última barra em…” sobre o gráfico e diferenciar limite solicitado de cobertura.
  **Verificar.** Abrir pelo fim da lista de Dados. Identificar tela, ativo, período, fonte, relógio e última data sem rolar. Restaurar a posição da lista apenas ao voltar.

- [ ] **Caso 20 · Operar.** O indicador é legível, a ação de destaque é discreta.
  Nomear o grupo “Sobre o preço”, separar visibilidade de promoção com texto visível e exibir unidade e limites 30/70 em cada estado. Manter linha vertical e leitura sincronizada.
  **Verificar.** Adicionar RSI, identificar a última leitura sem depender da cor, promover, restaurar o preço e conferir que as 400 barras e a série selecionada foram mantidas.

- [ ] **Caso 21 · Operar.** Promover o RSI preserva a referência do preço.
  Reunir a escolha do ambiente em uma barra de modos. Mostrar o gráfico primeiro, com uma gaveta para os cenários de teste. Preservar as origens e os históricos distintos.
  **Verificar.** Na escolha entre roteiro isolado, replay e cotação do terminal, reconhecer que preço será usado e onde o resultado ficará, antes de abrir controles.

- [ ] **Caso 23 · Emergência SIM.** O limite da ação está declarado, mas o verbo pode ser mais preciso.
  Escrever “Bloquear novas entradas nas 2 carteiras do cenário local”. Mostrar uma lista do que muda e do que permanece, com o identificador do diário e vínculo ao resultado.
  **Verificar.** Sem confirmar, uma pessoa deve conseguir dizer qual ambiente e carteiras seriam afetados e quais posições permaneceriam. Esc deve voltar ao acionador. No ensaio original não foi disparado nenhum bloqueio.

- [ ] **Caso 45 · Operar.** O risco antecipado está presente, mas fica longe da decisão.
  Reunir carteira, lado, quantidade, custo e impacto em um bloco de revisão. Mostrar limite antes e depois, com unidade e prazo. Separar comandos da carteira das ações da intenção.
  **Verificar.** Antes de reservar uma unidade fictícia, conseguir ler custo de ida e volta 2, reserva 12 e disponível após a reserva 48. Distinguir a carteira selecionada da conta inteira.

<a id="ux-07"></a>
### UX-07 · Versão do resultado

**Dossiê e navegação · F2/F9 · MP-PAR-08.** Vincular abrir, baixar e voltar ao objeto, ao corte e à revisão corretos. Trocar parâmetros sem manter conteúdo de outra rota.

Separar filtros em edição de relatório gerado. Escrever nome, intervalo, origem e corte no próprio comando. Processar mudanças nos parâmetros da rota e dar acesso à fotografia anterior por um caminho identificado.

**Aceite conjunto.** Gerar para um robô, trocar para ativo, gerar de novo e voltar. Conferir o alvo real de cada link e o arquivo aberto. Repetir entre SIM e gerador sem recarregar.

**Regressões relacionadas** · 37, 49. Revisar `dossier.js`, `app.js` e `simulation.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_simulation_browser.py`, `test_mt5_plus_api.py`.

- [ ] **Caso 33 · Dossiê.** O robô acompanha a navegação. O período fica ambíguo.
  Adaptar a instrução por modo e mostrar rótulo permanente e escolha entre execuções existentes. Explicar o que o corte inclui. Trocar textos técnicos por detalhes opcionais.
  **Verificar.** Abrir pelo catálogo e por uma série. Cada modo deve mostrar somente campos e limites pertinentes e a chave da fonte escolhida antes da geração.

- [ ] **Caso 34 · Dossiê.** Um arquivo pode existir sem haver evidência.
  Usar título “Tendência EMA+ATR · sem execução até este corte”, resumo de cobertura e ação para consultar o histórico. Traduzir os estados e disponibilizar os códigos no detalhe.
  **Verificar.** Gerar com e sem execução e com uma fonte não integrada. A pessoa deve distinguir dado inexistente, integração ausente e conteúdo omitido antes de exportar.

- [ ] **Caso 35 · Dossiê.** Ao mudar para EURUSD M15, os links ainda apontam para o robô anterior.
  Distinguir edição de resultado aplicado. Ao mudar qualquer campo, marcar “Relatório anterior · robô …” e pedir Gerar novamente antes da exportação atual. Manter uma opção identificada para a fotografia anterior.
  **Verificar.** Alterar modo, símbolo, período, data e fuso separadamente. Em todos os casos identificar o corte exato do arquivo antes da ação e evitar substituir silenciosamente uma fotografia válida.

- [ ] **Caso 36 · Dossiê.** A nova geração identifica o ativo e deixa dúvidas sobre cobertura.
  Explicar separadamente a última barra disponível e o último estudo ou fato elegível ao corte. Adicionar link para a origem com o mesmo ativo e intervalo. Apresentar horário local e UTC juntos.
  **Verificar.** Ao selecionar uma base que só contém barras, mostrar que não existe análise elegível e orientar onde gerá-la sem recalcular automaticamente nem alterar o corte.

- [ ] **Caso 52 · Dossiê SIM.** A revisão congelada preserva a explicação do resultado.
  Dar prioridade visual a revisão, horário, origem e líquido. Agrupar assinatura e JSON em Comprovação técnica, com cópia acessível. Desativar a seleção de período em revisões imutáveis.
  **Verificar.** Conferir os mesmos números com a captura 49 e deixar inequívoco o que é fotografia e o que é estado atual. Preservar o identificador completo na exportação.

- [ ] **Caso 53 · Dossiê.** O mesmo endereço mostra duas telas até recarregar.
  Identificar a rota por área e parâmetros efetivos. Incluir “Novo dossiê” na fotografia. Restaurar o título, foco e revisão certos no histórico do navegador.
  **Verificar.** Alternar entre duas revisões, gerador e Voltar sem recarregar. A mesma rota deve produzir o mesmo tipo de tela antes e depois da recarga.

<a id="ux-08"></a>
### UX-08 · Estado da simulação

**Interface e serviço SIM · F2 · SIM · MP-PLN-05, MP-RSK-01.** Separar prazo, reserva, execução e proteção. Conciliar expiração e ciclo de +3 pelos recibos. Impedir aceite vencido e reenvio indevido.

Exibir tempo restante, prazo absoluto e confirmação no local da ação. Separar valor proposto, reservado, executado e protegido. Tratar atraso sem reenviar. Manter a validação no serviço.

**Aceite conjunto.** No vencimento, exibir “sem execução” após confirmação, 0 reservado e 60 disponíveis. No ciclo seguinte, campos editáveis não devem indicar proteção até o recibo afirmativo.

**Regressões relacionadas** · 23, 45, 50, 51, 52, 54. Revisar `simulation.js`, `simulation_price.js` e serviço do diário SIM. Os testes iniciais em `tests/` incluem `test_mt5_plus_simulation.py`, `test_mt5_plus_simulation_browser.py`.

- [ ] **Caso 44 · Performance.** A simulação diferencia o capital inicial de um lucro inexistente.
  Exibir uma barra rotulada de perda consumida, reserva e disponibilidade. Agrupar eventos por intenção, com evolução do estado e detalhes completos expansíveis.
  **Verificar.** Com duas carteiras, identificar o que está reservado, o que foi realizado, o limite restante e a origem de cada evento. Os cartões devem continuar marcados como fictícios.

- [ ] **Caso 46 · Simulação.** O prazo de cinco segundos depende da leitura de um relógio absoluto.
  Mostrar contagem regressiva e hora limite, distinguir “disponível agora” de “após outra reserva”. Ao vencer, substituir o aceite por conferência de estado e consultar o diário, preservando a autoridade do serviço.
  **Verificar.** Observar o limite antes, durante e depois dos cinco segundos. Sem nova intenção, não sugerir que outro valor foi debitado. Em atraso de rede, sinalizar confirmação pendente.

- [ ] **Caso 47 · Simulação.** O serviço rejeita o aceite vencido. O retorno fica distante.
  Deixar um recibo junto à ação com “Prazo encerrado · sem execução · 12 liberados”. Anunciar uma vez, preservar o foco e oferecer iniciar nova intenção sem repetição automática.
  **Verificar.** Simular aceite após o limite. Mostrar a revisão e o saldo conciliado no ponto da ação. Se faltar confirmação, manter estado desconhecido até nova consulta.

- [ ] **Caso 48 · Simulação.** Valores de stop e alvo aparecem mesmo sem proteção aplicada.
  Dar destaque persistente ao estado Sem proteção. Separar Proposta de Proteção vigente, com recibo e quantidade coberta. Recolher testes de falha em área de ensaio avançado.
  **Verificar.** Antes de aplicar, o estado deve permanecer sem proteção mesmo com campos preenchidos. Após aplicação confirmada, distinguir valores propostos e vigentes. Nenhuma ação neste roteiro alcança o terminal.

- [ ] **Caso 49 · Simulação.** A posição encerrada chega corretamente à Performance.
  Adaptar a introdução ao modo e construir a legenda a partir da base real do eixo. Fixar origem SIM, carteira e revisão no conjunto inteiro. Ligação direta do cartão ao evento de saída.
  **Verificar.** Conferir o mesmo +3 nos cartões, curva, dia e dossiê. A conta gravada de 15 operações deve permanecer independente, sem somar o cenário local.

<a id="ux-09"></a>
### UX-09 · Acesso por teclado

**Design e interface · F2 · MP-CMD-01, §13.5.** Garantir nomes dos 11 destinos, teclado, foco e retorno no menu, paleta e catálogo. Validar em torno de 900 px.

Manter nome programático e rótulo disponível no foco. Anunciar novos detalhes, posicionar o foco e devolvê-lo à origem. Expor subtelas na paleta.

**Aceite conjunto.** Em 880, 900 e 901 px, localizar 11 nomes distintos com leitor de tela e teclado. Abrir a primeira e a última linha e voltar mantendo o filtro e a posição.

**Regressões relacionadas** · 02, 13, 23. Revisar `app.js`, `app.css` e `robots.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_palette_browser.py`, `test_mt5_plus_facts_browser.py`.

- [ ] **Caso 31 · Robôs.** Selecionar uma linha não revela o resultado na área visível.
  Abrir o detalhe na própria linha ou em painel acessível. Mover o foco para seu título, marcar a seleção e oferecer Voltar ao catálogo com posição preservada.
  **Verificar.** Selecionar a primeira e a última linha por mouse e teclado. O nome e a primeira ação do detalhe precisam aparecer imediatamente.

- [ ] **Caso 38 · Navegação.** A paleta já oferece um bom caminho por teclado.
  Incluir destinos de leitura e subtelas com nomes cotidianos, como Conectar, Histórico de testes e Estudos salvos. Sempre abrir a preparação de ações com efeito, sem executá-las.
  **Verificar.** Testar paleta por clique e atalho nos navegadores suportados. Validar setas, Enter, Esc, busca sem acento e foco de retorno com leitor de tela.

- [ ] **Caso 39 · Navegação.** Quando o menu encolhe, os destinos perdem o nome.
  Dar nome acessível permanente a cada link, manter texto oculto apenas visualmente, oferecer rótulos no foco e botão Expandir menu. Adotar ícones coerentes por função.
  **Verificar.** Para larguras abaixo, igual e acima de 900 px, exigir 11 nomes únicos, indicação de página ativa, foco visível e acesso por teclado. Confirmar com leitor de tela.

<a id="ux-10"></a>
### UX-10 · Continuidade do estudo

**Laboratório e Dados · F9 · MP-PAR-03, MP-PAR-09.** Separar tarefas do Laboratório. Manter o estudo, a série e a janela ou motivar a troca de M5, M15 e D1. Eliminar o corte lateral.

Abrir uma tarefa por vez. Compartilhar a seleção quando compatível. Mostrar a diferença e pedir uma escolha quando a tarefa exigir outra série. Permitir acesso direto a salvos, execução e matriz.

**Aceite conjunto.** Partir de EURUSD M5, manter a série ou justificar a troca em cada etapa. Conseguir compor, voltar e revisar a fonte sem rolagem lateral da página nem perda dos campos.

**Regressões relacionadas** · 15, 19, 28. Revisar `laboratory.js`, `study.js`, `compose.js`, `validate.js` e `results_matrix.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_studies.py`, `test_mt5_plus_study_browser.py`, `test_mt5_plus_saved_relations.py`, `test_mt5_plus_campaign_browser.py`.

- [ ] **Caso 24 · Laboratório.** A transição traz a série e abre uma página de 9.175 px.
  Dividir por tarefa com abas endereçáveis Analisar, Compor, Validar e Qualificar. Dar acesso a Recentes, fontes e relações sem perder o estudo ativo. Mostrar “400 disponíveis de até 500”.
  **Verificar.** Ir de Analisar a Compor e voltar sem percorrer os outros formulários. Manter série, seleção e posição do gráfico. Encontrar um estudo salvo pelo nome ou data.

- [ ] **Caso 25 · Laboratório.** O seletor escapa do painel enquanto sobra espaço à esquerda.
  Mover estratégia e fontes abaixo do gráfico em largura total. Permitir quebra de rótulos e largura mínima zero. Usar campos nomeados, com JSON em modo avançado e validação próxima ao campo.
  **Verificar.** Em 1280 × 800 e 130%, escolher o nome mais longo e alterar um parâmetro sem rolar a página lateralmente. Confirmar a associação do rótulo e a recuperação de erro.

- [ ] **Caso 26 · Laboratório.** O estudo começa em M5, Compor sugere M15 e a Triagem usa D1.
  Oferecer “Usar contexto do estudo” e um resumo de diferenças. Se um modo exigir outro intervalo, explicar a compatibilidade e aguardar escolha. Distinguir criar de abrir e ligar a falta do Expert à configuração.
  **Verificar.** Iniciar com M5 e duas periodicidades gravadas. Antes de gerar ou validar, visualizar fonte e janela efetivas. Nenhuma troca silenciosa ou escrita implícita deve ser necessária.

- [ ] **Caso 27 · Laboratório.** A matriz distingue ausência de base de ausência de teste.
  Usar a matriz como ponto de partida. “Sem base” leva à série em Dados e “sem teste” à configuração. Mostrar aprovadas, rejeitadas, inconclusivas e falhas com denominadores. Fixar os rótulos de datas.
  **Verificar.** Em amostra mista, conferir contagens, janela, custos e motivos de exclusão. A captura cobre o estado sem combinações, não a distribuição de uma campanha concluída.

<a id="ux-11"></a>
### UX-11 · Preparação e cobertura

**Pesquisa e Backtests · F3/F9 · MP-DAT-02, MP-PAR-04.** Distinguir barras e laudo. Antecipar cobertura, aquecimento, motor, parâmetros e custos. Retirar taxas sem fonte ou justificar a referência.

Apresentar barras válidas, janela efetiva, aquecimento exigido pelo método, custos e aproximações antes de iniciar. Explicar diferenças de motor. Omitir referências sem fonte.

**Aceite conjunto.** Comparar série curta, série suficiente e dados sem contrato. Explicar o resultado vazio. Conferir após a execução se janela, motor e premissas coincidem com o resumo.

**Regressões relacionadas** · 16, 17, 27. Revisar `data.js`, `backtests.js`, `robots.js` e `backtests_view.py`. Os testes iniciais em `tests/` incluem `test_mt5_plus_data_browser.py`, `test_mt5_plus_individual.py`, `test_mt5_plus_monitor.py`, `test_mt5_plus_api.py`.

- [ ] **Caso 18 · Dados.** Ter barras e ter um laudo são estados diferentes.
  Dizer “400 barras locais · cobertura não verificada”. Oferecer verificar a série local ou explicar que evidência exige nova leitura. Mostrar uma faixa temporal com blocos confirmados, desconhecidos e lacunas.
  **Verificar.** Testar série sem relatório, sem barras e com lacuna confirmada. Cada caso precisa de uma mensagem e uma ação própria, sem prometer que a base é íntegra.

- [ ] **Caso 28 · Backtests.** O botão vem antes das premissas do teste.
  Colocar o botão depois de um resumo de série, datas efetivas, barras elegíveis, custo, motor e parâmetros alterados. Usar rótulos em português e manter as chaves no detalhe técnico.
  **Verificar.** Mudar de M15 para M5 deve atualizar a cobertura. Informar quando uma janela é curta para um método conforme o serviço. Uma amostra sem operações deve explicar a causa conhecida ou a incerteza.

- [ ] **Caso 29 · Backtests.** O guia apresenta “acerto típico” sem amostra visível.
  Distinguir referência editorial de estatística observada. Exigir origem e método para publicar uma faixa ou omiti-la. Dar acesso ao risco na própria linha. Pré-visualizar as combinações possíveis, já testadas e ausentes.
  **Verificar.** Uma pessoa deve identificar quais taxas vieram da própria execução. Em dois ativos por dois intervalos desta base, distinguir três séries presentes da ausente GBPUSD M15 antes de iniciar.

- [ ] **Caso 32 · Robôs.** O intervalo recomendado diverge do pré-selecionado.
  Indicar “intervalos de referência” e “disponíveis na base”. Explicar testes fora da referência. Separar classificação configurada de queda medida e ocultar colunas sem conteúdo.
  **Verificar.** Exibir por que M15 foi escolhido e onde obter H1. Manter teste exploratório permitido quando o contrato aceitar, sempre com identificação do desvio.

<a id="ux-12"></a>
### UX-12 · Exploração

**Resultados e catálogo · F4/F5/F9 · MP-PERF-05, MP-PAR-05.** Ligar curva, dia, linha e recibo. Fixar contexto nas tabelas, oferecer busca, ordenação e colunas úteis. Conferir a saída 6 e as duas linhas de 18/12.

Manter seleção comum entre curva, dia e linhas. Fixar identificação e líquido. Oferecer colunas por finalidade, ordenação e detalhe com cópia de identificadores.

**Aceite conjunto.** Localizar em 18/12 os dois componentes de +5 sem refazer um filtro. Apontar a saída 6 nos dois gráficos de SIM e chegar ao recibo pelo teclado.

**Regressões relacionadas** · 07, 08, 13, 20, 31, 51. Revisar `performance.js`, `calendar.js`, `robots.js`, `simulation_price.js` e `core.js`. Os testes iniciais em `tests/` incluem `test_mt5_plus_account_facts.py`, `test_mt5_plus_facts_browser.py`, `test_mt5_plus_simulation_browser.py`.

- [ ] **Caso 06 · Performance.** O número no eixo perde o contexto do cartão.
  Localizar números e datas também na biblioteca de gráficos. Fixar uma legenda curta de unidade, relógio e amostra. Dar nome visível a “Tornar principal” e manter a navegação acessível durante a rolagem.
  **Verificar.** Ler um ponto por mouse ou teclado, reconhecer a queda de 20 entre 11 e 14/12 e alcançar outra tela sem voltar ao topo.

- [ ] **Caso 09 · Performance.** Comparar exige rolagem horizontal e vertical.
  Fixar identificação e resultado, criar conjuntos de colunas de Resumo, Custos e Auditoria, ordenar por cabeçalho e abrir a linha em detalhe. Explicar a unidade no nome exportado e a base do drawdown.
  **Verificar.** Em 1280 px, confrontar robô, N, líquido, custos e queda sem rolar lateralmente. Na última coluna, manter linha e ativo identificáveis. Conferir o CSV contra o mesmo recorte.

- [ ] **Caso 30 · Robôs.** O bloqueio é inequívoco. O catálogo é difícil de comparar.
  Preservar o bloqueio em uma faixa com detalhes expansíveis. Adicionar busca e filtros por etapa, tipo e compatibilidade. Fixar nome e etapa. Mover chaves internas e importação para ações secundárias.
  **Verificar.** Encontrar um robô compatível com o intervalo e explicar seu estágio e bloqueios sem percorrer colunas ocultas. Importar jamais deve parecer ativar.

- [ ] **Caso 50 · Simulação.** O ponto tem identidade, mas as duas curvas contam posições diferentes.
  Realçar o evento correspondente nos dois gráficos e no diário. Nomear eixos por evento ou etapa e identificar compra e venda com forma e texto. Separar direção da operação do sinal do resultado.
  **Verificar.** Selecionar a saída 6 na lista e localizar o mesmo evento na curva e no diário. Confirmar que a posição ganhou 3, embora sua saída seja uma venda.

<a id="ux-13"></a>
### UX-13 · Retomada

**Atividade e Performance · F2/F9 · MP-PAR-07, MP-PAR-04.** Abrir o resultado pelo evento. Remover caminhos impossíveis no livro vazio. Repetir interrupção, pausa e retorno sem duplicar o trabalho.

Referenciar o trabalho, a fonte e o resultado no mesmo registro. Mostrar ações que têm pré-requisitos atendidos e como atender os demais. Explicar o que foi gravado após uma interrupção.

**Aceite conjunto.** Partir do livro vazio e alcançar importação ou configuração. Em ensaio controlado, recuperar um trabalho interrompido e confirmar que não houve duplicação de registros.

**Regressões relacionadas** · 34, 36, 42. Revisar `activity.js`, `performance.js`, `backtests.js` e monitor. Os testes iniciais em `tests/` incluem `test_mt5_plus_individual.py`, `test_mt5_plus_monitor.py`, `test_mt5_plus_simulation_browser.py`.

- [ ] **Caso 37 · Atividade.** O evento existe, mas sua mensagem requer rolagem.
  Dar largura à mensagem com quebra de linha e expansão, buscar pelo identificador e vincular o evento ao resultado. Transformar instruções em atalhos de revisão, sem disparar tarefas pelo clique.
  **Verificar.** Encontrar o dossiê correto pelo horário e identificador e reabrir o mesmo corte. Diferenciar hora local do evento e UTC do corte. Testar falha, cancelamento e retomada com recibo.

- [ ] **Caso 43 · Performance.** O livro vazio oferece um relatório impossível de configurar.
  Mostrar duas saídas úteis, Importar e Abrir Backtests. Revelar relatório, comparação e regras quando houver execução elegível. Explicar o pré-requisito no lugar do seletor vazio.
  **Verificar.** Com zero execuções, nenhuma ação deve levar a uma escolha impossível. Com uma importação, identificar sua origem e habilitar apenas as análises compatíveis.

<a id="dependencias"></a>
## Completar as capacidades com dependência funcional

Execute estas partes no contexto das frentes anteriores quando houver suporte suficiente. Reavalie o que já foi entregue
desde a auditoria. Preserve a ordem e os responsáveis das fases do produto. Torne as limitações e as alternativas seguras
visíveis desde já. Se faltar contrato ou evidência, registre o responsável e o teste que permitirá retomar. Nunca apresente
um valor sem fonte, um botão inoperante ou uma simulação como integração concluída.

| Frentes e contrato | Entrega e validação necessária |
|---|---|
| UX-01, 03 e 05 · F3/F4 · MP-PERF-01, MP-PERF-04, MP-RSK-01 | Patrimônio intradiário, perda do dia, exposição, margem, limites e proteção por instância. Exigir cobertura do coletor e origem das proteções. Conferir desconexão, lacunas, última atualização e troca de conta. |
| UX-01 e 03 · F4 · MP-CAL-01, MP-CAL-02, MP-PERF-07, MP-PERF-08 | Sessão do instrumento, conferência com o relatório nativo por conta, ativo e origem, excursões favorável e adversa, duração e motivo da saída. Validar por operação, informar resolução e identificar a causa de cada diferença. Preservar os pré-requisitos E14. |
| UX-02, 05 e 11 · F3/F9 · MP-DAT-01, MP-DAT-02, MP-DAT-03 | Cobertura por fonte, ticks, livro de ofertas, fontes públicas, exportação, backup, restauração e mesclagem. Testar integridade, identificação de destino e recuperação em cópia isolada. |
| UX-04, 05 e 09 · F2/F5 · MP-LAY-01, MP-CMD-01 | Atalhos editáveis e layouts com painéis, janelas, colunas e filtros. Reabrir com escala diferente e sem o monitor anterior. Verificar foco, restauração e conflitos de atalhos. |
| UX-06 e 08 · F4/F6/F7 · MP-CST-01, MP-CST-02, MP-PLN-04, MP-PLN-05 | Custos e carteiras por mercado, boleta e proteção nativas dependem do executor MQL5 e da Safety qualificados. Validar isolamento e recusa em SIM. A execução nativa requer autorização e evidência próprias, fora deste ensaio. |
| UX-07 · F9 · MP-PAR-08 | Dossiê com contexto, evidência, validação, validade e seção Surpresa quando o produtor existir. Até lá, identificar a seção indisponível. Conferir fonte, cobertura, corte e reabertura do HTML. |
| UX-10 e 11 · F9 · MP-PAR-03, MP-PAR-04, MP-PAR-09 | Qualificação completa de carteiras, presets por revisão, campanhas, bateria profunda, Strategy Tester e paridade Python × MT5. Respeitar as dependências do Pilar Operacional. Comparar transações sob as mesmas premissas e registrar causas de divergência e exclusões. |
| UX-12 e 13 · F8/F9 · MP-PAR-05, MP-ROB-04, MP-ROB-12, MP-ROB-13 | Monitor de implantações, estado, sinal de vida, posição, resultado e risco agregado. Distinguir catálogo, revisão em pesquisa, implantação simulada e capacidade nativa. Verificar indisponibilidade e retomada antes de qualquer habilitação separada. |

Os 551 registros históricos da matriz incluíam 195 verdes e 356 pendentes. Eles são referências de migração.
Não transforme a contagem em percentual de qualidade nem em uma nova lista de 356 alterações. Atualize somente os
itens cujo caminho original e equivalente foram efetivamente exercitados.

## Verificação final e apresentação ao proprietário

- **Janelas e leitura.** Parta de 1280 × 800 em tema escuro e densidade confortável. Repita as capturas 21–22 em
  1680 × 1050, 39 em 880 × 800 e 40 em 1280 × 800, estas duas em tema claro compacto. Para alterações globais,
  cubra temas claro e escuro, densidades confortável e compacta, escala de 100%, 115% e 130%, zoom do navegador,
  880, 900 e 901 px no menu. Verifique teclado, leitor de tela quando disponível, foco, redução de movimento e
  alto contraste. Meça a cor final composta, os tamanhos calculados e o espaço ocupado. Texto exige 4,5 para 1 e
  gráficos 3 para 1 conforme §11.13. Registre o ambiente de cada medida.
- **Resultados.** Formatar números, eixos, legendas e datas em pt-BR. Mostrar unidade e fuso. Em 1280 × 800,
  priorizar origem, recorte, amostra, líquido, custo e risco junto à tendência. Mostrar os dois sinais com
  igual destaque, manter uma alternativa textual aos gráficos e distinguir direção da operação do sinal financeiro.
  Verificar tamanhos de amostra, rejeições, exclusões e valores desconhecidos nas telas e exportações.
- **Percursos.** Percorrer Visão geral → Conexão → Dados → Operar → Laboratório → Backtests → Robôs → Dossiê →
  Atividade, e Performance → Calendário → operação → recibo → retorno. Exercitar ainda SIM → expiração →
  nova intenção → saída → Performance → Dossiê → Calendário. Validar a recuperação do estado após recarregar.
  Conferir que o usuário consegue identificar o líquido dos sete dias, prever quais séries serão processadas,
  localizar as duas operações de 18/12, identificar qual dossiê está pronto e distinguir proteção vigente de proposta.
  Caso haja teste com pessoas, registrar erros, ajuda, tempo e retornos. Não atribuir dados de uso a inspeções técnicas.
- **Regressões.** Usar o Python gerenciado, os testes citados em cada frente e as verificações obrigatórias do projeto.
  Ajustar testes dependentes de textos ou contagens apenas se o contrato mudar e preservar a cobertura de comportamento.
  Executar o diagnóstico offline por `python -m mt5_extracao.bootstrap doctor --development --no-probe` no ambiente
  do projeto. Seguir o fluxo de CI e validação da prévia aplicável. Distinguir o que passou no navegador, serviço,
  Linux/Wine, Windows, PostgreSQL, Tester ou outra plataforma. Registrar cada verificação não executada.
- **Painel privado.** Criar um relatório HTML local com índice por área, prioridade e estado, cada comparação em duas
  colunas “Antes” e “Depois”, ampliação do original e observações ao lado ou abaixo. Em tela estreita, manter cada par
  junto e identificado. Permitir percorrer os 54 casos na ordem original e localizar todos os casos da mesma frente.
  Guardar originais novos em diretórios separados por revisão e caso. Preservar o acervo histórico. Prever vários pares
  por caso quando existirem alterações independentes. Para casos sem diferença visual, mostrar o estado observado e
  anexar prova funcional. Se faltar uma imagem, identificar a ausência e deixar o caso pendente. Não usar mockups como
  resultado de execução. Abrir o painel entregue e conferir cada associação, ampliação, imagem e link.
- **Rastreabilidade.** Manter uma linha por alteração no CSV privado com frente, captura, área, revisão antes e depois,
  fonte, janela, ação, hipótese, resultado esperado e observado, medida anterior e posterior, arquivos das imagens,
  teste, ambiente, estado e pendência. Guardar logs sem credenciais e sem contas pessoais. No Git de código, registrar
  apenas referências seguras. Atualizar o plano, a continuidade, a seção 18.2 e a matriz quando houver implementação
  comprovada. Não substituir os registros históricos por novas capturas.
- **Entrega.** Mostrar no retorno ao proprietário os pares mais importantes, com acesso direto a todos os demais,
  e uma tabela das 13 frentes e dos 54 casos. Distinguir corrigido e validado, resolvido antes desta execução,
  parcialmente verificado, bloqueado e pendente. Para o que ficou em aberto, informar exatamente o que falta e
  o primeiro passo de reprodução. Identificar qual revisão foi testada, qual está no atalho e o que continua em revisão.

Só marque uma frente como validada quando os casos principais e as regressões afetadas tiverem evidência coerente.
Uma imagem isolada não comprova a ação. Uma aprovação de teste de serviço não comprova legibilidade ou foco.
