# Gradientes operacionais do MT5 Plus

## Comparar entradas registradas

Em **Backtests → Ver livro → Comparar modos nas mesmas entradas** ou em
**Performance**, selecione os modos e abra **Ajustar os Gradientes**. O catálogo
oferece seis Gradientes e cinco modos de saída. A disponibilidade de martingale
e anti-martingale depende de suporte explícito do robô e continua restrita à
pesquisa. O livro confirma o ensaio Python pelo recibo, pelos negócios, pelo
saldo e pelo patrimônio da revisão original antes de calcular as variantes.

| Gradiente | Adições | Particularidade |
| --- | --- | --- |
| Fixo | Contra, em pontos | Mantém o stop do conjunto |
| Dinâmico ATR | Contra, em múltiplos do ATR | Congela o ATR da barra fechada anterior à entrada |
| Direcional | A favor, em pontos | Avança o stop à entrada anterior quando a proteção é admissível |
| Vetor | Contra, em pontos | Aplica os pesos informados e recalcula o alvo pelo preço médio ponderado |
| Reancorado | Contra, em ATR | Desloca níveis e proteção em passos inteiros favoráveis até a primeira adição |
| Reposição | A favor e no retorno | Cada avanço confirmado habilita um retorno ao nível anterior, uma única vez |

O contrato `mt5x-ultra-gradient/1` representa uma raiz e de uma a quatro
adições. Em Reposição há uma reserva por retorno, até nove posições. A mesa
SIM conserva seu limite de cinco unidades. A geometria de níveis, o passo,
a média arredondada contra o ganho e a reancoragem usam as funções do
[contrato de Gradientes](../mt5_extracao/composition/ultra_gradients.py).
A unidade de distância é o ponto do ativo ou o milésimo de ATR, convertida
em ticks inteiros. Na mesa manual, a distância de preço é expressa no
incremento da fonte.

### Interpretação dos resultados

- Na comparação, cada entrada é independente. O primeiro volume e o horário
  vêm do livro. Teto zero desliga apenas o teto adicional de lotes.
  Combinar ciclos de várias estratégias exige avaliar a carteira em conjunto.
- O motor testa o Ask nas compras e o Bid nas vendas. Cada fill conserva o
  preço, volume e índice da abertura para a comissão e o swap. A parcial
  confirmada encerra o acúmulo. O prazo observa o resultado da cesta.
- Na abertura, um gap que já atravessou o stop ou o alvo fecha a posição antes
  de adicionar. Dentro da barra, o stop prevalece sobre o alvo. Consideram-se
  adições adversas antes do stop e pirâmides depois de descartar o stop.
  A Reposição só admite o retorno a partir da barra seguinte ao avanço.
  Não há inferência da ordem real de máximas e mínimas.
- A simulação por barras é uma estimativa. A comparação não autoriza uma
  execução no terminal, não valida os custos de uma corretora e não demonstra
  ganho futuro.

### Verificação em 28/12/2026

A referência anterior passou em 230 testes. O primeiro incremento passou em
425 testes no Linux em ambiente gerenciado, incluindo navegador, simulação
manual, livro, custos, prazos, trajetórias e catálogo de capacidades.
Os cenários de [preenchimento e custo](../tests/test_gradient_execution.py)
e de [comparação](../tests/test_plus_execution_modes.py) usam séries sintéticas.

```sh
.venv/bin/python -m pytest -q tests/test_gradient_execution.py tests/test_plus_execution_modes.py tests/test_plus_execution_modes_browser.py tests/test_mt5_plus_capabilities.py
```

## Backtest convencional

1. Em **Backtests**, selecione estratégias Python, ativos e períodos. Confira a janela sugerida. O intervalo completo usa a cobertura de cada série. **Comum** usa a interseção. Uma série ausente ou incompatível aparece na revisão com a causa.
2. Clique em **Marcar os seis Gradientes** ou marque opções individuais. Em **Ajustar os Gradientes**, informe o número de adições, distância e proporção de lotes. Em Vetor preencha um peso por entrada e o alvo coletivo em R. O teto em lotes cobre a cesta inteira. Zero desliga somente esse teto adicional.
3. Para comparar cada alternativa também com os métodos marcados, use **Combinar cada Gradiente com cada método marcado**. Isso gera execuções separadas. Métodos exclusivos de uma estratégia não são aplicados às demais em silêncio.
4. Em **Revisar lote**, abra a ficha de uma linha. Confira o sentido da entrada, regra do sinal, proteção, saída e tamanho do ciclo. Uma estratégia, um ativo, um período e os seis Gradientes produzem sete linhas antes das exclusões, incluindo o controle.
5. Confirme o lote e consulte **Ver livro**. O andamento diferencia cálculo, reaproveitamento e exclusão. Uma alteração na regra, na janela ou nos dados muda a identidade de reprodução do ensaio.

O lote reexecuta a estratégia. O dimensionamento usa o risco da sequência
inteira, incluindo os retornos de Reposição. O cálculo arredonda a perda
de cada perna para cima em centavos e o volume para baixo no passo do ativo.
O limite técnico de volume e a margem são verificados conforme os dados
disponíveis. Uma grade sem espaço entre o stop e o alvo, sem ATR suficiente
ou acima do limite pode terminar sem entradas. Confira os vetos. O lote
não converte a grade em uma operação isolada para produzir resultados.

Na estratégia Super ATR, a resolução de origem exigida continua sendo M1.
A referência mantém o comportamento anterior. A grade precisa de stop
inicial e usa 100 pontos na ausência de outro parâmetro explícito.
O livro distingue volume inicial, pico e reserva. A comparação nas mesmas
entradas preserva o horário e o lote inicial confirmados no livro.

A [regressão do lote](../tests/test_plus_gradient_batch.py) cobre catálogo,
reserva, referência, persistência, comparação e retomada.

**Verificação em 29/12/2026** · 121 testes aprovados no Linux, incluindo Brave em base isolada. O teste com lote mínimo inteiro comprova o veto da Reposição acima do orçamento. O teste com passo de 0,01 lote comprova os seis ciclos de pesquisa, a conciliação do livro e a retomada sem duplicar revisões.

## Combinar regras de um ciclo

Marque os Gradientes e ative **Personalizar as regras dos Gradientes**.
Esse perfil aplica as escolhas juntas a cada grade. O controle conserva a
estratégia original. A opção de cruzar métodos um a um tem finalidade
diferente e fica desativada durante a edição do perfil.

| Escolha | Regras do perfil de pesquisa |
| --- | --- |
| Sentido | Normal ou invertido. Confira compra e venda na ficha |
| Entrada | Mercado na próxima abertura, limite, stop e stop-limit com retorno |
| Saída | Estratégia, pontos, R, R planejado, R efetivo, ATR limitado por R, sinal oposto, minutos, fim do dia da série |
| Proteção | Estratégia, pontos, degraus, gestão combinada, break-even, barra de sinal, trailing em pontos, ATR ou extremos de N barras |
| Parcial | Estratégia, desativada, fração em R ou até duas etapas por fração ou quantidade em lotes |
| Tamanho | Risco do ciclo ou lote da raiz sujeito ao mesmo orçamento |
| Prazo | Desligado, por resultado, eficiência, canal Donchian ou ATR |
| Filtros | ADX mínimo, janela de entrada e intervalo após o fechamento do ciclo |

### Ordem dos eventos

A barra do sinal precisa estar fechada. Uma pendente vale uma barra por
fase. Stop-limit só pode retornar na barra seguinte à ativação. Uma ordem
limitada não paga além do preço limite. Para entrada intrabar, o motor
preserva o intervalo de incerteza, testa o lado adverso e não usa a máxima
ou mínima anterior à entrada para realizar lucro. As saídas por tempo usam
o relógio da série. A proteção calculada no fechamento vale para a próxima
observação. Essas são convenções de pesquisa em barras, sujeitas a confronto
com ticks.

Na agenda por fração, 0,5 indica metade por posição sobre o volume inicial
ou o saldo escolhido. Na agenda em lotes, o pedido pertence à cesta e é
distribuído pelas entradas mais antigas primeiro. Se o passo ou o mínimo de
lote impedir a redução completa prevista, a parcial não é registrada como
executada. A primeira parcial confirmada encerra as adições. O break-even
só pode avançar após a confirmação quando essa opção está marcada.

Para utilizar a parcial do contrato do Ultra, configure **Alvo coletivo em R**,
**Parcial Ultra após adição (R)** e **Reduzir cada posição (%)**. O gatilho deve
ficar abaixo do alvo e a redução deve preservar saldo. Exemplo de ensaio com
alvo de 1,5 R, parcial de 0,5 R e corte de 25% após a primeira adição. O motor
arredonda o avanço necessário para cima em ticks. Não combine duas agendas de
parciais, dois prazos de encerramento ou um alvo incompatível com o da parcial.

Os [testes de compatibilidade](../tests/test_gradient_compatibility.py) cobrem
o catálogo completo e casos com preços conhecidos. A matriz abaixo executa
um ciclo sintético por combinação e lado, com quatro entradas, nove saídas,
cinco agendas de parcial, nove proteções e seis Gradientes. Ela reconcilia
os preenchimentos e o saldo. Não comprova que todos os gatilhos da regra
foram atingidos no cenário.

```sh
.venv/bin/python -m tests.qa_gradient_matrix
```

**Verificação em 29/12/2026** · 479 testes passaram no Linux com Brave, incluindo regressões das agendas de parcial. A matriz sintética fechou 19.440 ciclos, 9.720 por lado, com 39.402 adições, 14.678 reduções e 65.174 marcações. Cada evento conservou o volume. A soma dos fluxos de compra e venda coincidiu com o resultado e com o saldo final nesse contrato artificial sem custos. A conferência identificou e corrigiu um erro de arredondamento ao somar os lotes iniciais. Os passos inteiros da cesta também permitem distribuir uma redução entre várias posições quando o mínimo por ordem é maior que um passo.

## Do comparador ao ensaio completo

No livro de uma execução Python, abra **Comparar modos nas mesmas entradas**.
Marque os Gradientes, ajuste os pesos e as distâncias e execute a comparação.
Depois de conferir a referência, use **Levar os Gradientes comparados ao
lote**. A ação substitui o formulário de lote da aba. O rascunho mantém robô,
série, datas, parâmetros dos Gradientes e o perfil da composição quando ela
existe. O risco fica limitado ao teto atual. Os custos unitários são copiados
quando há moeda de origem. Confira as declarações, o fuso, a cobertura e o
capital antes de revisar. O rascunho expira ao recarregar a aba e não envia
ordens nem confirma o lote.

A comparação fixa a entrada e o primeiro volume do livro. A revisão do
lote volta ao sinal e dimensiona o ciclo inteiro. Por isso o número de ciclos
e os lotes podem mudar. No novo lote, use **Personalizar as regras dos
Gradientes** para alterar também a entrada. Só a execução completa pode
gerar o preset. Séries com aportes, recortes de validação e livros sem
recibo exigem uma nova seleção manual.

## Preset e UltraPreset de pesquisa

1. No livro de uma grade, abra **Preset de pesquisa e paridade no Tester** e escolha **Gerar revisão candidata**. A montagem faz uma reprodução antes de gravar. O JSON da revisão conserva sinal, estratégia, módulos, parâmetros e identificação do ensaio.
2. Em **Reunir Gradientes no UltraPreset de pesquisa**, escolha de 2 a 32 revisões sobre a mesma série. A revisão aberta tem prioridade 1. As demais seguem a ordem dos cliques. **Marcar todas as revisões** usa a ordem da tabela quando ela cabe no limite. Confirme as prioridades antes de prosseguir.
3. Confira o risco conjunto, entre 0,01% e 1%. Use **Reproduzir e montar carteira**. Cada participante precisa ser reproduzido. O relatório separa admissões e vetos por risco ou margem, picos, ciclos, adições, parciais e resultado por participante.
4. **Exportar UltraPreset de pesquisa** baixa o relatório, as regras e a identificação das revisões. Reabra a carteira no livro de origem e use **Reproduzir** para comparar a assinatura novamente. A reprodução depende da base congelada e das revisões de origem.

Em **Visão por estratégia**, alterne entre resumo, resultado, duração,
exposição, entradas e saídas. O controle **Ordenar por** permite procurar
o maior ou o menor resultado e os maiores picos, quedas, contagens ou
fatores de lucro numéricos. O número azul mantém a prioridade original de
cada revisão. As linhas separam vitórias, perdas e empates.
O fator de lucro só é numérico quando há perda. Os tempos médios usam os
limites das barras de entrada e saída. A exposição comprada é positiva e
a vendida é negativa. Os extremos monetários são os observados nos
fechamentos e na liquidação. Cada ciclo contribui uma vez para o método
de entrada da raiz e uma vez para o motivo da saída final. Assim, adições
e parciais não multiplicam o resultado atribuído.

A lista consulta até 192 execuções recentes na janela, além da revisão aberta.
A seleção exige o mesmo ativo, resolução, manifesto de dados, intervalo,
capital e condições de custo. Mudar somente risco ou teto não representa
uma nova condição. A gravação é identificada pelo conteúdo e não ativa a
revisão na conta.

Esta projeção conserva os lotes dos ensaios originais. Reserva o risco de
todas as pernas até conhecer o encerramento do ciclo e contabiliza novas
entradas antes de liberar saídas com o mesmo horário. A prioridade resolve
disputas. O resultado futuro do ciclo não entra nessa decisão. O drawdown
mostrado nesta tela considera saldos após fechamentos. Não mede a perda
flutuante máxima. Se a referência de margem estiver incompleta, o relatório
avisa que a capacidade da conta não foi comprovada.

A seleção não elimina automaticamente todas as condições que tiveram
prejuízo na amostra. Uma escolha baseada apenas no resultado observado
contaminaria a avaliação. Aprovação econômica requer custos comprovados,
validação independente e teste de carteira. Ver [cenários de reserva e
reprodução](../tests/test_plus_gradient_study.py) e [jornada no
navegador](../tests/test_plus_gradient_browser.py).

**Verificação em 29/12/2026** · Linux com Brave. Dois passes de 82 testes do lote de pesquisa, incluindo seleção, reprodução de presets, reserva concorrente, relatórios por método e jornada comparador → lote. A segunda execução também confirmou a saída limpa do processo. A carteira usada no navegador é sintética.

## Mesa do simulador de mercado

A raiz pode ser a mercado na cotação atual ou na próxima abertura, limite,
stop ou stop-limit. A execução manual imediata requer cotação. Ela não
antecipa o sinal fechado do lote por barras. As adições ficam vinculadas à
raiz até o preenchimento. No caso de salto, a mesa recalcula cada nível a
partir do preço executado e revalida o orçamento. Duas marcas com o mesmo
horário não fazem a primeira execução se repetir.

Cada grade conserva a proteção inicial. Escolha preços fixos, alvo em R,
break-even, trailing em pontos, ATR ou barras, saída por tempo, fim do dia,
sinal oposto ou stop do sinal de SIM. O break-even da grade usa a média
das entradas confirmadas. A proteção só pode avançar. Uma ordem pendente
cujo preço ficou além do stop da cesta é retirada.

O plano de parciais usa alvos em preço, com stop comum ou por parcela.
Os percentuais devem caber no volume planejado em unidades inteiras.
Antes de completar a cesta, a fração que não alcança uma unidade fica
no último alvo. Uma saída cancela as adições restantes. Na Reposição,
a ordem de retorno depende da confirmação do avanço de origem. Confira
os valores no resumo antes de confirmar.

A mesa mantém o limite de cinco unidades SIM. Ela usa somente preços de
observação e o diário local. Os [testes da mesa](../tests/test_plus_grid_methods_sim.py)
usam uma fonte fictícia com spread e relógio controlados.


### Levar uma ideia da mesa ao lote

Em Backtests, selecione o ativo, o período, os Experts Python e o mesmo
Gradiente. Use **Personalizar as regras dos Gradientes** e escolha uma
regra por família. A referência de comparação deve vir do livro da
estratégia. Uma ordem manual do simulador não identifica um sinal de
Expert e não se torna candidata automaticamente.

| No simulador | No lote de pesquisa |
| --- | --- |
| Ordem na próxima abertura, limite, stop ou stop-limit | Escolha o mesmo tipo em Entrada. Informe a distância a partir da cotação em pontos e, para stop-limit, também a de retorno. |
| Stop e alvo em preço | Escolha a proteção e o alvo em pontos a partir do preço executado. |
| Alvo em R | Escolha entre R planejado, R fixo e R após execução. Confira a referência com um salto de abertura. |
| Break-even, trailing por pontos, ATR ou barras | Use a proteção correspondente. A gestão combinada permite definir o stop inicial e ativar o trailing por avanço em R. |
| Tempo, fim do dia e sinal oposto | Use a saída pelo mesmo critério. O sinal usado no lote é o do Expert selecionado. |
| Stop do sinal de SIM | Use a guarda da barra fechada com folga em pontos. |
| Alvos parciais em preços | Expresse os gatilhos em R e escolha fração ou lotes. A liquidação do saldo pertence à saída final. O lote controla o stop da cesta. |

Uma unidade da mesa não equivale a um lote na corretora. Converta a
distância usando a variação de preço dividida pelo ponto do ativo. No
simulador histórico o passo pode ser inferido. O número de ticks da tela
só pode ser reutilizado diretamente quando esse passo equivale ao ponto
do contrato. Confira ainda spread, custos, calendário, validade da ordem,
tipo de conta e cálculo do ATR. A simulação com preços amostrados e a
reprodução do sinal em barras têm granularidades diferentes.

**Verificação em 29/12/2026** · 824 testes aprovados no Linux com Brave. A matriz de ordens cobriu 6 Gradientes × 5 entradas × 10 políticas × compra e venda. Na reprodução com Vetor a conferência dos recibos após recarregar a página encontrou 12 e 14 ticks de resultado bruto e quatro comissões de um tick. O saldo realizado foi 22 ticks, com risco e flutuante zerados. Esses valores pertencem ao exemplo sintético.

## Conferência da carteira no Tester DEMO

### Conferência do diário antes do envio

A primeira verificação com 2.592 barras EURUSD M5, de 12 a 24/11/2026,
aceitou 14 combinações e registrou 12 testes. No Gradiente Reposição,
os retornos de dois níveis podiam ser processados pela numeração das
ordens. Um preenchimento no meio da barra podia aparecer antes de um
preenchimento na abertura da mesma barra. O diário de Donchian e de
HA HiLo recusou a sequência.

O motor agora liquida gaps antes dos toques intrabar e percorre os
retornos do nível mais próximo para o mais distante. A ativação da
ordem-mãe em uma barra ainda impede seu retorno na mesma barra.
Há [contraprovas de compra e venda](../tests/test_gradient_execution.py)
com abertura entre níveis e com nova stop na abertura seguida de um
retorno já armado. A matriz também verifica a ordem de disponibilidade
dos eventos. O lote repetido concluiu as duas referências e as doze
grades. Com dois níveis, ambas as Reposições chegaram a cinco posições
por ciclo. Uma nova revisão exige executar o lote nesta versão do motor.

### Seleção e autorização

O diagnóstico exige confirmação explícita. Se houver uma regra sem
correspondência, expanda **Por que o Tester DEMO está indisponível**.
A conferência é do conjunto integral. O Plus não troca silenciosamente
uma ordem pendente por uma entrada a mercado, nem elimina um participante
para concluir o passe.

O domínio inicial admite EURUSD e GBPUSD em M5, M15 ou H1, com dois ou
mais Experts distintos do catálogo nativo do Ultra, teto de carteira de
1% e risco por grade em centésimos de percentual até 0,5%. Exige perfil
nativo correspondente, sem teto adicional de lotes, e fita local para o
dia escolhido. A tela informa incompatibilidades da composição. O passe
confere também instalação, orçamento técnico, origem da fita, conta DEMO,
contexto isolado, pacote, identidade e revisões.

A revisão gravada define a prioridade, os parâmetros e o método do Gradiente
incluindo a parcial explícita do contrato. A [conferência do
recibo](../mt5_extracao/laboratory/gradient_demo.py) associa cada preset
de pesquisa ao preset nativo correspondente. O vínculo identifica a mesma
seleção. O teste contém uma nova execução por ticks, com capital de
diagnóstico, custos estimados e janela própria. O resultado pode divergir
da estimativa por barras.

A presença de um recibo não significa que fita, latência, rentabilidade ou
risco foram aprovados. Verifique as pendências do passe, inclusive a
conciliação dos ciclos. O Expert continua restrito ao Strategy Tester
DEMO. Os [testes da ponte](../tests/test_plus_gradient_demo.py) conferem
as revisões e recusam alterações de regras ou de prioridade.

### Resultado da referência em 29/12/2026

443 testes passaram no Linux com Brave. A matriz OHLC após a correção
de ordem temporal reconciliou 19.440 ciclos, com 39.618 adições, 14.678
reduções e 65.174 marcações. Os dados de mercado ficaram fora do Git.

Dois passes compilados no build 6410 do Strategy Tester DEMO por Wine
usaram 207.540 ticks de EURUSD em 24/11/2026 e decisão em M5. A amostra
contém Donchian e HA HiLo, cada um nos seis Gradientes, com dois níveis,
distância de seis pontos ou 0,25 ATR, alvo de 1,5 R e risco de 0,05%
por variante. A assinatura de pesquisa começa por `480906076462`.

| Medida por passe | Resultado |
| --- | --- |
| Barras e decisões calculadas | 288 e 576, com 2.880 reutilizações de sinal |
| Ciclos, adições e negócios de abertura e encerramento | 355, 606 e 1.922 |
| Pico por ciclo, por estratégia e da carteira | 5, 20 e 38 posições |
| Ganhos e perdas por ciclo | 73 e 282 |
| Saldo líquido da operação, antes dos custos estimados | −US$ 50,46 |
| Resultado com custo de teste e sob estresse | −US$ 1.862,02 e −US$ 2.418,38 |
| Tempo de processamento | 468,03 s e 472,03 s |
| Leituras e gravações do diário | 7.709 e 7.423, consumindo 403,30 s e 405,47 s |
| Atrasos acima de 10 ms por tick e 100 ms por barra | 431 e 141 por passe |

Os picos por estratégia ocorrem em instantes próprios. A soma dos máximos
individuais pode superar o máximo simultâneo. O cenário de custo
`raw_usd_20261228` usa US$ 3,25 por lote e lado. O estresse adiciona um
ponto. Faltam comprovantes históricos de vigência e de custos da corretora.

As trajetórias e os eventos do diário coincidiram. Persistem três
restrições. O prazo foi excedido e o bit `0x400` mudou em 207.536
entregas por evento e 131.072 registros lidos no histórico. Preços e
demais campos conferiram. A reconstrução com o mapa de origem recompõe
a fita. As leituras brutas continuam divergentes, por isso o estado é
`insufficient` e a repetibilidade plena permanece recusada. A carteira
teve prejuízo e não recebeu autorização de ativação.

A verificação independente refez 3.456 decisões por passe, com 1.500
barras encerradas por janela, sem diferenças em nenhum participante.
O navegador abriu o comparativo com as doze linhas, as quatro visões
e a ficha da estratégia, inclusive em tela estreita.
