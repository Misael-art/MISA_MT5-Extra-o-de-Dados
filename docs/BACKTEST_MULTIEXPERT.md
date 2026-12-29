# Backtests · Comparativo de Experts

## Abertura e navegação

Ao selecionar dois ou mais Experts, mostrar a comparação logo abaixo da seleção e preservar a opção de rodar o lote comum. O usuário escolhe ativo, timeframe e dia. O nome do recorte permanece visível ao trocar de aba. Cada execução identifica ambiente, origem da fita, moeda, política de custos e revisão do preset. As telas de configuração e de resultados têm funções distintas. A seleção sozinha nunca inicia o Tester.

Exibir somente resultados do mesmo passe. Se faltarem ticks, histórico de aquecimento, compatibilidade nativa ou identificação do método, indicar a causa na linha correspondente. Uma execução incompleta não entra nos totais. Se o relatório incluir apenas os Gradientes, identificar o recorte e deixar as estratégias simples fora do total.

## Organização

| Região | Conteúdo |
| --- | --- |
| Cabeçalho | Ativo, timeframe, data no relógio da série, DEMO, custos e avisos da fita |
| Resumo | Ciclos, vitórias, perdas, adições, pico de posições em um ciclo e líquido na moeda da conta |
| Visão geral | Estratégia, Gradiente, ciclos, adições, pico por ciclo, vitórias, perdas, neutras, líquido, fator de lucro e queda máxima |
| Resultado | Acerto, ganho médio, perda média, fator de lucro, valor observado no Tester, líquido estimado e cenário adverso |
| Duração | Média de todos os ciclos, média dos vencedores e dos perdedores, em hh:mm:ss |
| Exposição e risco | Pico simultâneo por ciclo, maior compra e venda em lotes com sinal, extremos flutuantes e drawdown máximo |
| Execução | Intenções, toques, ciclos, expirações, intenções sem desfecho, recusas, parciais confirmadas e mudanças de stop, quando há métodos no recibo |
| Linha aberta | Dois quadros independentes com tipo de entrada e de saída, quantidade, eventos positivos e negativos e resultado líquido por método |

Cabeçalho e primeira coluna fixos, ordenação numérica, algarismos de largura uniforme. No celular, priorizar as abas e permitir rolagem horizontal dentro da tabela. Usar azul para a seleção, verde e sinal de mais para ganhos, coral e sinal de menos para perdas, âmbar para o maior pico. Cor não indica aprovação. Manter nomes, sinais, rótulos, foco visível e navegação por teclado.

## Regras contábeis

- A chave de comparação contém execução, ativo, timeframe, responsável e revisão do preset. Não fundir variantes de uma estratégia. Não somar drawdowns, fatores de lucro ou picos de estratégias distintas.
- Um ciclo começa na primeira execução e termina na liquidação total. Adições incluem reposições. Uma parcial reduz volume e não cria vitória, perda ou ciclo adicional. Pico é a maior quantidade de posições simultâneas do ciclo. Nas grades atuais todas as pernas permanecem abertas até a liquidação, inclusive depois de uma redução proporcional.
- Classificar ciclos pelo líquido após custos em centavos. Vitórias + perdas + neutras = ciclos. Tempos usam o relógio da série e incluem os neutros na média geral. Grupo sem amostra exibe traço. Fator de lucro é a soma dos ciclos positivos dividida pelo módulo da soma dos negativos. Com ganhos e nenhuma perda, mostrar ∞.
- Atribuir cada entrada ao tipo inicial, adição a favor, adição contra ou reposição e ao lado da negociação. Atribuir cada saída ao evento efetivo, como parcial, stop, alvo ou liquidação do conjunto. Usar negócios executados. Somente contar uma vez as despesas da entrada, rateando-as pelas saídas por volume e ajustando o resíduo na última saída. Cada quadro fecha com o líquido da linha. Somar os dois duplicaria o resultado.
- Separar exposição nominal em lotes de resultado flutuante. Para os extremos flutuantes, considerar posições ainda abertas a Bid na compra e Ask na venda. A queda máxima monetária da variante considera o maior recuo desde um topo da curva realizada mais flutuante, em ordem de ticks, incluindo o saldo após zerar. A curva conjunta da carteira exige reconstrução conjunta.
- A comissão aproximada só complementa posições sem cobrança informada. Manter o extrato nativo e o cenário adverso separados. Nunca promover um ensaio de carga a carteira aprovada.

## Critérios de aceite

A reprodução histórica de EURUSD M5 de 24/11/2026 deve manter as sete linhas abaixo. A soma é de 296 ciclos e 495 adições. O pico de cinco pertence à Reposição. O máximo simultâneo de toda a carteira no ensaio foi 24 e não entra nessa coluna.

| Estratégia | Gradiente | Ciclos | Adições | Pico por ciclo |
| --- | --- | ---: | ---: | ---: |
| Donchian | Fixo | 8 | 16 | 3 |
| HA HiLo | Fixo | 31 | 57 | 3 |
| HA HiLo | Dinâmico ATR | 31 | 53 | 3 |
| HA HiLo | Direcional | 131 | 158 | 3 |
| HA HiLo | Vetor | 31 | 58 | 3 |
| HA HiLo | Reancorado | 33 | 61 | 3 |
| HA HiLo | Reposição | 31 | 92 | 5 |

Conferir também uma grade vazia, um ciclo neutro, uma venda, ausência de perdas, parcial com centavos residuais, custos já cobrados, ticks com horários iguais, troca de timeframe e operação por teclado. Um segundo passe deve manter sua própria evidência e nunca reescrever a referência histórica.

<a id="por-que-aparecem-três-ou-seis-gradientes"></a>

## Como comparar os seis Gradientes

A versão anterior do comparador só calculava Fixo, Dinâmico ATR e Direcional.
A mesa também oferecia Vetor, Reancorado e Reposição. Os seis usam agora a
[mesma definição de níveis](../mt5_extracao/composition/ultra_gradients.py).
O [guia de pesquisa](GRADIENTES_OPERACIONAIS_PLUS.md) explica as escolhas.

| Caminho | Seis Gradientes | O que o resultado mede |
| --- | --- | --- |
| Livro e comparador do Plus | Sim, com referência reproduzível | Reaplica hipóteses às mesmas entradas. As variantes não formam uma carteira conjunta |
| Mesa do simulador de mercado | Sim | Intenções e preenchimentos em unidades SIM, até cinco unidades por grade |
| Lote Python comum | Sim | Executa de novo a estratégia por barras com reserva do ciclo completo e mostra as exclusões na revisão |
| Comparativo multi-Expert | Sim, no domínio do diagnóstico | Passe separado do Ultra no Strategy Tester DEMO, em hedging, com ticks locais e confirmação explícita |
| Expert de diagnóstico em gráfico DEMO ou REAL fora do Tester | Bloqueado | O Expert recusa a inicialização |

Uma raiz com duas adições e duas reposições pode ocupar cinco posições.
O número depende da sequência do preço, das saídas, dos limites de risco
e das restrições de execução. A soma dos picos dos Experts não indica o
pico simultâneo da carteira. As barras não comprovam a ordem dos negócios
dentro de um intervalo. Para conferir a sequência nativa, compare a fita,
o diário do Tester e os tickets da mesma tentativa.

## Como ler picos e métodos de uma carteira

O **Pico por ciclo** conta a raiz e as adições simultâneas de uma variante.
O **Pico simultâneo da carteira** considera a sequência de aberturas e fechamentos.
Abra uma linha para conferir o pico da estratégia sobre o conjunto de suas
variantes. Os dois últimos valores só aparecem nos recibos que trazem
essa medição.

A carteira de referência com 12 revisões é um ensaio diferente do exemplo
de sete linhas. Nos dois passes de EURUSD M5 do dia 24/11/2026 houve
355 ciclos, 606 adições e 38 posições simultâneas. Donchian e HA HiLo
atingiram 20 posições cada. Cada Reposição permitiu cinco por ciclo.
A prioridade, o número de participantes e a composição interferem na
reserva disponível para a próxima ordem.

Em **Execução**, o número da linha identifica a prioridade original.
Ao abrir a estratégia, a ficha mostra os quatro métodos configurados.
As colunas da aba contam o que aconteceu na fita. Uma stop-limit disparada
que ainda não voltou ao limite não é uma entrada. Um toque que sofreu
veto do executor não é um ciclo. Uma parcial de três tickets pode ser uma
única etapa. O detalhamento de saídas mostra o resultado atribuído aos
negócios, inclusive àqueles de redução.

No resultado por barras, use a [carteira de
pesquisa](GRADIENTES_OPERACIONAIS_PLUS.md) para comparar as revisões
com o mesmo manifesto. Ali cada ciclo atribui uma vez o resultado à
entrada inicial e à saída final. Não some os quadros de entrada e saída.
