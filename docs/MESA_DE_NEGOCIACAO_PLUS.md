# Mesa de negociação do MT5 Plus

Abra **Operar** pelo atalho do MT5 Plus ou com **Ctrl+2**. Escolha o ativo, o tempo gráfico e a origem.
Use **Mesa SIM** para abrir a boleta ao lado do preço e **Ampliar mesa** para ganhar espaço.
**Restaurar painéis** devolve a navegação. O botão **Tela cheia** dedica a janela ao gráfico.

Em consulta, use **Destacar gráfico** para levar o mesmo gráfico a outra janela. Deixe a
mesa principal visível para acompanhar a leitura. Os controles permanecem nela. **Reacoplar
gráfico**, fechar a janela ou abrir a mesa SIM devolve o gráfico à posição original. O navegador
guarda a geometria por endereço. Se a janela não couber mais na tela disponível, ela volta
ao centro. Em caso de bloqueio de pop-ups, use **Tela cheia**.
Nas telas estreitas, **Gráfico**, **Fluxo** e **Boleta** levam à área correspondente sem fechar
a mesa ou interromper a simulação. Ao tocar em **Boleta**, ela acompanha a abertura da escada
até você rolar, tocar, digitar ou mover o foco.
Para ir direto à mesa ampliada, use **Ctrl+K** e procure **Mesa de negociação**.
O launcher também aceita `./run.sh --plus --mesa`. Esses atalhos abrem a consulta.
O diário SIM só inicia quando você abre a boleta.

**Buscar** ou **/** com foco no gráfico pesquisa por código ou descrição no catálogo da tela.
As setas escolhem um resultado. **Enter** abre a série e **Esc** preserva a edição atual.
O resultado mostra se o ativo aparece no MT5, na base ou nos dois. A troca mantém a opção
de origem e fecha a boleta. Selecionar um ativo desse modo não o adiciona ao terminal.

Na mesa ampliada em tela larga, arraste as divisórias para mudar a largura da boleta e da
escada ou a altura da fita. Pelo teclado, use **Tab** até a divisória e ajuste com as setas.
Os tamanhos ficam salvos no navegador para a mesma origem. **Enter** ou um duplo clique
restaura a dimensão daquela divisória. A mesa limita o ajuste conforme a janela disponível.

| Origem ou destino | O que aparece | Onde fica uma operação |
|---|---|---|
| Terminal | Cotação do MT5, última vela, leituras que o provedor entregar e estimativas do contrato | A aba **Conta MT5** consulta posições e ordens da conta conectada. Só o terminal pode alterá-las. |
| Mesa SIM com Terminal | Acompanhamento por bid e ask enquanto a tela está visível | Diário local SIM por fonte, conta, contrato, ativo e tempo gráfico. Nenhum envio à corretora. |
| Mesa SIM com Base | Replay da série local por fechamentos. Avance com **Próximo fechamento**. | Diário separado pela identidade da série. Não há fila, spread histórico, negócio ou caminho intrabar simulado. |
| Treino B3 local | Seis cenários de WIN e WDO com preços e quantidades fictícios. | Diário SIM independente por cenário. Dispensa cadastro, histórico, terminal e corretora. |

**DEMO é uma conta do terminal.** Os botões da mesa operam exclusivamente o diário SIM, inclusive
quando o cabeçalho da instância informa DEMO. As carteiras do gráfico também são independentes
dos cenários de laboratório e do controle global de emergência desses cenários.
Use **Zerar + cancelar** para encerrar a carteira selecionada do gráfico.
Fechar, ocultar ou trocar de tela interrompe o acompanhamento. Não existe proteção residente
para uma posição SIM nem recuperação dos ticks intermediários na volta.

## Praticar WIN e WDO sem cadastro

1. Em **Operar**, clique em **Treino B3**. Também é possível usar **Ctrl+K → Treino B3 local**
   ou executar `./run.sh --plus --treino-b3`. A boleta SIM abre em pausa. Confira o aviso de
   preços fictícios. A janela suspende a leitura da conta principal enquanto estiver no treino.
2. Escolha **WIN.SIM1** ou **WDO.SIM1** no seletor de ativo. Os sufixos **SIM2** e **SIM3**
   abrem outros cenários. Há 120 velas iniciais de um minuto e 240 fechamentos para praticar.
   **Próximo fechamento** avança um minuto. **Reproduzir** segue no intervalo escolhido.
3. Confira a escada e a fita. A escada tem 20 níveis por lado. A fita mostra os negócios
   gerados para a última vela de um minuto. O perfil e o delta usam os mesmos negócios.
   Em janelas menores, use **Escada → Fita e perfil** ou abra cada ferramenta separadamente.
4. Defina unidades, stop e alvo em ticks. Clique em **Comprar a mercado**, confira o preço da
   venda (ask) e confirme a entrada SIM. Avance uma vela e veja o resultado em **Execuções**.
   Troque de cenário para praticar a venda pelo bid. Volte ao primeiro para retomar o diário.
   Para encerrar a carteira, use **Zerar + cancelar**. **Sair do treino** retorna à consulta
   com o ativo e o período anteriores. Sair preserva as posições do diário local.
5. Para repetir a mesma sequência com outra decisão, escolha outra **Rodada**. Há 20 por
   cenário. Cada uma conserva seu ponto de reprodução, saldos e recibos. A primeira usa o
   código do cenário e as seguintes acrescentam o número ao código, como `WIN.SIM1.R2`.
   A escolha de rodada por ativo vale para a aba. Ao reabrir o aplicativo, selecione a
   rodada pelo número para retomar o diário correspondente.

O passo é 5 pontos para WIN e 0,5 para WDO, conforme a
[tabela de variações mínimas da B3](https://www.b3.com.br/data/files/14/84/FF/98/B7A7061099BE5706790D8AA8/Variacoes-Minimas-Apregoacao-TickSize-PORT.pdf).
O preço, o relógio, os volumes e os agressores são fictícios. A compra usa o ask e a venda usa
o bid, com um tick de spread e um tick de comissão por unidade a cada lado. As ordens são
avaliadas pelas pontas no fechamento. Os extremos, a fita e a fila do livro não liquidam ordens
durante a vela. O diário registra os valores em ticks. Nenhum resultado desse treino mede
rentabilidade, liquidez ou latência do MT5.

A boleta mostra **Aberto** e **Realizado** em reais ilustrativos, com uma unidade por contrato.
Passe o ponteiro sobre os valores para conferir os ticks. A confirmação mostra a soma dos dois
na carteira e o risco reservado em conjunto. Cada tick vale R$ 1 no
[WIN](https://b3.com.br/pt_br/produtos-e-servicos/negociacao/renda-variavel/futuro-mini-de-ibovespa.htm)
e R$ 5 no [WDO](https://www.b3.com.br/pt_br/produtos-e-servicos/negociacao/moedas/futuro-mini-de-taxa-de-cambio-de-reais-por-dolar-comercial.htm).
Ao abrir um contrato a mercado, o spread aparece no valor aberto e a comissão no realizado.
No WDO, por exemplo, ambos começam em −R$ 5. O total de −R$ 10 ainda não inclui uma futura
saída. A comissão fictícia não corresponde à tabela de custos de uma corretora.

## Separar as mesas de B3 e Forex

1. Prepare o gráfico de um ativo B3 com a escada e a fita. Abra **Minhas mesas**, selecione
   um espaço livre, dê um nome à configuração e use **Salvar mesa atual**.
2. Abra o gráfico de um par de moedas, ajuste o período, os indicadores e os favoritos e salve
   em outro espaço. É possível manter até oito configurações na base do aplicativo.
3. Em **Minhas mesas**, confira a origem e a série e use **Abrir mesa**. A origem efetivamente
   consultada é preservada mesmo quando a escolha inicial era automática. Uma série indisponível
   exige conferência da origem. A mesa não procura um ativo parecido.

Cada espaço guarda tipo do gráfico, quantidade de barras, recorte de datas da base, estudos
aplicados, agrupamento, larguras, altura da fita, modo ampliado, favoritos e a ferramenta
de leitura entre Escada, Fita, Volume por preço, Cotações e Tempos. Na origem Terminal, também
guarda os níveis e a acumulação da escada, janela, filtros e destaque da fita, ordenação das
cotações e a exibição das pontas e do perfil no gráfico. Os desenhos têm salvamento
próprio. A abertura fecha a boleta e desarma um clique. A configuração não guarda conta,
exposição, rascunho de ordem, alertas ou permissões. A revisão impede que uma janela antiga
substitua uma mesa modificada depois. Excluir libera o espaço e preserva os desenhos e o diário.

## Preparar a leitura

1. Confira a instância, a conexão e o fuso em **Configurações**. O ativo do terminal precisa estar
   visível na Observação de Mercado. Escolha **Terminal** explicitamente para excluir o retorno
   automático à base. A mesa nunca abre o terminal nem seleciona instrumentos por conta própria.
2. Confira o código do ativo, os preços, o spread em ticks e a idade da observação no cabeçalho.
   O botão **Bid/Ask** mostra ou oculta as pontas no gráfico. Use **Zoom** para escolher
   60, 120 ou 240 velas. Com o gráfico em foco, **End** volta ao preço e **Home** enquadra a série.
   Passe a cruz sobre uma vela para consultar hora, abertura, máxima, mínima, fechamento
   e a contagem de ticks, quando disponível. Essa contagem é diferente do volume negociado.
   O gráfico usa o eixo do servidor. A boleta mostra o instante UTC do tick com o deslocamento
   declarado para essa conta. O painel **Tempos** exibe o fuso aplicado. Em caso de divergência,
   feche a boleta e use **Conferir fuso** ao lado do aviso ou **Configurações → Conexão e instâncias →
   Fuso do servidor para SIM**. Informe em horas o deslocamento confirmado pela corretora.
   Uma cotação antiga pode indicar mercado fechado. A mesa não deduz o fuso pelo atraso.
   A declaração da sessão fica vinculada à conta conectada. Um relógio errado
   afeta as medidas e pode bloquear a leitura.
3. Se a cotação estiver mais de dez segundos atrasada, mais de um segundo adiantada, cruzada ou fora
   da vela, a mesa recusa a observação. Confira a origem e use **Reler mercado SIM**. Ao mudar a
   conta ou o passo do contrato, reabra o gráfico. Uma confirmação interrompida exige conferência
   da revisão e dos recibos. Não há reenvio automático.

## Ajustar as linhas dos indicadores

Com um indicador de linha visível, clique em sua legenda ou use **Indicadores → Ajustar linhas**.
Escolha a linha e confira a cor, a largura e o traçado diretamente no gráfico. **Salvar traço**
guarda o estilo por indicador neste navegador. **Esc** ou **Desfazer prévia** descartam a edição.
Para voltar ao estilo original escolha **Padrão da linha** e salve. Trocar o indicador em edição
também descarta a prévia.

As cores que indicam direção ou limites continuam associadas aos valores. As opções se aplicam
à aparência das linhas. Os parâmetros de cálculo seguem o indicador cadastrado. Escalas, amostras,
velas, histórico e recibos são preservados. As escolhas do Treino B3 valem só para a aba do treino.

## Ler preço, fluxo e exposição

As ferramentas ficam abaixo do gráfico. Clique novamente na aba ativa para recolhê-la.
Para acompanhar tudo na mesma tela, use **Ampliar mesa → Escada → Fita e perfil**. Em tela
larga, a escada fica ao lado do gráfico e a fita ocupa a parte inferior. Em janelas menores,
os painéis ficam empilhados. Pausar a fita mantém a escada ativa. O perfil representa
a janela inteira e a filtragem por agressor altera apenas a tabela.

| Ferramenta | Como usar e o que conferir |
|---|---|
| **Escada** | Até 20 níveis limitados por lado com volumes agregados no preço. O horário é o da leitura local em UTC. Fixe ou centralize os preços. C e V preparam o lado e o preço na boleta. As linhas sem quantidade servem de referência. |
| **Livro gravado** | Em Escada ou na consulta da base, veja as ofertas salvas pelo coletor. Escolha a coluna do mapa ou mova o controle de tempo. A tabela mostra os níveis do instante selecionado. |
| **Fita** | Até 120 negócios recentes em 5, 15, 30 ou 60 segundos do servidor. Filtre por agressor e tamanho e escolha o destaque de volume. Pausar congela a exibição. O delta conta compras menos vendas identificadas. Sem identificação, a coluna continua sem lado. |
| **Volume por preço** | Veja os 40 maiores volumes por preço da mesma janela. **Perfil no gráfico** desenha em cada nível as compras, a parcela sem lado e as vendas. A tabela inclui o delta. Acima de 4.096 registros no recorte os totais ficam indisponíveis. |
| **Cotações** | Guarde até oito ativos visíveis nesta origem do navegador. Ordene por nome, spread ou horário. Selecionar outro ativo troca a série, fecha a boleta e desarma um clique. |
| **Cotações → Grade de gráficos** | Compare dois, quatro ou seis gráficos do terminal com até 180 velas cada. Vincule ativo, tempo gráfico ou cruz. **Abrir** transfere apenas a série selecionada para a mesa e fecha a boleta. |
| **Alertas** | Até 12 condições pelo bid atual, acima ou abaixo do preço indicado. Cada alerta dispara uma vez na aba visível. Trocar a série encerra esses alertas. |
| **Posições e ordens** | Veja a carteira SIM escolhida. **Gerir** leva à posição ou pendência da boleta. |
| **Execuções** | Consulte os negócios da carteira entre os 50 mais recentes da mesa. Confira hora, entrada ou saída, volume, preço, bruto e comissão. E e S marcam a vela da execução no gráfico. |
| **Conta MT5** | Consulte o saldo, o patrimônio, a margem livre e as ordens e posições do terminal. Filtre pelo ativo ou pela conta toda. A leitura exige a mesma conta da cotação. Com a boleta SIM fechada, selecione um ticket do ativo para ver a entrada, o stop, o alvo e o limite disponíveis no gráfico. As linhas MT5 são somente para consulta. |
| **Risco e margem** | Escolha volume do contrato, perda na moeda da conta ou percentual do saldo. Ajuste lado, stop e alvo em ticks. **Estimar** consulta o MT5 para os valores brutos. A tela identifica o perfil da conta e a hora do cálculo. |
| **Tempos** | Veja os percentis da leitura, da entrega à aba, da espera pelo próximo quadro e da idade do tick. O último ping conhecido ao servidor é outra medida. |

Clique com o **botão direito no painel de preço** para escolher um nível no passo do contrato.
Com cotação do terminal, **Alerta de bid** acompanha o preço escolhido. A linha fica no gráfico
até o disparo ou a exclusão. O histórico dessa aba fica em **Alertas** enquanto a série estiver
aberta. Com a boleta SIM, **Preparar compra SIM** e **Preparar venda SIM** preenchem uma pendente
para revisão, mesmo com um clique ativo. **Esc** fecha o menu. A boleta e a aba Alertas permitem
digitar os preços diretamente.

Na **Escada**, escolha até 1, 5, 10 ou 20 níveis por lado. O resumo soma as quantidades
recebidas nesse recorte. A barra mostra as proporções quando existem ofertas dos dois lados.
Ative **Acumular** para ler em cada linha a soma desde a melhor oferta daquele lado até o preço
indicado. As colunas acumuladas têm o símbolo Σ. As linhas de referência e as ordens do diário
SIM não entram nos totais. As ofertas podem mudar ou sumir antes da próxima leitura.

**Livro gravado** exibe até 60 fotografias por página e 20 níveis por lado em cada fotografia.
A intensidade usa a maior quantidade da página. Cada coluna corresponde a uma leitura, mesmo
quando os intervalos variam. O eixo vertical segue os preços registrados e pode recortar a
faixa ao redor da seleção. O horário UTC é do computador que fez a coleta. A base precisa
identificar o ativo pelo registro da tabela. Essas amostras não garantem cobertura entre leituras
nem identidade com a conta atual. O mapa fica indisponível no replay da boleta.

Para **B3**, selecione o código disponível na corretora, inclusive o vencimento se for um futuro.
Verifique o passo do preço e do lote. Confira se a fonte entrega negócio com volume, lado e livro.
Em alta atividade, use uma janela mais curta para manter o recorte abaixo do limite da fita.
Para **Forex**, confira o spread, as casas do preço, a moeda da conta e o lote fracionário mínimo.
Um tick é o passo de preço do contrato. A tela não faz uma conversão fixa para pips.
Uma fonte que entrega apenas bid e ask permite acompanhar preços e simular. A fita não transforma
uma variação das pontas em negócio, e a escada não cria profundidade fictícia.

Para observar os dois mercados, adicione os ativos em **Cotações** e abra a grade.
Ela começa pelo ativo do gráfico e pelos favoritos. Os demais painéis usam tempos gráficos
diferentes. Marcar **Ativo** ou **Tempo gráfico** aplica a escolha do primeiro painel a todos.
Depois, mudar esse campo em qualquer painel altera os demais. A cruz usa a hora de abertura
da vela sob o ponteiro e indica o fechamento da vela correspondente no outro gráfico, no eixo
do servidor. Se não houver vela naquele horário, o outro gráfico fica sem cruz.
Fechar a grade encerra essas leituras. A lista de cotações volta a receber atualizações.

Na aba **Conta MT5**, use **Marcar operações do dia** para ler a primeira entrada e a saída final
das 50 operações elegíveis mais recentes do ativo nessa conta. A origem é o histórico já gravado
em Performance. A leitura é pontual. Operações incompletas, reversões e horários fora das
velas carregadas ficam sem marca. E indica entrada e S indica saída. As linhas do ticket e as
marcas MT5 desaparecem ao trocar de ferramenta, perder a identificação da conta ou entrar em SIM.

A calculadora consulta os limites do símbolo e usa as estimativas nativas de
[resultado](https://www.mql5.com/en/docs/python_metatrader5/mt5ordercalcprofit_py) e
[margem](https://www.mql5.com/en/docs/python_metatrader5/mt5ordercalcmargin_py).
Ao dimensionar por perda, informe o seu limite para o stop. A mesa consulta a perda de
referência, arredonda o volume para baixo pelo passo do contrato e consulta o MT5 de novo
com o volume calculado. Se o mínimo ultrapassar o orçamento ou o cálculo final exceder
o limite, ela interrompe a estimativa. Nenhum tamanho é transferido para a boleta.
Ela estima uma operação isolada, sem efeito das demais posições, taxas ou deslizamento.
A perda bruta no stop é dividida pelo [saldo da conta](https://www.mql5.com/en/docs/constants/environment_state/accountinformation)
quando ele é positivo. Ganho / perda compara os valores brutos no alvo e no stop. A margem
livre serve para confronto com a estimativa e não representa aprovação da corretora.
A estimativa pode mudar com a próxima cotação. Um stop não garante o preço de execução.
O tamanho de lote do contrato é independente do volume inteiro do simulador.

## Operar no diário SIM

1. Escolha uma das duas carteiras e o modo SIM. Confira lado, unidades, stop, alvo e saldo livre.
   As carteiras compartilham o orçamento de risco de 60 ticks. O custo SIM é de um tick por
   unidade em cada lado. O resultado está em ticks.
2. **Comprar a mercado** usa o ask e **Vender a mercado** usa o bid. Para uma pendente,
   selecione lado, tipo e preço, use **Shift + clique** no gráfico ou selecione C ou V na escada.
   Comprar no bid ou vender no ask prepara o preço. Confira a proposta antes de confirmar.
3. Use **Pré-configurar saídas** para escolher a regra de proteção. Por exemplo, `50@8, 50@15`
   distribui metade em cada alvo, a 8 e 15 ticks da entrada, nos planos compatíveis.
   A prévia confere o lote inteiro e mostra os níveis finais. O stop e os alvos são simulados.
4. Arraste o rótulo do preço no gráfico ou um nível editável na escada e confira a alteração.
   Arrastar a posição escolhe um stop ou um alvo conforme o lado. Para editar pelo teclado, abra
   **Editar níveis**. Níveis controlados por grade ou parcial permanecem protegidos. **Stop na entrada**
   está sujeito à validação do preço e não cobre as comissões.
5. **Cancelar pendentes** preserva as posições. **Zerar + cancelar** retira pendências antes de
   fechar todas as posições da carteira selecionada. **Inverter** encerra e abre do outro lado na
   mesma transação local. Exige um único lado, sem grade nem pendências e com nova proteção fixa.
   Se a nova exposição for recusada, a original permanece. Confira as duas carteiras e os recibos.

No replay, **Próximo fechamento** avança uma barra. **Reproduzir** avança uma por vez, com
intervalos de 0,25 a 2 segundos após a resposta anterior. **Pausar** interrompe os próximos passos.
O passo em andamento ainda pode terminar. A mesa pausa ao ocultar a aba, interagir com a boleta
ou o gráfico e quando o diário registra eventos de ordem além do fechamento. A velocidade não
altera os preços ou as regras de execução por fechamento.

**Um clique SIM** começa desligado. A ativação exige confirmação para a carteira atual.
Vale para os dois botões de mercado com plano simples, saída fixa, alvo positivo e stop maior
que o spread. A API continua validando preço, revisão e risco. Sair da mesa, perder a fonte ou
mudar a carteira ou a série desarma o modo. Alterações, encerramentos, ativação pelo teclado e
atalhos continuam com revisão. Os botões de mercado ignoram o segundo evento de um clique duplo.

Na revisão manual, se o mercado mudar, **Confirmar** fica bloqueado. Mesmo que o preço volte,
use **Voltar e conferir** e revise a proposta atualizada. Um carimbo mais recente com o mesmo
preço e a mesma vela mantém a revisão. O serviço confere novamente a cotação ao confirmar.

O recibo aparece na própria boleta sem cobrir o gráfico ou o fluxo. Em uma entrada de um clique
a duração local vai do início da ação até a chegada da resposta da API. Ela inclui a conferência
do preço se a mesa estava sem exposição e a cotação mudou. Com revisão manual o relógio
começa após a confirmação. Esses tempos pertencem ao simulador.

Ative **Atalhos com foco no gráfico** e dê foco ao gráfico. Use **Alt+C** para comprar,
**Alt+V** para vender, **Alt+X** para cancelar pendências e **Alt+Z** para zerar e cancelar.
O teclado ignora repetição de tecla, formulários e diálogos abertos. Use **Esc** para sair de uma confirmação.

## Voltar no histórico sem trocar de série

Ao entrar pela **Mesa de negociação**, uma série longa abre já enquadrada nas velas recentes.
A largura disponível determina se a tela mostra inicialmente 60, 120 ou 240 velas. A quantidade
carregada fica disponível para arrastar e ampliar. Com o foco no gráfico, use **Home** para
enquadrar a série carregada e **End** para voltar ao preço.

Ao voltar à borda esquerda, use **+ Histórico** para ler mais velas, ou selecione **Mais histórico**
em **Zoom**. Escolher a ação confirma a leitura adicional. O MT5 pode sincronizar o histórico.
No terminal, o pedido confere a conta, a série, a vela atual e a validade da cotação. Na base,
a consulta preserva o recorte de datas. Os desenhos em edição e a região visível permanecem
no gráfico. O limite é de 5.000 velas. O recurso fica fora da boleta, do treino e da
investigação de angulação. Para a janela curta inicial de W1 ou MN1, use **Solicitar barras**
antes de voltar mais no histórico.

## Estudos e desenhos

Escolha os indicadores em **Operar**. Na consulta do terminal, os estudos de preço usam a
quantidade de velas solicitada e deixam a vela em formação fora do cálculo. Na virada, a mesa
reconfere os fechamentos da janela. Com a boleta SIM aberta, o mesmo registro Python recalcula
sobre as barras fechadas da janela operacional de até 180 velas. A vela em formação continua
recebendo preço nos dois casos. A investigação de angulação usa a fotografia da consulta.
O replay limita o cálculo ao cursor confirmado no diário. A troca de indicadores na mesa preserva a boleta.

Em **Desenhos**, escolha horizontal, vertical, linha, raio, seta, retângulo, Fibonacci, régua,
lápis ou texto. Ajuste cor, espessura e tamanho do texto. Use a lista para editar ou excluir um
traço e **Desfazer** para recuperar uma alteração. Os pontos acompanham a vela e o preço no zoom.
Até 100 desenhos e 2.048 pontos por série. **Salvar desenhos** grava na base configurada, com
controle de revisão por origem, instância, ativo e tempo gráfico. Salve antes de trocar de série.
Se outra janela salvar primeiro, confira a versão atual. Os desenhos no replay são temporários.

## O que medem os tempos

Em **Tempos → Ritmo**, escolha o intervalo de consulta. Mudar o ritmo inicia outra amostra.
A abertura direta da **Mesa de negociação** já seleciona **Rápido**. A consulta comum de
**Operar** começa em **Padrão**. A escolha vale para a tela aberta. O modo rápido usa mais recursos. Os intervalos são alvos
de leitura local na conexão WebSocket da janela. Podem aumentar se o serviço estiver ocupado.

| Ritmo | Preço | Escada | Fita e perfil |
|---|---:|---:|---:|
| Rápido | 20 ms | 80 ms | 100 ms |
| Padrão | 40 ms | 200 ms | 250 ms |
| Econômico | 100 ms | 400 ms | 500 ms |

A lista atualiza a cada 500 ms enquanto visível. A grade consulta
cada combinação de ativo e tempo uma vez a cada 500 ms. Painéis iguais compartilham a leitura.
Na virada de vela ela pede novamente a janela para conferir os fechamentos. A leitura agrupada
na ponte exige que as operações individuais já sejam permitidas. No livro ela reaproveita a
inscrição atual. Se preço e escada vencerem juntos, a ponte traz os dois na mesma chamada,
mantendo a validação de conta e as sequências independentes. Na fita ela inclui o último
segundo incompleto. A ponte antiga continua compatível
com a leitura em chamadas separadas. Não é preciso interromper uma ponte em uso para abrir a mesa.

O gráfico recebe a cotação assim que a janela valida a mensagem. A biblioteca agenda o desenho.
Quando várias cotações chegam no mesmo quadro, a medição considera a última. A revisão de uma
ordem considera todas as mudanças de preço recebidas, mesmo que o preço volte antes do desenho.
Os percentis usam até 120 atualizações. P95 indica o limite observado para
95% da amostra. A idade compara o carimbo do tick com o relógio local no callback de animação.
Inclui diferenças de relógio e o tempo que o preço já tinha na fonte. A medida não chega à varredura
física do monitor. **Início da consulta → quadro** mede a duração local por observação, sem a espera
pela consulta. Os percentis das etapas não devem ser somados. Use **Reiniciar medição** para
comparar outra configuração. **Exportar tempos** salva um CSV da janela com o horário do tick
e os tempos de cada observação, sem login, preços ou dados da carteira.
O [ping do MT5](https://www.mql5.com/en/docs/constants/environment_state/terminalstatus) é a última
leitura do terminal em microssegundos, exibida em milissegundos. Aceite e execução de ordens na
corretora exigem recibos próprios. Nenhuma dessas medidas comprova latência zero.

## Verificação reproduzível

No ambiente de desenvolvimento preparado pelo projeto, rode um lote por vez. No host com Fôlego,
use o launcher participante e as reservas do projeto. Use uma instalação de teste do navegador
compatível com Chrome acessível em `MT5_PLUS_TEST_BROWSER`.

```sh
.venv/bin/python -m pytest -q -s tests/test_plus_market_flow.py tests/test_plus_chart_drawings.py
.venv/bin/python -m pytest -q -s tests/test_plus_market_flow_browser.py
```

O primeiro lote compara 100 leituras alternadas por caminho em RPyC local com fonte sintética.
O segundo usa a API autenticada, o WebSocket e o navegador em perfil descartável. O relógio
sintético muda o preço a cada 67 ms, independentemente do instante da consulta. Procure por
`Cotação via RPyC`, `Escada + fita` e `Relógio sintético` na saída. O cenário `Quadros da mesa`
mede cruz, zoom e arrasto sobre 5.000 velas com três indicadores a 1600 × 1000. Usa o mesmo
instrumento do Laboratório para contar quadros acima de 25 e 50 ms. O cenário `Troca de período`
alterna M1 e M5 depois de abrir cada série uma vez. Conta até o segundo callback de quadro
após a atualização. O relógio do navegador não mede a entrega física do pixel ao monitor.

Na troca de período, o terminal é consultado a cada pedido. A API pode reaproveitar até quatro
resultados de estudos nativos se as velas fechadas, a origem, o período, o ativo e a seleção
continuarem idênticos. A tela mantém até quatro janelas fechadas em memória durante a consulta.
Se a API reconhecer a mesma revisão, devolve só a vela em formação da nova leitura, com o
tamanho e o limite da janela para conferência. Uma correção histórica ou outro fechamento
exige novo cálculo e a transferência completa. Desconectar o terminal interrompe a consulta.
A mesa não reutiliza esses resultados para liquidar operações SIM.
Os testes verificam identidade, isolamento,
sequência e os percentis, sem impor um tempo artificial ao ambiente de CI.

## Comparar uma tarefa completa

A referência para B3 é o [Profit Pro](https://ajuda.nelogica.com.br/hc/pt-br/articles/360041173631-Aprendendo-a-usar-o-Profit-Pro).
Para Forex, a [descrição dos planos BlackArrow](https://www.blackarrowtrading.com/pt/plans) distingue
o Chart Trading disponível no One e as ferramentas de fluxo a partir do Plus. A comparação
abaixo define o que conferir na bancada. A documentação descreve funcionalidades e não mede
o tempo, a cobertura do provedor ou a qualidade de execução.

| Tarefa | Produto e mercado de referência | Fonte necessária | Evidência a obter no Plus |
|---|---|---|---|
| Abrir a grade e vincular ativo e período | Profit Pro em B3 e BlackArrow Plus em Forex | Barras com período e origem identificados | Os seis painéis mudam para a série escolhida. Abrir um deles conserva a boleta fechada. |
| Mudar uma oferta na escada | Profit Pro em B3 e BlackArrow Plus em Forex | Livro do mesmo provedor e profundidade contratada | O destaque acompanha o preço. A quantidade anterior some e os botões de preço fixo permanecem no lugar. |
| Ver o fluxo e o volume por preço | Profit Pro em B3 e BlackArrow Plus em Forex | Negócios identificados, com lado quando publicado | Conferir a janela, a soma por lado e o volume sem agressor. Não classificar uma mudança de cotação como negócio. |
| Preparar entrada e mover a proteção | Profit Pro em B3 e BlackArrow One em Forex | Diário de teste e mesmo contrato | Revisar preço, unidades, risco e validade. Conferir a linha, o novo recibo ou o motivo de recusa. |
| Reconstruir uma operação | Profit Pro em B3 e BlackArrow Plus em Forex | Histórico de ordens e execuções da mesma carteira | Acompanhar entrada, saídas, comissão e saldo. Reabrir e conferir o recibo no diário. |

Para cada tarefa, registre instrumento, edição, feed, janela, resolução, cliques, mudanças de
foco necessárias, tempo até o primeiro sinal visual e tempo até a confirmação. Anote também
rejeições, lacunas e interrupções. Separe cenários SIM, histórico do Tester e execução DEMO.
Só compare resultados com o mesmo Windows, tela, contrato, dados e período, conforme a
[seção 18.1.9 da especificação](propostas/MT5_PLUS_ESPECIFICACAO.md).

Referências de uso na plataforma de comparação incluem [Chart Trading](https://ajuda.nelogica.com.br/hc/pt-br/articles/4406389040667-Chart-Trading),
[SuperDOM](https://ajuda.nelogica.com.br/hc/pt-br/articles/360049306591-SuperDOM),
[Times & Trades](https://ajuda.nelogica.com.br/hc/pt-br/articles/26682744285339-Times-Trades-e-Motion-Tracker)
e [Volume at Price](https://ajuda.nelogica.com.br/hc/pt-br/articles/360047070932-Volume-At-Price).
As capacidades disponíveis dependem das [ofertas](https://www.mql5.com/en/docs/python_metatrader5/mt5marketbookget_py)
e das [marcações dos ticks](https://www.mql5.com/en/docs/constants/structures/mqltick) da origem.
Para o aceite da execução nativa, veja a [especificação do Plus](propostas/MT5_PLUS_ESPECIFICACAO.md)
e as [dependências operacionais](../CONTINUAR_AQUI.md#dependências-operacionais-do-plus).
