# Instalar o MT5 Plus em outro computador

Prévia de pesquisa de 28/12/2026. O nome do ZIP contém os primeiros 12 caracteres da revisão. O rodapé do Plus deve mostrar a mesma revisão. Esta prévia reúne AO/AC (42a89f11fd0e) e a comparação de Experts (8af9a184c3dc). O exemplo do SDK acompanha o gerador e o estudo AO/AC usa chaves inteiras de 64 bits ao comparar grupos.

## Primeiro acesso

1. Confira o SHA-256 do ZIP com o arquivo de mesmo nome terminado em `.sha256`. No Windows, use `Get-FileHash .\MT5-Plus-*.zip`. No Linux, use `sha256sum -c MT5-Plus-*.zip.sha256`.
2. Extraia o ZIP inteiro em uma pasta nova e permanente, com permissão de escrita. Evite pastas de sistema. A instalação baixa dependências pela internet. Recomendamos Python 3.11 de 64 bits com Tk. No Linux, a instalação dos pacotes de sistema pode pedir sudo.
3. No **Windows**, abra `instalar-plus.bat` com dois cliques. No **Linux**, abra o terminal na pasta extraída e rode `bash instalar-plus.sh`. Aguarde a conclusão do diagnóstico.
4. Abra **MT5 Plus (prévia)** na área de trabalho ou no menu. Também é possível usar `run.bat --plus` no Windows ou `./run.sh --plus` no Linux. O navegador usa um serviço local. Mantenha a pasta instalada no lugar.

O instalador da prévia não instala o terminal MT5, não cria conta e não ativa a ponte. Os instaladores sem a palavra “plus” são do aplicativo clássico. A instalação cria uma base local nova. Histórico, senhas, contas, presets particulares e configurações de outra máquina ficam de fora.

## Conferência

Em Backtests, selecione pelo menos dois Experts. Abra **Comparar Experts por timeframe**. Para escolher uma série, primeiro carregue o histórico do ativo e do período em Dados. Consulte o [guia da comparação](docs/BACKTEST_MULTIEXPERT.md). Os seis Gradientes pertencem ao ensaio separado do Strategy Tester DEMO. Usar a prévia não habilita negociação real nem comprova rentabilidade. O ensaio nativo depende de terminal, conta DEMO, ferramentas e dados próprios, fora deste pacote.

Se a instalação falhar, veja o diagnóstico na janela e a pasta `logs`. Corrija a pendência e repita o mesmo instalador. A reinstalação pelo instalador Plus preserva os arquivos de configuração, os comentários, a lista de símbolos e as credenciais. Se necessário, corrija configurações inválidas antes de repetir. Não apague o banco. Em outra atualização, conserve a pasta anterior até concluir a verificação. Para recuperar os atalhos anteriores, rode o instalador Plus naquela pasta.
