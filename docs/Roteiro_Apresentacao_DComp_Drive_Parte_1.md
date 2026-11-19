# DComp Drive — Roteiro comentado da apresentação da Parte 1

**Formato:** um único apresentador conduz toda a demonstração pelo dashboard e explica a divisão de trabalho da equipe. **Duração planejada:** 4 minutos e 50 segundos, com 10 segundos de margem até o limite de 5 minutos.

As falas entre aspas são sugestões para leitura. As instruções em **Ação no painel** e **Comentário de ensaio** orientam quem opera a tela e não precisam ser narradas. Os tempos são metas; a recuperação deve ser demonstrada até concluir.

## Sequência para um único apresentador

| Tempo | Contribuição apresentada | Assunto |
|---|---|---|
| 0:00–0:45 | Vênisson Cardoso dos Santos | Introdução, arquitetura, metadados e painel. |
| 0:45–1:55 | Yasmim de Andrade Lima | Cliente no navegador, envio cifrado, replicação e download. |
| 1:55–3:15 | Filipe de Carvalho Godoy | Falha real de nó, heartbeats, recuperação e retorno. |
| 3:15–4:35 | Augusto Cesar Honorato dos Santos | Armazenamento, corrupção física, SHA-256 e reparo. |
| 4:35–4:50 | Vênisson Cardoso dos Santos | Encerramento e limites do protótipo. |

A mesma pessoa narra e opera o navegador do início ao fim. Os nomes na tabela indicam os responsáveis por cada parte do projeto; não representam troca de apresentador. Ao mencionar o próprio trabalho, o apresentador pode substituir seu nome por “eu”.

## Preparação — antes de iniciar a gravação

1. Abra o Docker Desktop e, no terminal do PyCharm, execute na raiz do projeto:

   ```powershell
   docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build -d
   ```

2. Abra `http://localhost:8000`. Atualize a página antes de começar o ensaio.
3. Confirme **5 de 5 Online**, **10 discos ativos** e o aviso de **Demonstração Docker**.
4. Deixe a criptografia **Ligada (AES-GCM)**. Copie o valor de `encryption.key_hex` do `config.yaml` para **Chave AES do cliente**, sem aspas. Não é necessário mostrar o valor na gravação.
5. Use **Mais Espaço Livre** como política de alocação e mantenha N=3.
6. Ajuste o zoom para deixar os controles e as informações legíveis. Recolha o resumo quando precisar de espaço para os blocos.
7. Inicie a gravação antes de clicar em **Criar arquivo de demonstração**: o envio faz parte da apresentação.

**Comentário de ensaio:** mantenha a mesma aba aberta após o envio. Recarregar a página apaga o hash do original guardado na memória da aba. O download ainda é verificado contra os metadados, mas a comparação independente com o original exige novo envio.

## 1. Abertura e arquitetura — contribuição de Vênisson (0:00–0:45)

**Ação no painel:** mostre o resumo com cinco nós e dez discos e, depois, os cartões das máquinas.

**Fala sugerida:**

> “Vou apresentar o DComp Drive, desenvolvido pela nossa equipe: Augusto, Filipe, Vênisson e Yasmim, para a Parte 1 do trabalho de Sistemas Distribuídos.
>
> Temos um controlador e cinco nós de armazenamento, cada um com dois discos simulados. O controlador mantém os metadados em SQLite, organiza os diretórios e coordena a localização e a recuperação das réplicas.
>
> Vênisson ficou responsável pelos metadados, persistência e painel. Os blocos são transferidos diretamente entre o cliente e os nós. Nesta demonstração, o próprio navegador funciona como cliente. Vou mostrar o envio e a leitura.”

**Comentário de ensaio:** não apresente os contêineres como cinco computadores físicos independentes. Eles executam no mesmo host.

## 2. Envio, criptografia e leitura — contribuição de Yasmim (0:45–1:55)

**Ação no painel:** clique em **Criar arquivo de demonstração**. Aguarde o envio e mostre o arquivo selecionado no inspetor.

**Fala sugerida durante o envio:**

> “A Yasmim ficou responsável pelo cliente, divisão em blocos e criptografia. Vou criar um arquivo de demonstração de cinco mebibytes. O navegador divide o conteúdo em blocos e, com a criptografia ligada, aplica AES-256-GCM antes de enviar os dados aos nós.
>
> Na configuração atual, o arquivo tem dois blocos. Usamos fator de replicação N igual a três e quórum de escrita W igual a dois. A escrita pode ser confirmada com duas cópias; a terceira é concluída em segundo plano.”

**Ação no painel:** mostre **Protegido (Íntegro)** e **3 de 3 cópias ativas** em cada bloco. Aponte as localizações em nós distintos.

**Fala sugerida após conferir as cópias:**

> “Agora temos três cópias ativas de cada bloco em máquinas distintas. Vou baixar o arquivo. O cliente verifica os blocos, decifra o conteúdo e recompõe o arquivo original.”

**Ação no painel:** clique em **Baixar** e mostre a área com os hashes completos e **Original e download: IGUAIS**.

> “Os hashes do original e do download são iguais. Isso confirma que o arquivo recuperado corresponde ao que foi enviado. Agora vou demonstrar a falha de um nó.”

**Comentário de ensaio:** o indicador N=3 na tabela é o fator desejado. A prova de que as cópias estão prontas é a contagem ativa de cada bloco no inspetor. Não provoque falha enquanto o arquivo estiver sub-replicado.

## 3. Falha real e recuperação — contribuição de Filipe (1:55–3:15)

**Ação no painel:** escolha uma máquina com borda azul que guarde uma réplica do arquivo. Clique em **Derrubar** e confirme. Expanda **Atividades do Cluster** se necessário.

**Fala sugerida:**

> “O Filipe ficou responsável pelos heartbeats, detecção de falhas e re-replicação. Vou parar uma máquina que armazena cópias deste arquivo. O botão interrompe o contêiner Docker de verdade.
>
> Os nós enviam heartbeats ao controlador. Quando essas mensagens deixam de chegar, o controlador passa a considerar o nó suspeito e, depois do timeout, morto. As réplicas que faltam são recriadas nos nós disponíveis.”

**Ação no painel:** acompanhe os estados que efetivamente aparecerem. Mostre o arquivo e as novas localizações das réplicas quando o reparo concluir.

> “A recuperação foi concluída: o arquivo voltou ao estado íntegro e cada bloco tem três cópias ativas nos nós restantes. Vou baixar novamente para confirmar que o conteúdo continua correto.”

**Ação no painel:** clique em **Baixar** e mostre **IGUAIS**. Em seguida, clique em **Religar Máquina** no nó parado e aguarde **5 de 5 Online**.

> “O download continua igual ao original. Agora religamos o nó, que se registra novamente no controlador. Em seguida, vou demonstrar a detecção de corrupção.”

**Comentário de ensaio:** a detecção leva tempo, e o reparo acrescenta um período variável. Use a espera para explicar os heartbeats. Se uma transição for rápida demais para aparecer na tela, mostre o evento registrado, sem afirmar que ela foi vista ao vivo.

## 4. Corrupção, integridade e reparo — contribuição de Augusto (3:15–4:35)

**Ação no painel:** confirme o arquivo íntegro. No inspetor, clique em **Corromper Réplica** ao lado de apenas uma cópia e confirme.

**Fala sugerida:**

> “O Augusto ficou responsável pelos nós de armazenamento e pela verificação dos blocos. Os nós armazenam os blocos e verificam sua integridade com SHA-256. Também existe uma verificação periódica, chamada scrubbing.
>
> Vou alterar os bytes de uma única réplica no volume Docker do nó selecionado. As outras cópias serão preservadas. Em seguida, vamos solicitar a verificação de integridade.”

**Ação no painel:** clique em **Verificar Integridade Agora**. Expanda o histórico em modo amigável ou **Ver JSON Técnico**, conforme ficar mais legível. Mostre o evento de detecção referente ao bloco e acompanhe o reparo.

**Fala sugerida após a detecção:**

> “O sistema detectou que os dados não correspondem ao hash esperado. A réplica inválida deixa de ser considerada uma cópia íntegra, e o controlador solicita a criação de uma nova cópia a partir dos nós saudáveis.”

**Ação no painel:** aguarde **Íntegro** e **3 de 3 cópias ativas** em cada bloco. Clique em **Baixar** e mostre os hashes.

> “As três cópias foram restauradas. O arquivo baixado continua com o mesmo SHA-256 do original, comprovando a preservação do conteúdo após a corrupção.”

**Comentário de ensaio:** o scrubbing periódico pode detectar a corrupção antes da verificação manual. Nesse caso, diga: “A verificação periódica já detectou a corrupção; o evento aparece no histórico.” O retorno do botão de verificação não significa, sozinho, que a re-replicação terminou: confira as três cópias no inspetor.

## 5. Encerramento (4:35–4:50)

**Ação no painel:** mostre o arquivo íntegro e os cinco nós Online.

**Fala sugerida:**

> “Demonstramos envio cifrado com replicação, leitura com verificação de integridade, recuperação após a parada de um nó e reparo de uma réplica corrompida. Os nós executam no mesmo host e o controlador é único. A avaliação de desempenho e escala fica para a Parte 2.”

## Depois da gravação

- Confirme que os cinco nós estão Online.
- Se quiser limpar, exclua somente a pasta exclusiva criada para o ensaio em `/demonstracao-painel/`.
- Confira se o vídeo mostra os hashes e as contagens de réplicas com legibilidade e tem até cinco minutos.
- Se a recuperação ultrapassar o tempo reservado, ajuste as falas e repita o ensaio. Não apresente uma recuperação incompleta como concluída.

## Respostas curtas para perguntas

| Pergunta | Resposta sugerida |
|---|---|
| Por que N=3 e W=2? | N é a quantidade desejada de cópias. W é a quantidade de confirmações exigida para publicar a escrita; as demais cópias convergem em segundo plano. |
| O controlador guarda o conteúdo dos arquivos? | No fluxo normal de envio e download, guarda os metadados; os blocos trafegam diretamente entre cliente e nós. |
| SHA-256 faz a criptografia? | SHA-256 verifica integridade. A cifra usada é AES-256-GCM. |
| O que acontece se o controlador cair? | Os metadados persistem em SQLite, mas novas operações que dependem do controlador ficam indisponíveis até seu retorno. Não há controlador redundante. |
| O que esta demonstração comprova? | O funcionamento das operações e da recuperação neste cluster pequeno; não mede a capacidade ou a escala máxima do sistema. |
| Os cinco nós protegem contra a queda do computador inteiro? | Neste ambiente, não. Os contêineres compartilham o mesmo host físico. |
