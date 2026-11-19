# Sistema Distribuído de Armazenamento de Arquivos — DComp Drive (UFS - COMP0470)

Projeto da disciplina de **Sistemas Distribuídos** (Prof. Rafael Oliveira Vasconcelos — Universidade Federal de Sergipe).

Sistema distribuído inspirado no HDFS/GFS com separação estrita entre **Plano de Controle** (metadados, alocação, detecção de falhas e re-replicação) e **Plano de Dados** (transferência direta de blocos entre cliente e nós de armazenamento), verificação de integridade com **SHA-256** e criptografia opcional **AES-256-GCM**.

Documentação da Parte 1:

- [Relatório técnico em PDF](docs/Relatorio_Tecnico_DComp_Drive_Parte_1.pdf).
- [Passo a passo da demonstração](PASSO_A_PASSO_PARTE_1.md).
- [Vídeo de apresentação e demonstração da Parte 1 (Google Drive)](https://drive.google.com/file/d/1Y-igUKgNMbp8wjdpUULqz2bFh5YRGtVD/view?usp=sharing).
- [Roteiro comentado da apresentação, dividido por integrante](docs/Roteiro_Apresentacao_DComp_Drive_Parte_1.md).


---

## 1. Instalação e Configuração do Ambiente

### Pré-requisitos
- **Docker** e **Docker Compose** (v2+) ou **Python 3.11+**

### Preparando o ambiente Python local

```bash
# 1. Criar e ativar o ambiente virtual
python -m venv .venv

# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# Linux / macOS / WSL:
source .venv/bin/activate

# 2. Instalar dependências
pip install -r requirements.txt
```

---

## 2. Como Subir o Cluster (1 Controlador + 5 Nós de Armazenamento)

### Inicialização pelo PyCharm no Windows (PowerShell)

1. Abra a pasta `dfs-ufs` como projeto no PyCharm.
2. Inicie o Docker Desktop e aguarde o mecanismo Docker ficar disponível.
3. Abra **Terminal**, na parte inferior do PyCharm, e selecione **PowerShell**.
4. Entre na pasta do projeto e inicie o cluster:

```powershell
# Ajuste o caminho se o projeto estiver em outra pasta.
$repo = 'C:\Users\Vênisson Cardoso\OneDrive\Documentos\GitHub\dfs-ufs'
Set-Location -LiteralPath $repo

docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build -d
docker compose ps
Start-Process 'http://localhost:8000'
```

No painel, aguarde **cinco nós VIVO e dez discos**. O controlador usa a porta
**8000**, e os cinco nós usam **8001 a 8005**; essas portas devem estar livres.
Esse comando habilita os botões de parada e retorno real de contêineres no painel.
Mantenha o Docker Desktop aberto durante o uso. Escolha uma das opções de
inicialização abaixo: Docker Compose ou execução local.

Para usar a CLI no mesmo terminal, prepare o ambiente Python conforme a seção 1
e execute o interpretador da `.venv` diretamente, sem precisar ativá-la:

```powershell
$pythonDemo = Join-Path $repo '.venv\Scripts\python.exe'
& $pythonDemo -m client.cli status
```

Execute os comandos pelo **Terminal** do PyCharm; não é necessário usar o botão
**Run**. Durante a apresentação, alterne entre o terminal e o painel no navegador.

#### Demonstração completa pelo painel

Com o cluster iniciado pelo comando acima, abra **http://localhost:8000** e atualize
a página. O aviso deve informar **Demonstração Docker**. A partir daí, a apresentação
pode ser feita pela interface, sem comandos no terminal:

1. Se a criptografia estiver ligada, preencha **Chave AES do cliente** com o valor
   de `encryption.key_hex` no `config.yaml`. Ela fica apenas na memória da aba.
2. Clique em **Criar arquivo de demonstração**. O navegador gera e envia um arquivo
   de 5 MiB para uma pasta exclusiva, com N=3. Na configuração de blocos de 4 MiB,
   o arquivo tem dois blocos. O hash do original aparece na área de verificação.
3. Aguarde **Íntegro** e **3 de 3 cópias ativas** em cada bloco. Clique em **Baixar**
   e confira **Original e download: IGUAIS** e os hashes completos na área de verificação.
4. Clique em **Derrubar** em uma máquina destacada que contenha uma réplica e
   confirme. O contêiner para de verdade; a interface acompanha a ausência de
   heartbeats e as transições Online → Suspeito → Offline.
5. Aguarde o arquivo voltar a **Íntegro**, com três réplicas por bloco nos outros
   nós. Baixe novamente e confira o hash. Clique em **Religar Máquina** no nó
   parado e aguarde seu retorno a Online.
6. No inspetor do arquivo, clique em **Corromper Réplica** em apenas uma cópia.
   Isso altera o bloco no volume Docker daquele nó. Clique em **Verificar
   Integridade Agora** ou baixe o arquivo para provocar a leitura; o scrubbing
   periódico também pode detectar a corrupção antes do clique.
7. Expanda **Atividades do Cluster** para mostrar a detecção e o reparo. Aguarde
   novamente três cópias íntegras e baixe para conferir **IGUAIS**.
8. Ao terminar, confirme os cinco nós Online. Para limpar o ensaio, use o botão
   de excluir na pasta exclusiva `/demonstracao-painel/<identificador>`.

Mantenha a mesma aba aberta: os hashes dos originais enviados ficam em memória.
Após recarregar a página, a leitura ainda verifica o hash dos metadados, mas a
comparação independente com o original exige enviá-lo novamente nessa aba.

O arquivo `docker-compose.demo.yml` monta o socket Docker no controlador e limita
a porta do painel ao computador local. Esse modo é destinado ao ensaio local:
o socket dá ao controlador acesso ao Docker. As ações implementadas aceitam apenas
parar/iniciar os cinco serviços de armazenamento deste projeto e corromper uma
réplica cadastrada; não há entrada para comandos livres.
Para o cluster comum, sem acesso ao Docker pelo controlador, use apenas a Opção A.

#### Roteiro alternativo pelo terminal

O script auxiliar `demo_parte1.py` está na raiz do repositório. A variável `$demo`
usa a pasta definida em `$repo`; em outro computador, ajuste apenas `$repo`.
O caminho absoluto permite
executá-lo mesmo se o terminal estiver em outra pasta, como `C:\WINDOWS\system32`.

```powershell
$demo = Join-Path $repo 'demo_parte1.py'
& $pythonDemo $demo preparar --repo $repo
& $pythonDemo $demo enviar --repo $repo
& $pythonDemo $demo baixar --repo $repo
```

Execute uma linha por vez e aguarde a conclusão. Se `preparar` informar que já
existe uma sessão, prossiga com `enviar`. No download, confira a mensagem
**SHA-256 confere: SIM**. As etapas de parada real de nó, corrupção e recuperação
estão no [passo a passo completo da Parte 1](PASSO_A_PASSO_PARTE_1.md).

### Opção A: Via Docker Compose (Recomendado para Contêineres)
```bash
docker compose up --build -d
```

### Opção B: Execução Local Multi-Processo (Desenvolvimento e Apresentação)
```bash
python run_local_cluster.py
```

### Popular Dados de Demonstração (Opcional)
```bash
python prepare_presentation.py
```

### Endereços e Interfaces
- **Painel Web Interativo (RF2 Bônus / RF11):** http://localhost:8000 (ou http://localhost:8000/dashboard)
- **Swagger UI / Documentação OpenAPI:** http://localhost:8000/docs
- **Status e Métricas JSON (RF11):** http://localhost:8000/cluster/status (e http://localhost:8000/metrics)
- **Storage Nodes (5 nós com 2 discos cada):** `http://localhost:8001` até `http://localhost:8005`

---

## 3. Exemplos de Uso da CLI (`client.cli`)

```bash
# 1. Verificar estado geral do cluster, nós e discos
python -m client.cli status

# 2. Criar e listar diretórios
python -m client.cli mkdir /projetos/ufs
python -m client.cli ls /projetos

# 3. Enviar arquivo (put) com fator de replicação N=3 e criptografia AES-256-GCM opcional
python -m client.cli put ./README.md /projetos/ufs/README.md -n 3
python -m client.cli put ./README.md /projetos/ufs/secreto.md -n 3 --encrypt

# 4. Consultar metadados detalhados e localização das réplicas (stat)
python -m client.cli stat /projetos/ufs/README.md
python -m client.cli stat /projetos/ufs/README.md --json

# 5. Baixar arquivo (get) validando SHA-256 e decifrando automaticamente
python -m client.cli get /projetos/ufs/README.md ./README_baixado.md

# 6. Renomear ou mover arquivo/diretório (mv)
python -m client.cli mv /projetos/ufs/README.md /projetos/ufs/README_v2.md

# 7. Esvaziar planejadamente um nó antes de manutenção (drain) acompanhando progresso
python -m client.cli drain node1 --watch

# 8. Remover arquivo (rm) e diretório (rmdir)
python -m client.cli rm /projetos/ufs/README_v2.md
python -m client.cli rmdir /projetos/ufs --recursive
```

---

## 4. Executando os Testes Automatizados

```bash
# Testes funcionais de Metadados, Alocação sem repetição, Locks e Persistência (Vênisson Cardoso dos Santos)
python experiments/test_metadata_p1.py

# Teste Integrado E2E completo (1 Controlador + 5 Storage Nodes + CLI completa)
python experiments/test_e2e_cli.py

# Regressões das correções da Parte 1 (banco e discos temporários)
python experiments/test_part1_regressions.py

# Validação em contêineres (Docker aberto; projeto, volumes e portas isolados)
python experiments/test_docker_cluster.py
```

O E2E usa portas 18000–18005 e dados temporários. Quando Node.js está disponível,
também executa o JavaScript real de transferência do painel com WebCrypto e `fetch`,
um DOM mínimo e verificação de CORS. Isso valida o protocolo, não a aparência visual.
O teste Docker constrói a imagem e valida transferência cifrada, corrupção de um
bloco no volume, parada e retorno de nó, persistência após reinício do controlador
e drain. Ao terminar, remove somente o ambiente temporário criado para esse teste.
O `.dockerignore` mantém ambiente virtual e dados locais fora da imagem.

Para conferir as ações reais do painel no ambiente local de demonstração:

```powershell
node experiments/test_dashboard_demo.cjs
```

Esse ensaio usa o JavaScript de transferência do painel e WebCrypto, gera um arquivo
exclusivo, para e religa um nó real, corrompe uma réplica, confere os hashes e os
eventos e remove seus próprios dados ao concluir. Requer Node.js e o cluster
iniciado com `docker-compose.demo.yml`; a parada afeta temporariamente o nó inteiro.

## Decisões de funcionamento da Parte 1

### Escrita, concorrência e consistência

Cada envio recebe uma sessão persistente e um lease exclusivo de 120 segundos para
o caminho de destino. O cliente renova o lease ao enviar os blocos; confirmações
válidas também o renovam. Sessões vencidas são canceladas periodicamente, sem exigir
reinício do controlador. Se houver falha do controlador, sessões ainda válidas
permanecem no SQLite e podem continuar; sessões vencidas são desfeitas.

A publicação de uma versão é uma transação no controlador: todos os seus blocos
precisam de W réplicas confirmadas em nós vivos ou suspeitos. O cliente chama
`POST /files/uploads/{file_id}/complete` e recebe o estado efetivamente publicado.
As cópias restantes, até N, são criadas em segundo plano. Uma escrita com W=2 e N=3
pode, portanto, terminar inicialmente como `SUB_REPLICADO`. A proteção contra N−1
falhas depende de já existirem N cópias em domínios de falha distintos.

O W efetivo é fixado na alocação e persistido: `max(1, min(W configurado, N,
menor quantidade de destinos alocados por bloco))`. Se a política de escrita
sub-replicada estiver desligada, a alocação é rejeitada quando faltam destinos para N.
Se estiver ligada, o W pode ser reduzido; a resposta de alocação informa esse valor.
A CLI mostra o estado final e tenta outro destino se um nó falhar.

Na sobrescrita, a versão anterior continua disponível até a nova atingir o quórum.
Cancelar ou expirar o envio preserva a versão anterior. Os blocos substituídos entram
em uma fila persistente de limpeza, com tolerância de 5 minutos para leituras já
iniciadas. Leituras que ultrapassem essa janela podem precisar ser repetidas.
Uma nova criação ainda incompleta não pode ser lida. Remoção e movimentação de
caminhos com escrita ativa recebem HTTP 409.

O modelo adotado combina publicação atômica e serialização de escritas por caminho
no controlador único com convergência eventual da quantidade de réplicas. Não há
consenso entre múltiplos controladores nem alegação de consistência forte global.
Na ausência do controlador, novas operações de metadados são recusadas, priorizando
a coordenação do namespace em vez da disponibilidade sob partição (trade-off CAP).
O quórum W confirma persistência de cópias; não é um protocolo de consenso.

### Integridade, criptografia e discos

O SHA-256 do arquivo completo é calculado sobre o texto claro. O hash de cada bloco
é calculado sobre os bytes armazenados: cifrados quando AES-256-GCM estiver ativo.
A cifra acontece no cliente (CLI ou navegador), permitindo que os storage nodes
validem os blocos sem decifrá-los. O formato é nonce de 12 bytes, conteúdo cifrado
e tag GCM de 16 bytes. O nó grava em temporário, sincroniza com `fsync`, relê e
verifica o hash, e só então publica o bloco e confirma ao controlador.

A chave compartilhada da CLI fica em `encryption.key_hex` no YAML. A chave incluída
no exemplo é apenas de demonstração. No painel, o usuário fornece a mesma chave
quando a cifra é necessária; ela não é enviada ao controlador pelo fluxo de
transferência nem gravada no armazenamento do navegador. Não há gestão de chaves,
autenticação de usuários ou proteção para implantação pública neste protótipo.

Discos são diretórios com capacidade simulada por `SIMULATED_DISK_CAPACITY_BYTES`.
O heartbeat informa os discos acessíveis; uma pasta que desaparece durante a execução
não é recriada pelo heartbeat ou pela leitura. Na inicialização do nó, os diretórios
configurados são criados para preparar o ambiente de demonstração. O retorno de um
disco provoca novo registro, com inventário por disco e hashes conferidos contra os
metadados. A capacidade simulada não representa o espaço físico real do volume.

O posicionamento prefere máquinas distintas (`host_id`), sem repetir o mesmo par
nó/disco. Quando faltam máquinas, permite discos diferentes da mesma máquina;
essas cópias não protegem contra a perda dessa máquina. Pastas e processos iniciados
na mesma máquina física simulam os domínios de falha, não fornecem isolamento real.

### Plano de dados e endereços

CLI e navegador transferem blocos diretamente para os storage nodes. O controlador
atende a alocação, confirmação, publicação e consulta de metadados. As antigas rotas
de proxy `/dashboard/upload` e `/dashboard/download` foram substituídas pelo cliente
JavaScript do painel. `prepare_presentation.py` usa a CLI para preparar os arquivos.

`NODE_URL` é o endereço interno usado entre os serviços; `NODE_PUBLIC_URL` é o
endereço anunciado para CLI/navegador. No Docker Compose local, os endereços públicos
são `http://localhost:8001` até `http://localhost:8005`. Para acesso a partir de outra
máquina, configure os nomes/IPs acessíveis pelo cliente. Configure também
`DFS_CORS_ORIGINS` nos nós com as origens do painel, separadas por vírgula.
Para o painel, WebCrypto exige localhost ou HTTPS; um painel em HTTPS também precisa
de destinos HTTPS para evitar bloqueio de conteúdo misto no navegador.

### Limites e verificação

Há um controlador e um SQLite; o banco precisa ser preservado e ter backup para
recuperar a perda do disco do controlador. Reinício de processo é suportado, mas
alta disponibilidade do controlador não é implementada. Cliente e navegador montam
o arquivo em memória, portanto arquivos grandes dependem da memória disponível.
O algoritmo de hash implementado é SHA-256; o campo de configuração não seleciona
outros algoritmos. O limite de recuperação é de concorrência, não de MB/s.

No modo `docker-compose.demo.yml`, os botões Derrubar/Religar controlam os
contêineres reais e Corromper Réplica altera os bytes no volume do nó selecionado.
A detecção da parada depende dos heartbeats. Confirme N cópias íntegras antes de
provocar falhas. Para ensaios automatizados isolados de corrupção e perda de disco,
use os testes descritos acima.

Os testes locais verificam correção em um cluster pequeno. Capacidade, vazão e
escala máxima ainda precisam ser medidos na Parte 2; não há garantia quantitativa
de escalabilidade nesta entrega.

---

## 5. Divisão de Tarefas da Equipe (4 Integrantes)

| Integrante | Papel Principal | Arquivos no Repositório |
| :--- | :--- | :--- |
| **Vênisson Cardoso dos Santos** | Metadados, Árvore de Diretórios, Regra de Não Repetição (RF3/RF7), Concorrência (RF8), Persistência SQLite (RF10) e Painel Web (RF2 Bônus) | `controller/database.py`, `controller/metadata_routes.py`, `controller/dashboard_routes.py`, `experiments/test_metadata_p1.py` |
| **Filipe de Carvalho Godoy** | Descoberta Automática (RF6), Heartbeats, Detecção de Falhas e Re-replicação (RF5), Drain (RF7) e Status/Métricas (RF11) | `controller/cluster_routes.py`, `controller/failure_manager.py`, `experiments/test_fault_tolerance.py` |
| **Augusto Cesar Honorato dos Santos** | Nó de Armazenamento: Plano de Dados, Gravação/Leitura de Blocos, Verificação SHA-256, Scrubbing em Background (RF4) e Replicação entre Nós | `storage_node/main.py`, `storage_node/disk_manager.py`, `storage_node/node_workers.py`, `experiments/baseline.py` |
| **Yasmim de Andrade Lima** | Cliente CLI Completo (RF2), Divisão em Chunks, Criptografia AES-256-GCM (RF9), Logs Estruturados (RF12) e Docker Compose | `client/cli.py`, `common/*`, `docker-compose.yml`, `Dockerfile`, `README.md` |
