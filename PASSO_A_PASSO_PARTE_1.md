# DCOMP DRIVE - COMANDOS DA DEMONSTRACAO DA PARTE 1

Para fazer a demonstração toda pelo navegador, siga a seção **Demonstração completa pelo painel** do [README](README.md). Inicie esse modo com:

```powershell
docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build -d
Start-Process 'http://localhost:8000'
```

Execute esses comandos na raiz do projeto. Depois, criação do arquivo, download com hashes, parada/retorno de nó e corrupção de réplica são feitos pelos botões. As etapas abaixo continuam disponíveis como alternativa pelo terminal.

Use o Terminal da sua IDE com PowerShell. Prepare a `.venv` conforme o README. O script `demo_parte1.py` está na raiz do projeto; ajuste `$repo` se o projeto estiver em outro local.
Copie os comandos para o PowerShell, uma etapa por vez.
Espere cada comando terminar antes de continuar. Mantenha o Docker aberto.
Os caminhos completos funcionam mesmo com o terminal em C:\WINDOWS\system32.

## 1. DEFINIR OS CAMINHOS (execute novamente se abrir outro terminal)

```powershell
$repo = 'C:\Users\Vênisson Cardoso\OneDrive\Documentos\GitHub\dfs-ufs'
$pythonDemo = Join-Path $repo '.venv\Scripts\python.exe'
$demo = Join-Path $repo 'demo_parte1.py'
```

## 2. INICIAR E CONFERIR O CLUSTER

```powershell
docker compose --project-directory "$repo" up -d
docker compose --project-directory "$repo" ps
Start-Process 'http://localhost:8000'
```

No painel, aguarde cinco nos VIVO e dez discos antes de preparar.

## 3. PREPARAR O ARQUIVO EXCLUSIVO DE DEMONSTRACAO

```powershell
& $pythonDemo $demo preparar --repo $repo
```

Se aparecer "Sessao de demonstracao ja existente", siga para enviar.
O arquivo tem 5 MiB e sera dividido em dois blocos na configuracao atual.

## 4. ENVIAR COM CRIPTOGRAFIA E AGUARDAR TRES REPLICAS

```powershell
& $pythonDemo $demo enviar --repo $repo
```

## 5. MOSTRAR ESTADO E LOCALIZACAO DAS REPLICAS

```powershell
& $pythonDemo $demo estado --repo $repo
```

## 6. BAIXAR E CONFERIR O HASH

```powershell
& $pythonDemo $demo baixar --repo $repo
```

Resultado esperado: SHA-256 confere: SIM.

## 7. PARAR UM NO QUE CONTEM UMA REPLICA (PARADA REAL DO CONTEINER)

```powershell
& $pythonDemo $demo falhar --repo $repo
```

Observe a deteccao da falha no painel. Esta etapa para um no do cluster
e afeta temporariamente os arquivos que dependam dele.

## 8. AGUARDAR A RECUPERACAO DAS TRES REPLICAS NOS NOS RESTANTES

```powershell
& $pythonDemo $demo aguardar --repo $repo
```

## 9. COMPROVAR O DOWNLOAD APOS A FALHA

```powershell
& $pythonDemo $demo baixar --repo $repo
```

## 10. RELIGAR O NO E AGUARDAR SEU RETORNO

```powershell
& $pythonDemo $demo religar --repo $repo
```

## 11. CORROMPER UMA REPLICA DO ARQUIVO DE DEMONSTRACAO E VERIFICAR REPARO

```powershell
& $pythonDemo $demo corromper --repo $repo
```

O comando altera uma copia no volume Docker, baixa o arquivo, compara
o hash e aguarda o reparo. A deteccao ocorre na leitura ou no scrubbing.

## 12. MOSTRAR OS EVENTOS DA DEMONSTRACAO

```powershell
& $pythonDemo $demo eventos --repo $repo
```

## 13. CONFERIR O ESTADO FINAL

```powershell
& $pythonDemo $demo estado --repo $repo
docker compose --project-directory "$repo" ps
```

## 14. LIMPEZA OPCIONAL, SOMENTE DEPOIS DE CONCLUIR A DEMONSTRACAO

```powershell
& $pythonDemo $demo religar --repo $repo
& $pythonDemo $demo limpar --repo $repo
```

A limpeza remove apenas os dados da sessao de demonstracao.
Para fazer outro ensaio, volte a preparar e enviar.

## CONSULTAS EM CASO DE ERRO (execute conforme necessario)

```powershell
& $pythonDemo $demo --help
docker compose --project-directory "$repo" ps
docker compose --project-directory "$repo" logs --tail 100 controller
docker compose --project-directory "$repo" logs --tail 100 node1 node2 node3 node4 node5
```

Se interromper o ensaio depois de falhar, execute religar.
Se a recuperacao falhar, consulte os logs antes de prosseguir.
Nao execute docker compose down --volumes: isso remove os volumes do cluster.
