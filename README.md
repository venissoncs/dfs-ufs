# Sistema Distribuído de Armazenamento de Arquivos — DComp Drive (UFS - COMP0470)

Projeto da disciplina de **Sistemas Distribuídos** (Prof. Rafael Oliveira Vasconcelos — Universidade Federal de Sergipe).

Sistema distribuído inspirado no HDFS/GFS com separação estrita entre **Plano de Controle** (metadados, alocação, detecção de falhas e re-replicação) e **Plano de Dados** (transferência direta de blocos entre cliente e nós de armazenamento), verificação de integridade com **SHA-256** e criptografia opcional **AES-256-GCM**.

---

## 1. Instalação e Configuração do Ambiente

### Pré-requisitos
- **Docker** e **Docker Compose** (v2+)
- **Python 3.11+** (para executar o cliente CLI localmente)

### Preparando o cliente local

```bash
# 1. Criar e ativar o ambiente virtual
python -m venv .venv

# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# Linux / macOS / WSL:
source .venv/bin/activate

# 2. Instalar dependências
pip install -r requirements.txt