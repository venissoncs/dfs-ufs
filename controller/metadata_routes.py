"""
PESSOA 1: Rotas de Metadados, Árvore de Diretórios, Alocação de Blocos e Concorrência.
Implementa: RF1, RF3 (regra de não repetição), RF7 (limite de espaço na escolha) e RF8 (locks).
"""
from fastapi import APIRouter, HTTPException
from common.schemas import (
    AllocateFileRequest,
    AllocateFileResponse,
    ConfirmChunkRequest,
    DirectoryRequest,
    RenameRequest,
    FileState,
)
from common.logger import log_event

router = APIRouter(tags=["Metadata & Files (Pessoa 1)"])


@router.post("/files/allocate", response_model=AllocateFileResponse)
def allocate_file(req: AllocateFileRequest):
    """
    TODO (Pessoa 1):
    1. Verificar/adquirir lock de escrita para `req.path` (RF8).
    2. Consultar `storage_nodes` (estado VIVO) e `node_disks` (uso < limite 90%).
    3. Para cada chunk em `req.chunks`, selecionar N destinos respeitando:
       - Nunca 2 réplicas no mesmo disco;
       - Nunca 2 réplicas na mesma máquina (`host_id`) enquanto houver máquinas suficientes.
    4. Se houver menos nós disponíveis que N, checar `allow_under_replicated_writes` no config.
    5. Inserir arquivo (estado EM_ESCRITA), chunks e réplicas (PENDING) no SQLite.
    """
    log_event("controller", "FILE_ALLOCATE_REQUEST", target_id=req.path, size=req.size)
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar /files/allocate")


@router.post("/files/confirm-chunk")
def confirm_chunk(req: ConfirmChunkRequest):
    """
    TODO (Pessoa 1):
    1. Marcar a réplica (chunk_id, node_id, disk_id) como ACTIVE no SQLite.
    2. Verificar se todos os chunks do arquivo atingiram o quórum W (ou N).
    3. Atualizar estado do arquivo para INTEGRO ou SUB_REPLICADO e liberar o lock de escrita.
    """
    log_event("controller", "CHUNK_CONFIRMED", target_id=req.chunk_id, node_id=req.node_id)
    return {"status": "ok"}


@router.get("/files/metadata")
def get_file_metadata(path: str):
    """
    TODO (Pessoa 1):
    Retornar tamanho, data, hash, estado do arquivo e lista de blocos com URLs das réplicas VIVAS.
    Garantir que arquivos EM_ESCRITA não sejam entregues incompletos (RF8).
    """
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar /files/metadata")


@router.delete("/files")
def delete_file(path: str):
    """TODO (Pessoa 1): Remover metadados do arquivo e instruir nós a apagarem os blocos."""
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar DELETE /files")


@router.post("/files/rename")
def rename_file(req: RenameRequest):
    """TODO (Pessoa 1): Renomear/mover arquivo ou diretório."""
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar /files/rename")


@router.post("/dirs")
def create_directory(req: DirectoryRequest):
    """TODO (Pessoa 1): Criar diretório no SQLite."""
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar POST /dirs")


@router.delete("/dirs")
def remove_directory(path: str):
    """TODO (Pessoa 1): Remover diretório (verificar se está vazio)."""
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar DELETE /dirs")


@router.get("/dirs")
def list_directory(path: str = "/"):
    """TODO (Pessoa 1): Listar arquivos e subdiretórios dentro de `path`."""
    raise HTTPException(status_code=501, detail="TODO Pessoa 1: Implementar GET /dirs")
