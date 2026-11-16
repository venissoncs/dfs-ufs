from enum import Enum
from typing import Dict, List, Optional
from pydantic import BaseModel, Field


class FileState(str, Enum):
    WRITING = "EM_ESCRITA"
    HEALTHY = "INTEGRO"
    UNDER_REPLICATED = "SUB_REPLICADO"
    RECOVERING = "EM_RECUPERACAO"


class NodeState(str, Enum):
    ALIVE = "VIVO"
    SUSPECT = "SUSPEITO"
    DEAD = "MORTO"
    DRAINING = "ESVAZIANDO"


# --- Schemas de Metadados e Arquivos (Pessoa 1) ---

class ChunkSpec(BaseModel):
    index: int
    chunk_id: str
    size: int
    hash: str  # SHA-256 dos bytes enviados aos nós (cifrados se RF9 ativo)


class AllocateFileRequest(BaseModel):
    path: str
    size: int
    file_hash: str  # SHA-256 do arquivo original completo
    encrypted: bool = False
    replication_factor: Optional[int] = None
    chunks: List[ChunkSpec]


class ReplicaTarget(BaseModel):
    node_id: str
    host_id: str
    url: str
    disk_id: str


class AllocateFileResponse(BaseModel):
    file_id: str
    state: FileState
    write_quorum_w: int
    allocations: Dict[str, List[ReplicaTarget]]  # chunk_id -> lista de destinos


class ConfirmChunkRequest(BaseModel):
    chunk_id: str
    node_id: str
    disk_id: str
    hash: str


class DirectoryRequest(BaseModel):
    path: str


class RenameRequest(BaseModel):
    old_path: str
    new_path: str


# --- Schemas de Cluster, Descoberta e Falhas (Pessoa 2) ---

class DiskStatus(BaseModel):
    disk_id: str
    path: Optional[str] = None
    total_bytes: int
    used_bytes: int

    @property
    def free_bytes(self) -> int:
        return max(0, self.total_bytes - self.used_bytes)

    @property
    def usage_percent(self) -> float:
        if self.total_bytes <= 0:
            return 100.0
        return (self.used_bytes / self.total_bytes) * 100.0


class NodeRegisterRequest(BaseModel):
    node_id: str
    host_id: str
    url: str
    disks: List[DiskStatus]
    existing_chunks: List[str] = Field(default_factory=list)


class HeartbeatRequest(BaseModel):
    node_id: str
    disks: List[DiskStatus]


class CorruptionReportRequest(BaseModel):
    chunk_id: str
    node_id: str
    disk_id: str
    detected_by: str  # "client_read", "node_read" ou "scrubbing"


# --- Schemas de Storage Node (Pessoa 3) ---

class ReplicateChunkCommand(BaseModel):
    source_disk_id: str
    target_node_id: str
    target_node_url: str
    target_disk_id: str
    expected_hash: str
