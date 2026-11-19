from enum import Enum
from typing import Dict, List, Optional
from pydantic import BaseModel, Field, model_validator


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
    index: int = Field(ge=0)
    chunk_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,128}$")
    size: int = Field(ge=0)
    hash: str  # SHA-256 dos bytes enviados aos nós (cifrados se RF9 ativo)


class AllocateFileRequest(BaseModel):
    path: str
    size: int = Field(ge=0)
    file_hash: str  # SHA-256 do arquivo original completo
    encrypted: bool = False
    replication_factor: Optional[int] = Field(default=None, ge=1)
    chunks: List[ChunkSpec] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_chunks(self):
        if sorted(c.index for c in self.chunks) != list(range(len(self.chunks))):
            raise ValueError("Índices dos blocos devem ser únicos e contíguos, a partir de zero.")
        if len({c.chunk_id for c in self.chunks}) != len(self.chunks):
            raise ValueError("Identificadores dos blocos devem ser únicos.")
        return self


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


class ExistingReplica(BaseModel):
    chunk_id: str
    disk_id: str
    hash: str


class NodeRegisterRequest(BaseModel):
    public_url: Optional[str] = None
    node_id: str
    host_id: str
    url: str
    disks: List[DiskStatus]
    existing_chunks: List[str] = Field(default_factory=list)
    existing_replicas: Optional[List[ExistingReplica]] = None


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
