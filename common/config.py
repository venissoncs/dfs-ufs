import os
from pathlib import Path
from typing import Any, Dict
import yaml

# Sobrescritas em memória alteráveis em tempo real pelo Dashboard Web
RUNTIME_OVERRIDES: Dict[str, Any] = {}


def set_runtime_override(encryption_enabled: bool, placement_policy: str) -> None:
    RUNTIME_OVERRIDES["encryption_enabled"] = bool(encryption_enabled)
    RUNTIME_OVERRIDES["placement_policy"] = str(placement_policy)


def load_config() -> Dict[str, Any]:
    """Carrega o config.yaml e permite sobrescrever via variáveis de ambiente ou painel web."""
    config_path = os.getenv("DFS_CONFIG_PATH", str(Path(__file__).resolve().parent.parent / "config.yaml"))
    path = Path(config_path)
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
    else:
        cfg = {}

    # Sobrescritas opcionais por variáveis de ambiente
    if "DFS_REPLICATION_FACTOR" in os.environ:
        cfg["replication_factor"] = int(os.environ["DFS_REPLICATION_FACTOR"])
    if "DFS_WRITE_QUORUM" in os.environ:
        cfg["write_quorum"] = int(os.environ["DFS_WRITE_QUORUM"])
    if "DFS_ENCRYPTION_ENABLED" in os.environ:
        cfg.setdefault("encryption", {})["enabled"] = (
            os.environ["DFS_ENCRYPTION_ENABLED"].lower() in ("1", "true", "yes")
        )

    # Sobrescritas em tempo real do Dashboard
    if "encryption_enabled" in RUNTIME_OVERRIDES:
        cfg.setdefault("encryption", {})["enabled"] = RUNTIME_OVERRIDES["encryption_enabled"]
    if "placement_policy" in RUNTIME_OVERRIDES:
        cfg.setdefault("storage", {})["placement_policy"] = RUNTIME_OVERRIDES["placement_policy"]

    return cfg
