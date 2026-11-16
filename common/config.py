import os
from pathlib import Path
from typing import Any, Dict
import yaml


def load_config() -> Dict[str, Any]:
    """Carrega o config.yaml e permite sobrescrever via variáveis de ambiente."""
    config_path = os.getenv("DFS_CONFIG_PATH", "config.yaml")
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

    return cfg
