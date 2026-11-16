import json
import sys
from datetime import datetime, timezone
from typing import Any, Optional


def log_event(
    component: str,
    event: str,
    target_id: Optional[str] = None,
    level: str = "INFO",
    **details: Any,
) -> None:
    """
    RF12 - Registro de eventos estruturados (JSON).
    Gera data/hora ISO-8601, componente, evento e identificador do arquivo/bloco/nó.
    """
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "component": component,
        "event": event,
        "target_id": target_id,
        **details,
    }
    print(json.dumps(record, ensure_ascii=False), file=sys.stdout, flush=True)
