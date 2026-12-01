import enum, hashlib, json
from dataclasses import dataclass

def canonical_json(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")

def content_sha256(obj) -> str:
    return hashlib.sha256(canonical_json(obj)).hexdigest()

class Outcome(str, enum.Enum):
    ACKED = "acked"; TIMEOUT = "timeout"; NOT_CONNECTED = "not_connected"
    REFUSED = "refused"; ERROR = "error"

@dataclass(frozen=True)
class PublishResult:
    outcome: Outcome
    sample_id: str | None
    mid: int | None = None
    detail: str = ""
