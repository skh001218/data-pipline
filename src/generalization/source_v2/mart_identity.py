"""Identity of a declared mart definition, never a publication version or admission."""
from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
import json


@dataclass(frozen=True)
class MartDefinitionIdentity:
    source_id: str
    mart_name: str
    contract_version: int
    definition_config_sha256: str


def definition_config_sha256(config: dict) -> str:
    # Match the existing v2 evidence fingerprint; the CLI's raw YAML hash is separate.
    raw = json.dumps(config, ensure_ascii=False, sort_keys=True,
                     separators=(",", ":"), allow_nan=False).encode()
    return sha256(raw).hexdigest()


def mart_definition_identities(config: dict) -> dict[str, MartDefinitionIdentity]:
    """Bind unique declared names to a single parsed configuration snapshot."""
    names = Counter(mart["name"] for mart in config.get("marts", []))
    digest = definition_config_sha256(config)
    return {name: MartDefinitionIdentity(config["source_id"], name, config["contract_version"], digest)
            for name, count in names.items() if count == 1}
