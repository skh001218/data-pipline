"""Validate source declarations and enforce privacy holds before local projection."""
import yaml

from .validator import assess_safety
from .yaml_loader import _load


def validated_projection_config(raw: bytes) -> dict:
    """Validate the full YAML once without using connection or secret settings."""
    try:
        config = _load(raw)
    except (yaml.YAMLError, UnicodeError, ValueError, RecursionError):
        raise ValueError('source_yaml_invalid') from None
    try:
        report = assess_safety(config)
    except (TypeError, ValueError, RecursionError):
        raise ValueError('source_configuration_invalid') from None
    if not report['configuration_valid'] or report['errors']:
        raise ValueError('source_configuration_invalid')
    return config


def projection_dropped_columns(declaration: dict) -> set[str]:
    # A join normalizer name does not specify the hash contract for derived data.
    rules = declaration.get('pii', {})
    if 'hash' in rules.values():
        raise ValueError('pii_hash_contract_unconfirmed')
    return {column for column, rule in rules.items() if rule == 'drop'}
