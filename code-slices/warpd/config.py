from __future__ import annotations

from pathlib import Path

import yaml

from .models import AppConfig


def load_config(path: str | Path) -> AppConfig:
    config_path = Path(path).expanduser().resolve()
    raw = yaml.safe_load(config_path.read_text()) or {}
    config = AppConfig.model_validate(raw)
    return _normalize_paths(config, config_path.parent)


def _normalize_paths(config: AppConfig, base_dir: Path) -> AppConfig:
    config.storage.root = str(_resolve_path(base_dir, config.storage.root))
    config.storage.temp_dir = str(_resolve_path(base_dir, config.storage.temp_dir))
    config.storage.state_dir = str(_resolve_path(base_dir, config.storage.state_dir))
    config.storage.log_dir = str(_resolve_path(base_dir, config.storage.log_dir))

    for zone in config.zones.values():
        zone.path = str(_resolve_path(base_dir, zone.path))

    return config


def _resolve_path(base_dir: Path, candidate: str) -> Path:
    path = Path(candidate).expanduser()
    if path.is_absolute():
        return path
    return (base_dir / path).resolve()

