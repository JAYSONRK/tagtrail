"""Load and validate a site configuration file."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import ValidationError

from tagtrail.config.models import SiteConfig


class ConfigError(Exception):
    """The configuration file is missing, unreadable or invalid."""


def load_site_config(path: str | Path) -> SiteConfig:
    """Read a YAML file and return a validated SiteConfig, or raise ConfigError."""
    file = Path(path)
    try:
        text = file.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read config file {file}: {exc}") from exc
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {file}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"{file}: top level must be a mapping")
    try:
        return SiteConfig.model_validate(data)
    except ValidationError as exc:
        lines = [
            f"  {'.'.join(str(part) for part in err['loc']) or '(top level)'}: {err['msg']}"
            for err in exc.errors()
        ]
        raise ConfigError(f"invalid config {file}:\n" + "\n".join(lines)) from exc
