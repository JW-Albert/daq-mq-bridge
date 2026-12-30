"""Sample sources."""

from ..config import SimulatedConfig, SourceConfig
from .base import Source, SourceError
from .simulated import SimulatedSource

__all__ = ["Source", "SourceError", "create_source"]


def create_source(config: SourceConfig) -> Source:
    if isinstance(config.settings, SimulatedConfig):
        return SimulatedSource(config.sample_rate, config.samples_per_block, config.settings)
    from .ni import NiSource

    return NiSource(config.sample_rate, config.samples_per_block, config.settings)
