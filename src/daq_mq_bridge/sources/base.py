"""Interface shared by all sample sources."""

from abc import ABC, abstractmethod
from types import TracebackType
from typing import Self

from ..model import Samples


class SourceError(RuntimeError):
    """The source could not start or lost samples."""


class Source(ABC):
    channels: tuple[str, ...]
    units: tuple[str, ...]
    sample_rate: float  # actual rate; hardware may change it in start()

    @abstractmethod
    def start(self) -> None:
        """Acquire resources and begin sampling. May be called again after stop()."""

    @abstractmethod
    def read(self) -> Samples | None:
        """Block until a (samples, channels) array is ready. None means end of data."""

    @abstractmethod
    def stop(self) -> None:
        """Release resources. Safe to call more than once."""

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.stop()
