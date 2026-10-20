from __future__ import annotations

from dataclasses import fields, is_dataclass
from typing import ClassVar

from algo_trading.signals import Signal


class FitSignal:
    """A model feature concept that can produce the concrete Signal to sample."""

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        """Return the stable family key for this fit signal."""
        raise NotImplementedError

    @property
    def zero_centered(self) -> bool:
        """Return whether the signal should be interpreted as centered around zero."""
        return not self.price_centered

    @property
    def parameters(self) -> dict[str, object]:
        """Return the constructor parameters that define this fit signal."""
        if not is_dataclass(self):
            return {}
        return {field.name: getattr(self, field.name) for field in fields(self)}

    def get_signal(self) -> Signal:
        """Build the concrete Signal object used by signal sampling and simulation specs."""
        raise NotImplementedError
