"""spotplate - diffraction hit plate storage and one-shot handoff.

Public API:
    spotplate.open(directory, on_half=None) -> Plate
    spotplate.meet(slip, socket) -> int   # total application bytes exchanged
"""

from ._core import Plate, Slip, open_plate as open
from ._protocol import meet

__all__ = ["open", "meet", "Plate", "Slip"]
