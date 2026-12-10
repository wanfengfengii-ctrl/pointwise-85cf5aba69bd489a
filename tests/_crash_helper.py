"""Helper used by test_compact: pauses compact at on_half, then hard-exits."""

import os
import sys

sys.path.insert(0, os.getcwd())
import spotplate  # noqa: E402


def main() -> None:
    directory = sys.argv[1]
    n_extra = int(sys.argv[2])
    plate = spotplate.open(directory, on_half=lambda: os._exit(9))
    for p in range(0, 2000, 2):
        plate.hit(p)
    for p in range(10000, 10000 + n_extra):
        plate.hit(p)
    plate.compact()   # callback hard-exits before the back half is written
    plate.close()


if __name__ == "__main__":
    main()
