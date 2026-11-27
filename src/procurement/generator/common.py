"""Small helpers shared by the generator modules."""

import random
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from procurement.generator.config import Span

CENT = Decimal("0.01")

# Names are built from invented syllables, so no real company names enter the data.
# fmt: off
_SYLLABLES = [
    "al", "bor", "cen", "dra", "el", "fi", "gro", "hal", "ix", "jun", "kor", "lum",
    "mar", "nov", "or", "pra", "quo", "ril", "sol", "tev", "ul", "vex", "wyn", "zor",
]
# fmt: on


def rng_for(seed: int, *parts: object) -> random.Random:
    """Independent random stream per purpose, so adding draws in one place does not shift others.

    Seeding with a string is stable across processes (unlike hash()).
    """
    return random.Random(":".join(str(p) for p in (seed, *parts)))


def word(rng: random.Random) -> str:
    return "".join(rng.choice(_SYLLABLES) for _ in range(rng.randint(2, 3))).capitalize()


def draw(rng: random.Random, span: Span) -> int:
    return rng.randint(span.low, span.high)


def weighted(rng: random.Random, weights: dict[str, float]) -> str:
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def other_than(rng: random.Random, options: Sequence, current: object) -> object:
    return rng.choice([o for o in options if o != current])


def money(value: float | Decimal) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def random_money(rng: random.Random, low: float, high: float) -> Decimal:
    return Decimal(rng.randint(int(low * 100), int(high * 100))) / 100


def random_date(rng: random.Random, first: date, last: date) -> date:
    return first + timedelta(days=rng.randint(0, (last - first).days))


def time_on(rng: random.Random, day: date) -> datetime:
    """A working-hours timestamp on the given day (before the 23:00 file drop)."""
    return datetime(day.year, day.month, day.day, 6) + timedelta(seconds=rng.randrange(16 * 3600))
