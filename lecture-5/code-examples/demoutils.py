from typing import Literal
from random import uniform
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

Celsius = Literal['C']
Fahrenheit = Literal['F']

class Temperature:
    def __init__(self, amount: float, units: Celsius | Fahrenheit):
        self.amount = amount
        self.units = units
    @staticmethod
    def celsius(amt: float) -> 'Temperature':
        return Temperature(amt, 'C')
    @staticmethod
    def fahrenheit(amt: float) -> 'Temperature':
        return Temperature(amt, 'F')
    def as_fahrenheit(self) -> 'Temperature':
        if self.units == 'F': return self
        return Temperature.fahrenheit(self.amount * 9 / 5 + 32)
    def as_celsius(self) -> 'Temperature':
        if self.units == 'C': return self
        return Temperature.celsius((self.amount - 32) * 5 / 9)
    def __str__(self):
        return f'{self.amount:.2f}°{self.units}'
    def __eq__(self, other):
        return isinstance(other, Temperature) and self.amount == other.amount and self.units == other.units
    def __hash__(self):
        return hash(f'{self.amount}{self.units}')
    def __repr__(self):
        return f'Temperature({self.amount}, {self.units})'
    def serialize(self) -> bytes:
        amt = int(round(self.as_celsius().amount * 100)) + 27315
        return amt.to_bytes((amt.bit_length() + 7) // 8, 'big')
    @staticmethod
    def deserialize(amt: bytes) -> 'Temperature':
        return Temperature.celsius((int.from_bytes(amt, 'big') - 27315) / 100)
    @staticmethod
    def random(min=28, max=32) -> 'Temperature':
        return Temperature.celsius(uniform(min, max))
    
def now() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)

def to_datetime(timestamp: int) -> datetime:
    return datetime.fromtimestamp(timestamp / 1000, tz=ZoneInfo('Asia/Singapore'))

