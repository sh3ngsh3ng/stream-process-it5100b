import stream
from dataclasses import dataclass as _dataclass
from typing import Literal
import reactivex as _rx
from reactivex import timer as _timer, Observable as _Observable
from reactivex.operators import map as _map, take as _take, do_action as _do_action


###############################################################################
#
# Utilities for Questions 2 and 4
#
###############################################################################

Celsius = Literal["C"]
Fahrenheit = Literal["F"]


class Temperature:
    """
    A temperature value.
    """

    def __init__(self, amount: float, units: Celsius | Fahrenheit):
        """
        Creates a new temperature object. Recommend using `Temperature.celsius`
        of `Temperature.fahrenheit` instead of this method directly.
        """
        self.amount = amount
        self.units = units

    @staticmethod
    def celsius(amt: float) -> "Temperature":
        """
        Creates some temperature in Celsius
        """
        return Temperature(amt, "C")

    @staticmethod
    def fahrenheit(amt: float) -> "Temperature":
        """
        Creates some temperature in Fahrenheit
        """
        return Temperature(amt, "F")

    def as_fahrenheit(self) -> "Temperature":
        """
        Produces the equivalent of this temperature in degrees Fahrenheit.
        """
        if self.units == "F":
            return self
        return Temperature.fahrenheit(self.amount * 9 / 5 + 32)

    def as_celsius(self) -> "Temperature":
        """
        Produces the equivalent of this temperature in degrees Celsius.
        """
        if self.units == "C":
            return self
        return Temperature.celsius((self.amount - 32) * 5 / 9)

    def __str__(self):
        return f"{self.amount:.2f}{self.units}"

    def __eq__(self, other):
        return (
            isinstance(other, Temperature)
            and self.amount == other.amount
            and self.units == other.units
        )

    def __hash__(self):
        return hash(f"{self.amount}{self.units}")

    def __repr__(self):
        return f"Temperature({self.amount}, {self.units})"


sample_temperatures = map(Temperature.celsius, [1, 2, 3, 4, 5])


###############################################################################
#
# Utilities for Question 3
#
###############################################################################
sample_orders = stream.of(
    [
        ("bread", 5),
        ("eggs", 3),
        ("bread", -2),
        ("eggs", -2),
        ("eggs", -3),
        ("bread", 1),
        ("bread", -5),
    ]
)


###############################################################################
#
# Utilities for Question 4
#
###############################################################################
SensorId = str
sample_sensor_readings = {
    "abc": _rx.defer(
        lambda _: _timer(1, 0.6).pipe(
            _map(lambda x: x + 1), _map(Temperature.celsius), _take(5)
        )
    ),
    "bcd": _rx.defer(
        lambda _: _timer(0.5, 1).pipe(
            _map(lambda x: x + 10), _map(Temperature.celsius), _take(3)
        )
    ),
}

###############################################################################
#
# Utilities for Question 5
#
###############################################################################


class Food:
    def __init__(self, name: str, delay: float = 1):
        self._name = name
        self._is_prepared = False
        self._delay = delay

    def prepare(self) -> "_Observable[Food]":
        return _timer(self._delay).pipe(_map(lambda _: self._as_prepared()))

    def _as_prepared(self) -> "Food":
        res = Food(self._name)
        res._is_prepared = True
        return res

    def __str__(self):
        return f'{self._name}{" (prepared)" if self._is_prepared else ""}'

    def __repr__(self):
        return str(self)


class Order:
    def __init__(self, order_id: str, food_items: list[Food]):
        self.order_id = order_id
        self.food_items = food_items
        self._is_complete = False

    def complete(self, food_items: list[Food]) -> "Order":
        if len(food_items) != len(self.food_items):
            raise ValueError(
                f"provided food items does not match requirements of this order\nrequired: {self.food_items}\nprovided: {food_items}"
            )
        for i in range(len(food_items)):
            req = self.food_items[i]
            prov = food_items[i]
            if req._name != prov._name:
                raise ValueError(
                    f"this order requires {req._name} but {prov._name} was provided"
                )
            if not prov._is_prepared:
                raise ValueError(f"{prov} is not prepared!")
        res = Order(self.order_id, food_items)
        res._is_complete = True
        return res

    def __str__(self):
        return f'order #{self.order_id}: {self.food_items}{" (completed)" if self._is_complete else ""}'

    def __repr__(self):
        return str(self)


_orders_list = [
    Order(
        "0001",
        [Food("Watermelon", 3), Food("Ice", 0.1), Food("Water", 2), Food("Syrup", 1)],
    ),
    Order("0002", [Food("Chicken", 0.6), Food("Spice", 0.3)]),
    Order(
        "0003a",
        [
            Food("Potatoes"),
            Food("Eggs"),
            Food("Pancakes"),
            Food("Coffee"),
            Food("Tea"),
            Food("Toast"),
        ],
    ),
]
sample_food_orders = _rx.defer(
    lambda _: _timer(1, 0.5).pipe(
        _map(lambda x: _orders_list[x]),
        _take(len(_orders_list)),
        _do_action(on_next=lambda x: print(f"received: {x}")),
    )
)

###############################################################################
#
# Utilities for Question 6
#
###############################################################################


@_dataclass
class Transaction:
    transaction_id: str
    user_id: str
    amount: float


_transactions = [
    Transaction("10", "bob", 0.1),
    Transaction("aa", "alice", 500),
    Transaction("3f", "alice", 300),
    Transaction("09_test_fraud", "bob", 500),
    Transaction("22", "bob", 0.1),
    Transaction("4g", "bob", 0.2),
    Transaction("4v", "alice", 500),
    Transaction("zz", "bob", 500),
    Transaction("f123", "alice", 0.1),
    Transaction("00_not_fraud", "alice", 499),
]

sample_transactions = _rx.defer(
    lambda _: _timer(1, 1).pipe(
        _map(lambda x: _transactions[x]), _take(len(_transactions))
    )
)
