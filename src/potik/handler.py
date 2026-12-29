"""Typed handlers, whose parameters take parts of the input record and whose results are output records.

Each parameter takes one part of the record, independently of the others:

- `Annotated[T, Key()]` takes the key.
- `Annotated[T, Header(name)]` takes a header's last value.
- `Annotated[T, Context()]` takes the run's context.
- `Annotated[T, Depends(dependency)]` takes what a dependency returns, e.g. a database transaction for the record.
- A parameter annotated `ConsumerRecord` takes the record itself.
- The one parameter left, if any, takes the value.

A handler takes its topic's keys and values as the `Topic`'s types, or as raw `bytes`. A plain topic name is a topic of `bytes` values and `str` keys.

A handler returns None, a `ProducerRecord`, e.g. made by calling a `Topic`, or a list or tuple of them. Registration checks the parameters against the topic, so a mismatch fails before the run starts.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, TypeAliasType

from typing_extensions import TypeVar

from potik.core.errors import PermanentError, PotikError
from potik.core.types import ProducerRecord
from potik.serde import Decoder


class DecodeError(PotikError, PermanentError):
    """Raised from a handler call when a parameter, of the handler or of a dependency, cannot take its part of the record.

    The part fails to decode, or it is missing or null and the parameter has no default and does not allow None. It is a `PermanentError`, so `retry()` rules do not retry it.

    Attributes:
        parameter: The parameter's name.
    """

    def __init__(self, message: str, *, parameter: str) -> None:
        super().__init__(message)
        self.parameter = parameter


_V = TypeVar("_V", default=Any)

HandlerResult = TypeAliasType(
    "HandlerResult", ProducerRecord[_V] | Sequence[ProducerRecord[_V]] | None, type_params=(_V,)
)
"""What a typed handler returns: None, a `ProducerRecord`, or a list or tuple of them.

potik commits the records with the input record's offset, in one transaction.
"""


@dataclass(frozen=True, slots=True)
class Key:
    """Marks a parameter, `Annotated[T, Key()]`, that takes the record's key.

    `T` is the topic's key type, or `bytes` for the raw key. A null key takes the parameter's default if it has one, else None if `T` allows None, else the call fails with `DecodeError`.
    """


@dataclass(frozen=True, slots=True)
class Header:
    """Marks a parameter, `Annotated[T, Header(name)]`, that takes a header's value.

    If the record has the header more than once, the parameter takes the last value. A missing or null header takes the parameter's default if it has one, else None if `T` allows None, else the call fails with `DecodeError`.

    Args:
        name: The header's name.
        decoder: Decodes the header's value. Defaults to `Text`'s decoder of `T`, and `bytes` takes the value as it is.
    """

    name: str
    decoder: Decoder | None = None


@dataclass(frozen=True, slots=True)
class Context:
    """Marks a parameter, `Annotated[T, Context()]`, that takes the run's context.

    The context is the object passed as `potik.build_runtime(context=...)`, e.g. a dataclass of the service's clients. potik does not check it against `T`. `potik.build_runtime()` raises `RegistrationError` if a handler or one of its dependencies takes it and no context is given.
    """


@dataclass(frozen=True, slots=True)
class Depends:
    """Marks a parameter, `Annotated[T, Depends(dependency)]`, that takes what `dependency` returns.

    A dependency is a function, sync or async, a class, or a callable object, which must be hashable. Its parameters take parts of the record, the run's context, or other dependencies, as a handler's parameters do, and registration checks them against the topic in the same way. A call decodes each part of the record once, e.g. the value, for every parameter that takes it with the same decoder, so they all get the same object. Each one still takes its own default for a null part. A sync dependency runs on the event loop, so it must not block. potik does not check what a dependency returns against `T`.

    A dependency that yields, sync or async, gives the parameter the value that it yields, and runs the rest of its body after the handler returns or raises, e.g. to commit or roll back a transaction. Do not decorate it with `@contextmanager` or `@asynccontextmanager`: registration rejects such a function, because potik enters dependencies that yield itself.

    Each handler call resolves the handler's dependencies anew, in the call's task, one at a time, in parameter order, and each one after its own dependencies. A dependency runs once per call, even if several parameters take it, in the handler and in its dependencies, or take dependencies equal to it, e.g. the same bound method. A retry of the call by an exception rule resolves them again.

    After the call, potik resumes the dependencies that yield, last entered first. Each one resumes even if one resumed before it failed:

    - If the handler, or a dependency, raised, `yield` raises that exception in the dependency. A dependency cannot suppress it: potik raises it even if the dependency catches it, so exception rules still handle it. The one exception is a cancellation by the dependency's own cancel scope around `yield`: with `anyio.move_on_after()`, a call that runs out of time returns no outputs, so its record commits, unless the call raised another exception, which it then raises. With `anyio.fail_after()`, it raises `TimeoutError`. The scope also covers the code after `yield` of the dependencies that potik entered after it. A dependency that swallows an outer cancellation, e.g. a revocation's, suppresses nothing: the call still raises it.
    - If a dependency raises after `yield`, the call fails with that exception. Exception rules then handle it as a handler failure, and the handler's outputs are not committed.
    - If a revocation or shutdown cancels the call, the code after `yield` runs in the cancelled scope, where each await raises the cancellation again. Shield the awaits that must finish, with a timeout, e.g. `with anyio.move_on_after(5, shield=True):`.

    The code after `yield` runs before the transaction commits the handler's outputs. So a write that it commits, e.g. to a database, happens at least once, not exactly once.

    Args:
        dependency: The function or class to call.

    Raises:
        TypeError: If `dependency` is not callable.

    Example:
        ```python
        async def transaction(services: Annotated[Services, Context()]) -> AsyncIterator[Transaction]:
            tx = await services.db.begin()
            try:
                yield tx
            except BaseException:
                with anyio.move_on_after(5, shield=True):
                    await tx.rollback()
                raise
            await tx.commit()


        @router.handler(orders)
        async def save(order: Order, tx: Annotated[Transaction, Depends(transaction)]) -> None:
            await tx.execute("INSERT INTO orders VALUES ($1)", order.sku)
        ```
    """

    dependency: Callable[..., object]

    def __post_init__(self) -> None:
        if not callable(self.dependency):
            raise TypeError(f"a dependency must be callable, got {type(self.dependency).__name__}")
