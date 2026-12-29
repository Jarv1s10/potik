"""Presentation changes for the generated API reference."""

from griffe import Class as _Class
from griffe import Extension as _Extension
from griffe import Function as _Function

__all__: list[str] = []


class _ReferenceSignatures(_Extension):
    """Display an omitted context as `...`, and leave out the constructors that only potik calls."""

    def on_class_members(self, *, cls: _Class, **_: object) -> None:
        if cls.name in ("Producer", "ReplyListener", "PendingReply"):
            cls.del_member("__init__")

    def on_function_instance(self, *, func: _Function, **_: object) -> None:
        if func.path == "potik.build.build_runtime" and str(func.parameters["context"].default) == "NO_CONTEXT":
            func.parameters["context"].default = "..."
