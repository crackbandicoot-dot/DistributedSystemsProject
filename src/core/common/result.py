from dataclasses import dataclass


class ResultAnchor[F]:
    def ok(self, *feedback: F) -> "Result[F]":
        return Result(True, feedback)

    def fail(self, *feedback: F) -> "Result[F]":
        return Result(False, feedback)


class DataResultAnchor[T, F]:
    def ok(self, data: T, *feedback: F) -> "DataResult[T, F]":
        return DataResult(True, data, feedback)

    def fail(self, *feedback: F) -> "DataResult[T, F]":
        return DataResult(False, None, feedback)


# Created once at import time, like the C# static readonly field
_RESULT_ANCHOR = ResultAnchor()
_DATA_RESULT_ANCHOR = DataResultAnchor()


@dataclass(frozen=True)
class Result[F]:
    success: bool
    feedback: tuple[F, ...] = ()

    @classmethod
    def anchor(cls) -> ResultAnchor[F]:
        return _RESULT_ANCHOR


@dataclass(frozen=True)
class DataResult[T, F]:
    success: bool
    data: T | None = None
    feedback: tuple[F, ...] = ()

    @classmethod
    def anchor(cls) -> DataResultAnchor[T, F]:
        return _DATA_RESULT_ANCHOR