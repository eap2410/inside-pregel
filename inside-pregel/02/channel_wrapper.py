from langgraph.channels.base import BaseChannel, Checkpoint, Value, Update
from typing import Any, Sequence, TypeVar, Self

class ChannelWrapper(BaseChannel):
    def __init__(self, inner:BaseChannel, name:str) -> None:
        self.inner = inner
        self.name = name

    @property
    def ValueType(self) -> Any:
        return self.inner.ValueType

    @property
    def UpdateType(self) -> Any:
        return self.inner.UpdateType
    
    def copy(self) -> Self:
        return self

    def checkpoint(self) -> Checkpoint | Any:
        print(f"[{self.name}]checkpoint called")
        return self.get()

   
    def from_checkpoint(self, checkpoint: Checkpoint | Any) -> Self:
        print(f"[{self.name}]from_checkpoint called.")
        self.update([checkpoint])
        return self
    
    def get(self) -> Value:
        print(f"[{self.name}]get called.")
        return self.inner.get()

    def is_available(self) -> bool:
        print(f"[{self.name}]is_available called.")
        return self.inner.is_available()

    def update(self, values: Sequence[Update]) -> bool:
        print(f"[{self.name}]update called")
        return self.inner.update(values)

    def consume(self) -> bool:
        print(f"[{self.name}]consume called")
        return self.inner.consume()

    def finish(self) -> bool:
        print(f"[{self.name}]finish called")
        return self.inner.finish()
