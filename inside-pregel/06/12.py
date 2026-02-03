from langgraph.checkpoint.memory import InMemorySaver
import time
from langchain_core.runnables import RunnableConfig
from typing import Any, Sequence

class ExtendedInMemorySaver(InMemorySaver):       
    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        time.sleep(1)  # Simulate some delay
        print(f"put_writes called with writes: {writes}")
    

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue, BinaryOperatorAggregate
import operator,time
from functools import partial
from langchain_core.runnables import RunnableConfig
from langgraph.types import interrupt

def handle(node: str, arg: dict):
    print(f"node '{node}' is called.")
    if node == "bar1":
        interrupt("manual interrupt")
    return [node]


foo1 = (NodeBuilder()
        .subscribe_to("foo",read = False)
        .do(partial(handle, "foo1"))
        .write_to("bar1")
)
foo2 = (NodeBuilder()
        .subscribe_to("foo",read = False)
        .do(partial(handle, "foo2"))
        .write_to("bar2")
)
bar1 = (NodeBuilder()
        .subscribe_to("bar1",read = False)
        .do(partial(handle, "bar1"))
        .write_to("output")
)
bar2 = (NodeBuilder()
        .subscribe_to("bar2",read = False)
        .do(partial(handle, "bar2"))
        .write_to("output")
)
app = Pregel(
    nodes={"foo1": foo1, "foo2": foo2, "bar1": bar1, "bar2": bar2},
    channels={
        "foo": LastValue(str),
        "bar1": LastValue(str),
        "bar2": LastValue(str),
        "output": BinaryOperatorAggregate(list, operator.add),
    },  
    input_channels=["foo"],
    output_channels=["output"],
    checkpointer=ExtendedInMemorySaver(),
)

config = {"configurable": {"thread_id": "123"}}
app.invoke(input={"foo": "start"}, config=config, durability="sync")