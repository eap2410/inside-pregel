from langgraph.checkpoint.memory import InMemorySaver
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue, BinaryOperatorAggregate
import operator
from functools import partial
from langchain_core.runnables import RunnableConfig
from typing import Any,Sequence
from langgraph.runtime import Runtime
from langgraph.types import StreamWriter,StreamMode
from collections import defaultdict

def handle(node: str, inputs: dict[str, Any], config: RunnableConfig) -> list[str]:  
    runtime:Runtime = config["configurable"].get("__pregel_runtime")
    writer:StreamWriter = runtime.stream_writer
    writer(f"node '{node}' is called.")
    return [node]

foo = (NodeBuilder()
        .subscribe_to("foo",read = False)
        .do(partial(handle, "foo"))
        .write_to(bar="triggered by foo")
)
bar1 = (NodeBuilder()
        .subscribe_to("bar",read = False)
        .do(partial(handle, "bar1"))
        .write_to("output")
)
bar2 = (NodeBuilder()
        .subscribe_to("bar",read = False)
        .do(partial(handle, "bar2"))
        .write_to("output"))

app = Pregel(
    nodes={"foo": foo, "bar1": bar1, "bar2": bar2},
    channels={
        "foo": LastValue(str),
        "bar": LastValue(str),
        "output": BinaryOperatorAggregate(list, operator.add),
    },  
    input_channels=["foo"],
    output_channels=["output"],
    checkpointer=InMemorySaver(),
)

config={"configurable": {"thread_id": "123"}}
stream_mode: Sequence[StreamMode] = ["values", "updates","checkpoints","tasks","debug","custom"]
result: defaultdict[str, list[str]] = defaultdict(list)
for (mode,chunk) in app.stream(input={"foo": None}, stream_mode= stream_mode, config=config):
   result[mode].append(chunk)

for mode,chunks in result.items():
    index = 1
    for chunk in chunks:
        print(f"{index}.[{mode}] {chunk}")
        index += 1
    print()
