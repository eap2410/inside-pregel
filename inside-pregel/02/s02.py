from langgraph.channels import LastValue,AnyValue
from langgraph.pregel import Pregel, NodeBuilder
import time
from typing import Any
from functools import partial

changes: list[Any] = []
class ExtendedAnyValue(AnyValue):
    def update(self, values: list[Any]) -> bool:
        global changes
        changes = values
        return super().update(values)
    
def handle(node_name:str, args:dict[str,Any])->str:
    if node_name != "foo":
        time.sleep(1)  # Simulate some processing delay
    return node_name

def build(node_name:str)->NodeBuilder:
    return (NodeBuilder()
            .subscribe_to("start")
            .do(partial(handle, node_name))
            .write_to("output"))

app = Pregel(
    nodes={name: build(name) for name in ["foo","bar", "baz"]},
    channels={
        "start": LastValue(None),
        "output": ExtendedAnyValue(str),
    },
    input_channels=["start"],
    output_channels=["output"], 
)

result =  app.invoke(input={"start": None})
print("collected changes:", changes)
print("channel value:", result["output"])