from langgraph.channels import LastValue,EphemeralValue
from langgraph.pregel import Pregel, NodeBuilder
from langchain_core.runnables import RunnableConfig
from typing import Any

inputs:list = []
def handle(args:dict[str,Any], config: RunnableConfig)->None:
    step = config.get("metadata", {}).get("langgraph_step")
    inputs.append((step, args.get("foo"), args.get("bar")))

node1 = (NodeBuilder()
    .subscribe_to("node1", read=False)
    .read_from("foo", "bar")
    .do(handle)
    .write_to(node2= None))

node2 = (NodeBuilder()
    .subscribe_to("node2", read=False)
    .read_from("foo", "bar")
    .do(handle))

app =  Pregel(
    nodes={"node1": node1, "node2": node2},
    channels={
        "foo": LastValue(str), 
        "bar": EphemeralValue(str),  
        "node1": LastValue(None),
        "node2": LastValue(None),
    },
    input_channels=["node1","foo", "bar"],
    output_channels=[],
)

app.invoke(input={"node1": None,"foo": "123", "bar": "456",})
assert len(inputs) == 2
assert inputs[0] == (0, "123", "456")
assert inputs[1] == (1, "123", None)


