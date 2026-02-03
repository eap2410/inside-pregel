from langgraph.channels import LastValue,LastValueAfterFinish
from langgraph.pregel import Pregel, NodeBuilder
from langchain_core.runnables import RunnableConfig
from typing import Any

inputs:list = []
def handle(args:dict[str,Any], config: RunnableConfig)->None:
    step = config.get("metadata", {}).get("langgraph_step")
    inputs.append((step, args.get("foo"), args.get("bar")))

node = (NodeBuilder()
    .subscribe_to("foo","bar", read=True)
    .do(handle))

app =  Pregel(
    nodes={"body": node},
    channels={
        "foo": LastValue(str), 
        "bar": LastValueAfterFinish(str),  
    },
    input_channels=["foo", "bar"],
    output_channels=[],
)
app.invoke(input={"foo": "123", "bar": "456",})
assert len(inputs) == 2
assert inputs[0] == (0, "123", None)
assert inputs[1] == (1, "123", "456")
