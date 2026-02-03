from langchain_core.runnables import RunnableConfig
from langgraph.pregel import Pregel, NodeBuilder
from typing import Any, Literal
from langgraph.channels import LastValue
from langgraph.runtime import Runtime
from dataclasses import dataclass

@dataclass
class UserInfo:
    id: str
    name: str
    gender: Literal["male", "female"]

def handle(args: dict[str, Any], config: RunnableConfig) -> str:
    runtime: Runtime = config["configurable"]["__pregel_runtime"]
    return runtime.context.__repr__()

node = (NodeBuilder()
    .subscribe_only("start")
    .write_to("output")
    .do(handle))
    
app = Pregel(
    nodes={"body": node},
    channels={"start": LastValue(None), "output": LastValue(str)},
    input_channels=["start"],
    output_channels=["output"],
    context_schema=UserInfo,
)

user = UserInfo(id="123", name="Alice", gender="female")
result = app.invoke(input={"start": None}, context=user)
assert result["output"] == user.__repr__()