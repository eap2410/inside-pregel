from langgraph.channels import LastValue
from langgraph.types import RetryPolicy
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.pregel._read import PregelNode
from typing import Any

def get_handler():
    times = 0
    def handle(args: dict[str, Any]) -> str:
        nonlocal times
        times += 1
        if times < 3:
            raise Exception("manually thrown error.")
        return "Success"
    return handle

def build_node(max_attempts: int) -> PregelNode:
    node = (
        NodeBuilder().subscribe_to("start").do(get_handler()).write_to("output")
    ).build()
    node.retry_policy = [RetryPolicy(max_attempts=max_attempts)]
    return node

def build_pregel(max_attempts: int) -> Pregel:
    return Pregel(
        nodes={"body": build_node(max_attempts)},
        channels={
            "start": LastValue(None),
            "output": LastValue(str),
        },
        input_channels=["start"],
        output_channels=["output"],
    )

app = build_pregel(max_attempts=2)
try:
    app.invoke(input={"start": None})
    assert False, "Expected an exception but none was raised."
except Exception as e:
    assert str(e) == "manually thrown error."

app = build_pregel(max_attempts=3)
result = app.invoke(input={"start": None})
assert result["output"] == "Success"