from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.errors import InvalidUpdateError

def build(node_name:str)->NodeBuilder:
    return (NodeBuilder()
            .subscribe_to("start")
            .do(lambda _:node_name)
            .write_to("output"))

app = Pregel(
    nodes={name: build(name) for name in ["foo", "bar", "baz"]},
    channels={
        "start": LastValue(None),
        "output": LastValue(str),
    },
    input_channels=["start"],
    output_channels=["output"],
)

try:
    app.invoke(input={"start": None})
    assert False, "Expected InvalidUpdateError"
except Exception as e:
    assert isinstance(e, InvalidUpdateError)