from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.pregel._read import PregelNode

def build_node(node_name:str)->PregelNode:
    channel_in = f"{node_name}_in"
    channel_out = f"{node_name}_out"
    node = (NodeBuilder()
        .do(lambda args:args)
        .write_to(channel_out)).build()
   
    node.triggers = [channel_in]
    node.channels = channel_in if node_name == "foo" else [channel_in]
    return node

app = Pregel(
    nodes= {name: build_node(name) for name in ["foo","bar"]},
    channels= {
        "foo_in": LastValue(str),
        "bar_in": LastValue(str),
        "foo_out": LastValue(object),
        "bar_out": LastValue(object),
    },
    input_channels=["foo_in", "bar_in"],
    output_channels=["foo_out", "bar_out"])

result = app.invoke(input={"foo_in":"foobar", "bar_in":"foobar"})
assert result["foo_out"] == "foobar"
assert result["bar_out"] == {'bar_in': 'foobar'}
