from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.pregel._read import PregelNode

def build_node(node_name:str)->PregelNode:
    node = (NodeBuilder()
        .do(lambda args:args)
        .write_to(node_name)).build()   
    node.triggers = ["input"]
    node.channels = "input" if node_name == "foo" else ["input"]
    return node

app = Pregel(
    nodes= {name: build_node(name) for name in ["foo","bar"]},
    channels= {
        "input": LastValue(str),
        "foo": LastValue(object),
        "bar": LastValue(object),
    },
    input_channels=["input"],
    output_channels=["foo", "bar"])

result = app.invoke(input={"input":"foobar"})
assert result["foo"] == {'input': 'foobar'}
assert result["bar"] == {'input': 'foobar'}