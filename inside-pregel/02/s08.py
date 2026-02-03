from langgraph.channels import LastValue,BinaryOperatorAggregate
from langgraph.pregel import Pregel, NodeBuilder
from typing import Any

def build_node(node_name:str)->NodeBuilder:
    return (NodeBuilder()
        .subscribe_to("start", read=False)
        .do(lambda _: node_name)
        .write_to("result"))

def append(a:list,b:Any)->list:
    if isinstance(b,list):
        return a + b
    else:
        a.append(b)
        return a

app = Pregel(
    nodes={name: build_node(name) for name in ["foo", "bar", "baz"]},
    channels={
        "start": LastValue(None),
        "result": BinaryOperatorAggregate(list, append),
    },
    input_channels=["start"],
    output_channels=["result"],
)

result = app.invoke(input={"start": None})
assert all(x in result["result"] for x in ["foo", "bar", "baz"])

    
    
