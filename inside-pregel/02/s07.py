from langgraph.channels import LastValue,BinaryOperatorAggregate
from langgraph.pregel import Pregel, NodeBuilder
import operator

def build_node(node_name:str)->NodeBuilder:
    return (NodeBuilder()
        .subscribe_to("start", read=False)
        .do(lambda _: [node_name])
        .write_to("result"))

app = Pregel(
    nodes={name: build_node(name) for name in ["foo", "bar", "baz"]},
    channels={
        "start": LastValue(None),
        "result": BinaryOperatorAggregate(list, operator.add),
    },
    input_channels=["start"],
    output_channels=["result"],
)

result = app.invoke(input={"start": None})
assert all(x in result["result"] for x in ["foo", "bar", "baz"])

    
    
