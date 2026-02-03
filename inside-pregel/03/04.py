from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.pregel._read import PregelNode
from typing import Tuple

node: PregelNode = (NodeBuilder()
    .subscribe_to("foo","bar")
    .do(lambda args:args)
    .write_to("output")).build()    
node.mapper = lambda args:tuple(args.values())

app = Pregel(
    nodes={"body": node},
    channels={
        "foo": LastValue(str),
        "bar": LastValue(str),
        "output": LastValue(Tuple[str,str]),
    },
    input_channels=["foo","bar"],
    output_channels=["output"],
)
result = app.invoke(input={"foo":"hello", "bar":"world"})
assert result["output"] == ("hello","world")