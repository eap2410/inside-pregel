from langgraph.channels import LastValue,LastValueAfterFinish
from langgraph.pregel import Pregel, NodeBuilder

node = (NodeBuilder()
        .subscribe_only("input")
        .do(lambda args:args)
        .write_to("output"))
app =  Pregel(
    nodes={"body": node},
    channels={
       "input": LastValueAfterFinish(str), 
       "output": LastValue(str),
    },
    input_channels=["input"],
    output_channels=["output"],
)
result = app.invoke(input={"input": "foobar"})
assert result == None