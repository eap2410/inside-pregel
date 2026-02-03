from langgraph.channels import LastValue,BinaryOperatorAggregate
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.types import Overwrite

foo = (NodeBuilder()
    .subscribe_to("foo", read=False)
    .write_to(output = ["foo"], bar=None))
bar = (NodeBuilder()
    .subscribe_to("bar", read=False)
    .do(lambda _: Overwrite(value=["bar"]))
    .write_to("output"))

app = Pregel(
    nodes={"foo": foo, "bar": bar},
    channels={
        "foo": LastValue(None),
        "bar": LastValue(None),
        "output": BinaryOperatorAggregate(list, lambda a,b: a + b),
    },
    input_channels=["foo"],
    output_channels=["output"],
)

result = app.invoke(input={"foo": None}, interrupt_after= "foo")
assert result == {"output": ["foo"]}

result = app.invoke(input={"foo": None})
assert result == {"output": ["bar"]}

    
    
