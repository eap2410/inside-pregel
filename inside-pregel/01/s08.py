from langgraph.channels import LastValue,BinaryOperatorAggregate
from langgraph.pregel import Pregel, NodeBuilder
import operator
from typing import Any

foo = (NodeBuilder()
    .subscribe_to("foo",read=False)
    .write_to(output=["foo"], baz=None))
bar = (NodeBuilder()
    .subscribe_to("bar",read=False)
    .write_to(output=["bar"], qux=None))
baz = (NodeBuilder()
       .subscribe_to("baz",read=False)
       .write_to(output=["baz"], qux=None))

def handle(args:dict[str,Any]):
    output:list[str] = args["output"]
    if "bar" in output and "baz" in output:
        return ["qux"]
    return []

qux = (NodeBuilder()
       .subscribe_to("qux",read=False)
       .read_from("output")
       .do(handle)
       .write_to("output"))

app = Pregel(
    nodes={
        "foo":foo,
        "bar":bar,
        "baz":baz,
        "qux":qux
    },
    channels={
        "foo": LastValue(None),
        "bar": LastValue(None),
        "baz": LastValue(None),
        "qux": LastValue(None),
        "output": BinaryOperatorAggregate(list, operator=operator.add)
    },
    input_channels=["foo","bar"],
    output_channels=["output"]
)

result = app.invoke({"foo": None, "bar": None})
sequences:list[list[str]] = [
    ["foo","baz","bar","qux"],
    ["bar","foo","baz","qux"],
    ["foo","baz","bar","qux"]]
assert result["output"] in sequences
