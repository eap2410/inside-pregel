from langgraph.channels import LastValue, BinaryOperatorAggregate,NamedBarrierValue
from langgraph.pregel import Pregel, NodeBuilder
import operator     

foo = (NodeBuilder()
    .subscribe_to("foo",read=False)
    .write_to(output=["foo"], baz=None))
bar = (NodeBuilder()
    .subscribe_to("bar",read=False)
    .write_to(output=["bar"], qux="bar"))
baz = (NodeBuilder()
    .subscribe_to("baz",read=False)
    .write_to(output=["baz"], qux="baz"))
qux = (NodeBuilder()
    .subscribe_to("qux",read=False)
    .write_to(output=["qux"]))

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
        "qux": NamedBarrierValue(str, names={"bar","baz"}),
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
