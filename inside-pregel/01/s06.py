from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from typing import Any
from langgraph.pregel._write import ChannelWriteEntry

def handle(state:dict[str,any])->dict[str,Any]:
    foo: str = state["foo"]
    bar: str = state["bar"]
    return{"baz":foo, "qux":bar}

node = (NodeBuilder()
    .subscribe_to("foo", "bar")
    .do(handle)
    .write_to(
        ChannelWriteEntry(channel="baz", mapper=lambda r: r["baz"]),
        ChannelWriteEntry(channel="qux", mapper=lambda r: r["qux"]),
))


app = Pregel(
    nodes={"body": node},
    channels={
        "foo": LastValue(str), 
        "bar": LastValue(str), 
        "baz": LastValue(str), 
        "qux": LastValue(str)},
        input_channels=["foo", "bar"],
        output_channels=["baz", "qux"],
)

result = app.invoke(input={"foo": "abc", "bar": "xyz"})
assert result == {"baz": "abc", "qux": "xyz"}
