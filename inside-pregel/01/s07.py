from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from typing import Any
from langgraph.pregel._write import ChannelWriteEntry

def handle(foo:str, bar:str)->dict[str,Any]:
    return{"baz":foo, "qux":bar}

node = (NodeBuilder()
    .subscribe_to("foo", "bar")
    .do(lambda state: handle(**state))
    .write_to(
        ChannelWriteEntry(channel="baz", mapper=lambda s: s["baz"]),
        ChannelWriteEntry(channel="qux", mapper=lambda s: s["qux"]),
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
