from langgraph.channels import LastValue
from langgraph.pregel import Pregel
from langgraph.pregel._read import PregelNode
from langgraph.pregel._write import ChannelWrite, ChannelWriteEntry, ChannelWriteTupleEntry

entry1 = ChannelWriteEntry(
    channel="foo",
    value= "123"
)
entry2 = ChannelWriteEntry(
    channel="bar",
    value= "456",
    mapper= lambda v: int(v)
)
tuple_entry = ChannelWriteTupleEntry(
    value= {"foo":"123", "bar":"456"},
    mapper= lambda v: [("baz", int(v["foo"]) + int(v["bar"]))]
)
node = PregelNode(
    triggers=["start"],
    channels=[],
    writers=[ChannelWrite(writes=[entry1, entry2, tuple_entry])]
)
app = Pregel(
    nodes={"body": node},
    channels={
        "start": LastValue(None),
        "foo": LastValue(str),
        "bar": LastValue(int),
        "baz": LastValue(int)
    },
    input_channels=["start"],
    output_channels=["foo", "bar", "baz"],
)

result = app.invoke(input={"start": None})
assert result == {"foo": "123", "bar": 456, "baz": 579}