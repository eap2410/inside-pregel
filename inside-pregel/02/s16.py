from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.pregel._write import ChannelWrite, ChannelWriteTupleEntry
from langgraph.types import RunnableConfig
from typing import Any

def handle(args:dict[str,Any], config:RunnableConfig)->None:
    print(config["configurable"]["checkpoint_ns"])
sub_node = (NodeBuilder()
    .subscribe_to("start")
    .do(handle))
sub_graph = Pregel(
    nodes={"baz": sub_node},
    channels={
        "start": LastValue(None),
    },
    input_channels=["start"],
    output_channels=[])

def handle1(args:dict[str,Any])->None:
    sub_graph.invoke(input={"start": None})

def handle2(args:dict[str,Any])->str:    
    sub_graph.invoke(input={"start": None})    
    sub_graph.invoke(input={"start": None})

foo = (NodeBuilder()
    .subscribe_to("foo")
    .do(handle1)
    .write_to(bar=None))
bar = (NodeBuilder()
    .subscribe_to("bar")
    .do(handle2))

graph = Pregel(
    nodes={"foo": foo, "bar": bar},
    channels={
        "foo": LastValue(None),
        "bar": LastValue(str),
    },
    input_channels=["foo"],
    output_channels=[],
    checkpointer= InMemorySaver())

config = {"configurable": {"thread_id": "123"}}
graph.invoke(input={"foo": None}, config=config)
