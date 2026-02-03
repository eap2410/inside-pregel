from langgraph.checkpoint.memory import InMemorySaver
import time
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import Checkpoint, CheckpointMetadata, ChannelVersions

class ExtendedInMemorySaver(InMemorySaver):   
    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        time.sleep(1)  # Simulate some delay
        print(f"put called with checkpoint for step {metadata['step']}")
        return super().put(config, checkpoint, metadata, new_versions)
    

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue, BinaryOperatorAggregate
import operator,time
from functools import partial
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import Checkpoint, CheckpointMetadata, ChannelVersions

def handle(node: str, arg: dict):
    print(f"node '{node}' is called.")
    return [node]

foo1 = (NodeBuilder()
        .subscribe_to("foo",read = False)
        .do(partial(handle, "foo1"))
        .write_to("bar1")
)
foo2 = (NodeBuilder()
        .subscribe_to("foo",read = False)
        .do(partial(handle, "foo2"))
        .write_to("bar2")
)
bar1 = (NodeBuilder()
        .subscribe_to("bar1",read = False)
        .do(partial(handle, "bar1"))
        .write_to("output")
)
bar2 = (NodeBuilder()
        .subscribe_to("bar2",read = False)
        .do(partial(handle, "bar2"))
        .write_to("output")
)
app = Pregel(
    nodes={"foo1": foo1, "foo2": foo2, "bar1": bar1, "bar2": bar2},
    channels={
        "foo": LastValue(str),
        "bar1": LastValue(str),
        "bar2": LastValue(str),
        "output": BinaryOperatorAggregate(list, operator.add),
    },  
    input_channels=["foo"],
    output_channels=["output"],
    checkpointer=ExtendedInMemorySaver(),
)

config = {"configurable": {"thread_id": "123"}}
result = app.invoke(input={"foo": "start"}, config=config, durability="async")
assert result["output"] == ["bar1", "bar2"]