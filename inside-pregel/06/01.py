from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue, BinaryOperatorAggregate
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.errors import GraphInterrupt
import operator, json

def handle(node_name: str, interrupt: bool = False) -> list[str]:
    if interrupt:
        raise GraphInterrupt("manual interrupt")
    return [node_name]

foo = (
    NodeBuilder()
    .subscribe_to("foo")
    .do(lambda _: handle("foo"))
    .write_to(nodes=lambda x: x, bar=lambda _: "triggered by foo")
)

bar1 = (
    NodeBuilder()
    .subscribe_to("bar")
    .do(lambda _: handle("bar1", interrupt=True))
    .write_to("nodes")
)

bar2 = (
    NodeBuilder()
    .subscribe_to("bar")
    .do(lambda _: handle("bar2", interrupt=False))
    .write_to("nodes")
)

app = Pregel(
    nodes={"foo": foo, "bar1": bar1, "bar2": bar2},
    channels={
        "foo": LastValue(str),
        "bar": LastValue(str),
        "nodes": BinaryOperatorAggregate(list, operator.add),
    },
    checkpointer=InMemorySaver(),
    input_channels=["foo"],
    output_channels=["nodes"],
)
config = {"configurable": {"thread_id": "123"}}
result = app.invoke(input={"foo": "triggered by user"}, config=config)
assert result["nodes"] == ["foo", "bar2"]

(config, checkpoint, metadata, parent_config, pending_writes) = (
    app.checkpointer.get_tuple(config)
)
print(f"config:\n{json.dumps(config, indent=4)}")
print(f"checkpoint:\n{json.dumps(checkpoint, indent=4)}")
print(f"metadata:\n{json.dumps(metadata, indent=4)}")
print(f"parent_config:\n{json.dumps(parent_config, indent=4)}")
print(f"pending_writes:\n{json.dumps(pending_writes, indent=4)}")
