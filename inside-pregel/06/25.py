from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import StateUpdate

def build_node(node_name: str):
    return (
        NodeBuilder()
        .subscribe_to("start", read=False)
        .do(lambda _: node_name)
        .write_to(node_name)
    )

nodes = {name: build_node(name) for name in ["foo", "bar", "baz", "qux"]}
app = Pregel(
    nodes=nodes,
    channels={
        "start": LastValue(None),
        "foo": LastValue(str),
        "bar": LastValue(str),
        "baz": LastValue(str),
        "qux": LastValue(str),
    },
    input_channels=["start"],
    output_channels=["foo", "bar", "baz", "qux"],
    checkpointer=InMemorySaver(),
)
config = {"configurable": {"thread_id": "tx123"}}
result = app.invoke(input={"start": None}, config=config)

new_config = app.bulk_update_state(
    config=config,
    supersteps=[
        [
            StateUpdate(as_node="foo", values="updated_foo"),
            StateUpdate(as_node="bar", values="updated_bar"),
        ],
        [
            StateUpdate(as_node="baz", values="updated_baz"),
            StateUpdate(as_node="qux", values="updated_qux"),
        ],
    ],
)

result = app.invoke(input=None, config=new_config)
assert result == {
    "foo": "updated_foo",
    "bar": "updated_bar",
    "baz": "updated_baz",
    "qux": "updated_qux",
}

for state in app.get_state_history(config):
    metadata = state.metadata
    step = metadata["step"]
    source = metadata["source"]
    print(f"step {step}\nsource: {source}\nvalues: {state.values}")
    print()
