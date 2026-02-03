from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import InMemorySaver

node = (NodeBuilder()
        .subscribe_only("foo")
        .do(lambda args: args)
        .write_to(output=lambda _: "foo"))

app = Pregel(
    nodes={"node": node},
    channels={
        "foo": LastValue(str),
        "output": LastValue(str),
    },
    input_channels=["foo"],
    output_channels=["output"],
    checkpointer=InMemorySaver(),
)

config={"configurable": {"thread_id": "tx123"}}
result = app.invoke(input={"foo": "foo"}, config=config)
assert result== {"output": "foo"}

app.update_state(
    config=config, 
    values= "bar",
    as_node="node"
)

state = app.get_state(config=config)
assert state.values["output"] == "foo" # state remains unchanged

for state in app.get_state_history(config):
    metadata = state.metadata
    step=metadata['step']
    source=metadata["source"]
    print(f"step {step}\nsource: {source}\nvalues: {state.values}")
    print()

