from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import InMemorySaver
from functools import partial

def handle(node:str, args:dict)->str:
    return node

foo = (NodeBuilder()
        .subscribe_to("start",read=False)
        .do(partial(handle, "foo"))
        .write_to("bar"))
bar1 = (NodeBuilder()
        .subscribe_to("bar",read=False)
        .do(partial(handle, "bar1"))
        .write_to("bar1"))
bar2 = (NodeBuilder()
        .subscribe_to("bar",read=False)
        .do(partial(handle, "bar2"))
        .write_to("bar2"))
app = Pregel(
    nodes={"foo": foo, "bar1": bar1, "bar2": bar2},
    channels={
        "start": LastValue(None),
        "bar": LastValue(str),
        "bar1": LastValue(str),
        "bar2": LastValue(str),
    },
    input_channels=["start"],
    output_channels=["bar1","bar2"],
    checkpointer=InMemorySaver(),
)
config={"configurable": {"thread_id": "tx123"}}
result = app.invoke(input={"start": None}, config=config)
assert result== {"bar1": "bar1", "bar2": "bar2"}

new_config = app.update_state(
    config=config, 
    values= "bar1[new]",
    as_node="bar1",
)

for state in app.get_state_history(config):
    metadata = state.metadata
    step=metadata['step']
    source=metadata["source"]
    print(f"step:{step}\nsource:{source}\nvalues: {state.values}\n")

