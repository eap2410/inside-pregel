from langgraph.channels import LastValue,UntrackedValue
from langgraph.pregel import Pregel, NodeBuilder
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.memory import InMemorySaver

node = (NodeBuilder()
    .subscribe_to("foo","bar")
    .do(lambda args:args)
    .write_to(baz=lambda r: r["foo"], qux=lambda r: r["bar"]))
app =  Pregel(
    nodes={"body": node},
    channels={
        "foo": LastValue(str), 
        "bar": UntrackedValue(str), 
        "baz": LastValue(str), 
        "qux": UntrackedValue(str),
    },
    input_channels=["foo", "bar"],
    output_channels=["baz", "qux"],
    checkpointer= InMemorySaver()
)
config:RunnableConfig = {"configurable":{"thread_id":"123"}}
app.invoke(input={"start": None,"foo": "123", "bar": "456",}, config=config)
for state in app.get_state_history(config=config):
    print(f"step {state.metadata['step']}: {state.values}")
