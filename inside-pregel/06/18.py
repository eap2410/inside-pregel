from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import interrupt

def handle( args:dict)->str:
    resume = interrupt("Resuming execution")
    return resume

foo = (NodeBuilder()
        .subscribe_to("start",read=False)       
        .do(lambda args:args)
        .write_to("foo"))

bar = (NodeBuilder()
        .subscribe_to("start",read=False)
        .do(handle)
        .write_to("bar"))

app = Pregel(
    nodes={"foo": foo, "bar": bar},
    channels={
        "start": LastValue(None),
        "foo": LastValue(str),
        "bar": LastValue(str),
    },
    input_channels=["start"],
    output_channels=["foo","bar"],
    checkpointer=InMemorySaver(),
)

config={"configurable": {"thread_id": "tx123"}}
def show_history(config):
     for _,checkpoint, metadata,_,pending_writes in app.checkpointer.list(config):
        step=metadata['step']
        source=metadata["source"]
        print(
f"step:{step}\nsource:{source}\nvalues: {checkpoint['channel_values']}\npending_writes: {pending_writes}\n")

app.invoke(input={"start": None}, config=config)
print("After invoke:")
show_history(config)

new_config = app.update_state(
    config=config, 
    values= "updated value",
    as_node="bar"
)

print("\nAfter update_state:")
show_history(config)
