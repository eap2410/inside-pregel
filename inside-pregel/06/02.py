from langgraph.channels import LastValue
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import  InMemorySaver
from langgraph.types import interrupt
    
def handle(node_name: str, halt : bool, raise_error: bool) -> None:
    if halt:
        _ = interrupt(f"Manually be interrupted at {node_name}")
    if raise_error:
        raise Exception(f"Manually raised error at {node_name}")

foo = (NodeBuilder()
       .subscribe_to("foo", read=False)
       .do(lambda _: handle("foo", halt=False, raise_error=False))
       .write_to(bar = lambda _:None))
bar1 = (NodeBuilder()
        .subscribe_to("bar", read=False)
        .do(lambda _: handle("bar1", halt=False, raise_error=False)))
bar2 = (NodeBuilder()
        .subscribe_to("bar", read=False)
        .do(lambda _: handle("bar2", halt=True, raise_error=False)))
bar3 = (NodeBuilder()
        .subscribe_to("bar", read=False)
        .do(lambda _: handle("bar3", halt=False, raise_error=True)))
app = Pregel(
    nodes={
        "foo": foo,
        "bar1": bar1,
        "bar2": bar2,
        "bar3": bar3
    },
    channels={
        "foo": LastValue(str),
        "bar": LastValue(str),
    },
    input_channels=["foo"],
    output_channels=[],
    checkpointer= InMemorySaver())
config = {"configurable": {"thread_id": "123"}}

try:
    app.invoke(input={"foo": "begin"},config=config)
except Exception as e:
    pass

for snapshot in app.get_state_history(config):
    print(f"""
values: {snapshot.values}
next: {snapshot.next}
interrupts: {snapshot.interrupts}   
tasks:""")
    for task in snapshot.tasks:
        print(f"""  id: {task.id}
    name: {task.name}
    path: {task.path}
    error: {task.error} 
    interrupts: {task.interrupts}
    state: {task.state}
    result: {task.result}""")
