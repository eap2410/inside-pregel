from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import interrupt
from typing import Any
from langgraph.types import StateSnapshot

sub_node = (NodeBuilder()
    .subscribe_to("start")
    .do(lambda _: interrupt("manual interrupt"))
)
sub_graph = Pregel(
    nodes={"sub_node": sub_node},
    channels={"start": LastValue(str)},
    input_channels=["start"],
    output_channels=[],
)

def handle(args: dict[str, Any]) -> None:
    sub_graph.invoke(input={"start": "begin"})
    interrupt("main graph interrupt")

main_node = NodeBuilder().subscribe_to("start").do(handle)
app = Pregel(
    nodes={"main_node": main_node},
    channels={"start": LastValue(str)},
    input_channels=["start"],
    output_channels=[],
    checkpointer=InMemorySaver())

config = {"configurable": {"thread_id": "123"}}
app.invoke(input={"start": "begin"}, config=config)
snapshot = app.get_state(config, subgraphs=True)

indent = -1
def print_snapshot(snapshot: StateSnapshot) -> None:
    global indent
    indent += 1
    config = snapshot.config["configurable"]
    print(f"{'  ' * indent}checkpoint_ns: {config.get('checkpoint_ns', None)}")
    for task in snapshot.tasks:
        print(f"{'  ' * indent}task: {task.name}:{task.id}")
        if sub_snapshot := task.state:
            print_snapshot(sub_snapshot)

print_snapshot(snapshot)
