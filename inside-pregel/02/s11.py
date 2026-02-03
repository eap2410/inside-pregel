from langgraph.channels import LastValue,NamedBarrierValue, Topic
from langgraph.pregel import Pregel, NodeBuilder

node1 = (NodeBuilder()
    .subscribe_to("start", read=False)
    .write_to(trigger="node1", foo="node1", bar="node1"))
node2 = (NodeBuilder()
    .subscribe_to("start", read=False)
    .write_to(trigger="node2", foo="node2", bar="node2"))

node3 = (NodeBuilder()
    .subscribe_to("trigger", read=False)
    .write_to(foo="node3", bar="node3"))
node4 = (NodeBuilder()
    .subscribe_to("trigger", read=False)
    .write_to(foo="node4", bar="node4"))

app = Pregel(
    nodes={"node1": node1, "node2": node2, "node3": node3, "node4": node4},
    channels={
        "start": LastValue(None),
        "trigger": NamedBarrierValue(list,names={"node1", "node2"}),
        "foo": Topic(list),
        "bar": Topic(list, accumulate=True),
    },
    input_channels=["start"],
    output_channels=["foo", "bar"],
)   

result = app.invoke(input={"start": None})
assert set(result["foo"]) == {"node3", "node4"}
assert set(result["bar"]) == {"node1", "node2", "node3", "node4"}