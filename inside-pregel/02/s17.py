from langgraph.pregel import Pregel, NodeBuilder
from langgraph.managed.is_last_step import RemainingStepsManager
from langgraph.channels import LastValue

foo = (NodeBuilder()
       .subscribe_to("foo")
       .read_from("remaining_steps")
       .do(lambda args: args["remaining_steps"])
       .write_to(remaining_steps_after_foo= lambda args:args, bar=None))

bar = (NodeBuilder()
       .subscribe_to("bar")
       .read_from("remaining_steps")
       .do(lambda args: args["remaining_steps"])
       .write_to("remaining_steps_after_bar"))

app = Pregel(
    nodes={"foo":foo, "bar":bar},
    channels={
        "foo": LastValue(None),
        "bar":LastValue(None),
        "remaining_steps_after_foo": LastValue(int),
        "remaining_steps_after_bar":LastValue(int),
        "remaining_steps": RemainingStepsManager, 
    },
    input_channels=["foo"],
    output_channels=["remaining_steps_after_foo", "remaining_steps_after_bar"])

config = {"recursion_limit": 10}
result = app.invoke({"foo":None}, config=config)
assert result["remaining_steps_after_foo"] == 10
assert result["remaining_steps_after_bar"] == 9