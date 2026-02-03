from langgraph.channels import LastValue
from typing import NamedTuple
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.checkpoint.memory import InMemorySaver
import json

class Transaction(NamedTuple):
    from_account: str
    to_account: str
    amount: float

calculate_amount = (
    NodeBuilder()
    .subscribe_to("start", read=False)
    .read_from("from_account", "to_account")
    .do(lambda _: 1_000_000.00)
    .write_to("amount")
)

transfer = (
    NodeBuilder()
    .subscribe_to("amount")
    .read_from("from_account", "to_account")
    .do(
        lambda args: Transaction(
            args["from_account"], args["to_account"], args["amount"]
        )
    )
    .write_to("transaction")
)

app = Pregel(
    nodes={"calculate_amount": calculate_amount, "transfer": transfer},
    channels={
        "start": LastValue(None),
        "from_account": LastValue(str),
        "to_account": LastValue(str),
        "amount": LastValue(float),
        "transaction": LastValue(Transaction),
    },
    input_channels=["start", "from_account", "to_account"],
    output_channels=["from_account", "to_account", "amount", "transaction"],
    checkpointer=InMemorySaver(),
)
config = {"configurable": {"thread_id": "tx123"}}
input = {"start": None, "from_account": "Alice", "to_account": "Bob"}
result = app.invoke(input=input, config=config)
assert result["transaction"] == Transaction("Alice", "Bob", 1000000.00)

new_config = app.update_state(
    config=list(app.get_state_history(config))[-2].config,
values=[ 
    [{"from_account": "Jason", "to_account": "Jyden", },"__input__"]
    ],
    as_node="__copy__"
)

result = app.invoke(input=None, config=new_config)
assert result["transaction"] == Transaction("Jason", "Jyden", 1_000_000.00)
for state in app.get_state_history(config):
    metadata = state.metadata    
    step=metadata["step"]
    source=metadata["source"]
    print(f"step {step}\n(source: {source})\nvalues:{json.dumps(state.values)}\n")

