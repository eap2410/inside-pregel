from langgraph.channels import LastValue
from langgraph.types import CachePolicy
from langgraph.pregel import Pregel,NodeBuilder
import datetime,time
from langgraph.cache.memory import InMemoryCache 

node = (NodeBuilder()
        .subscribe_to("foo","bar")
        .do(lambda _: datetime.datetime.now())
        .write_to("output")).build()
node.cache_policy = CachePolicy(ttl=30)
app = Pregel(
    nodes={"body": node},
    cache=InMemoryCache(),
    channels={
        "foo": LastValue(str),
        "bar": LastValue(str),
        "output": LastValue(str),
    },
    input_channels=["foo","bar"],
    output_channels=["output"])

input = {"foo":"abc", "bar":"xyz"}
result = app.invoke(input=input)
print(f"[{datetime.datetime.now()}]{input} -> {result['output']}")

time.sleep(5)
result = app.invoke(input=input)
print(f"[{datetime.datetime.now()}]{input} -> {result['output']}")

time.sleep(5)
input = {"foo":"xyz", "bar":"abc"}
result = app.invoke(input=input)
print(f"[{datetime.datetime.now()}]{input} -> {result['output']}")