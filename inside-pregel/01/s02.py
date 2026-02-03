from langgraph.channels import LastValue
from langgraph.pregel import Pregel
from langgraph.pregel import Pregel
from langgraph.channels import LastValue
from langgraph.pregel._read import PregelNode
from langchain_core.runnables import RunnableLambda
from langgraph.pregel._write import ChannelWrite, ChannelWriteEntry

node = PregelNode(
    channels="input",
    triggers=["input"],
    bound=RunnableLambda(lambda args: args))

channelWrite:ChannelWrite = ChannelWrite(writes=[ChannelWriteEntry(channel="output")])
node.writers.append(channelWrite)

app = Pregel(
    nodes={"body": node},
    channels={"input": LastValue(str), "output": LastValue(str)},
    input_channels=["input"],
    output_channels=["output"],
)

result = app.invoke(input={"input": "foobar"})
assert result == {"output": "foobar"}
