from langgraph.graph import StateGraph, START, END
from langgraph.pregel.protocol import PregelProtocol
from PIL import Image as PILImage
import io
from langgraph.checkpoint.memory import MemorySaver

def generate_joke(state):
    pass

def regenerate_joke(state):
    pass

builder = (
    StateGraph(dict)
    .add_node("generate_joke", generate_joke)
    .add_node("regenerate_joke", regenerate_joke)
)

builder.add_edge(START, "generate_joke")
builder.add_edge("regenerate_joke", END)
builder.add_conditional_edges(
    "generate_joke", lambda _: "bad", {"good": END, "bad": "regenerate_joke"}
)

app: PregelProtocol = builder.compile(MemorySaver())
graph = app.get_graph()
graph.print_ascii()

bytes = graph.draw_mermaid_png()
PILImage.open(io.BytesIO(bytes)).show()
