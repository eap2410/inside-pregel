from langchain_openai import ChatOpenAI
from typing import TypedDict, Literal
from langgraph.graph import StateGraph, START, END
from langgraph.pregel import Pregel
import os
from dotenv import load_dotenv
load_dotenv() 


def compile_and_show(graph: StateGraph):
    from PIL import Image as PILImage
    import io
    from langgraph.checkpoint.memory import MemorySaver

    app = graph.compile(MemorySaver())
    payload = app.get_graph(xray=True).draw_mermaid_png()
    PILImage.open(io.BytesIO( payload)).show()
    return app


class JokeAgentState(TypedDict):
    topic: str
    review: Literal["good", "bad"]
    init_joke: int
    improved_joke: str


model = ChatOpenAI(
    model="gpt-5.2-chat",
    base_url= os.environ["base_url"],
    api_key= os.environ["api_key"],
    temperature=1,
    timeout=15,
)


def generate_joke(state: JokeAgentState):
    """
    调用LLM生成一个关于指定主题的笑话。
    """
    result = model.invoke(f"写一个关于{state['topic']}的笑话，要求在50字以内")
    return {"init_joke": result.content}


def regenerate_joke(state: JokeAgentState):
    """
    原笑话不好笑，重新生成一个笑话。
    """
    result = model.invoke(f"之前生成的笑话没意思，请重新一个{state['topic']}的笑话，原笑话是：{state['init_joke']}")
    return {"improved_joke": result.content}


builder = (
    StateGraph(JokeAgentState)
    .add_node("generate_joke", generate_joke)
    .add_node("regenerate_joke", regenerate_joke)
)

builder.add_edge(START, "generate_joke")
builder.add_edge("regenerate_joke", END)
builder.add_conditional_edges(
    "generate_joke", lambda _: "bad", {"good": END, "bad": "regenerate_joke"}
)

agent: Pregel = builder.compile()
compile_and_show(builder)
result: JokeAgentState = agent.invoke({"topic": "猫"})
print(result["init_joke"])
print(result["improved_joke"])