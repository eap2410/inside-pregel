from langchain_openai import OpenAIEmbeddings
from langgraph.store.base import BaseStore, IndexConfig
from langgraph.store.memory import InMemoryStore
from langgraph.types import RunnableConfig
from langgraph.runtime import Runtime
from langgraph.pregel import Pregel, NodeBuilder
from langgraph.channels import LastValue

class User:
    user_id: str
    def __init__(self, user_id:str):
        self.user_id = user_id

def handle(query: str, config:RunnableConfig) -> str:
    runtime: Runtime = config["configurable"].get("__pregel_runtime")
    store:BaseStore = runtime.store
    user_id = runtime.context.user_id
    namespace = (user_id, "interests")
    results = store.search(namespace, query=query, limit=1)
    if len(results) > 0:
        return results[0].value["text"]
    return "No interests found."    

node =(NodeBuilder()
       .subscribe_only("query")
       .do(handle)
       .write_to("answer"))

def build_store() -> BaseStore:
    embeddings = OpenAIEmbeddings(
        model="text-embedding-3-small",
        api_key="your api key",
        base_url=" base URL of you deployed model"
    )
    store = InMemoryStore(
        index=IndexConfig(
            embed=embeddings,
            dims=1536
        )
    )

    namespace = ("jyden", "interests")
    store.put(namespace, "foods", {"text": "I love eating spicy Sichuan food."})
    store.put(namespace, "sports", {"text": "My favorite sport is swimming."})
    return store

app = Pregel(
    nodes={"body": node},
    channels={"query": LastValue(str), "answer": LastValue(str)},
    input_channels=["query"],
    output_channels=["answer"],
    store= build_store(),
    context_schema=User)

result = app.invoke(
    input={"query": "What is my favorite sport?"},
    context=User(user_id="jyden"))
assert result == {"answer": "My favorite sport is swimming."}

result = app.invoke(
    input={"query": "What are my food preferences?"},
    context=User(user_id="jyden"))
assert result == {"answer": "I love eating spicy Sichuan food."}
