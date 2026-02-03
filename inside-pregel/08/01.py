from langchain_openai import OpenAIEmbeddings
from langgraph.store.base import IndexConfig
from langgraph.store.memory import InMemoryStore
import json

base_url = "base URL of you deployed model"
model_name = "text-embedding-3-small"
api_key ="your api key"

embeddings = OpenAIEmbeddings(
    model="text-embedding-3-small",
    api_key=api_key,
    base_url=base_url,
)

store = InMemoryStore(
    index=IndexConfig(
        embed=embeddings,
        dims=1536
    )
)

namespace = ("profile", "interests")
store.put(namespace, "foods", {"text": "I love eating spicy Sichuan food."})
store.put(namespace, "sports", {"text": "My favorite sport is swimming."})

results = store.search(namespace, query="What are my food preferences?", limit=1)

for item  in results:    
    print(json.dumps(item.dict(), indent=2))    
