from .config import Settings
from .index_store import IndexStore
from .models import SearchResponse


class SearchService:

    def __init__(self, store: IndexStore, settings: Settings) -> None:
        self._store = store
        self._settings = settings

    async def search(self, query: str, limit: int | None = None) -> SearchResponse:
        hits = await self._store.search(query, limit or self._settings.search_default_limit)
        return SearchResponse(query=query, total=len(hits), results=hits)
