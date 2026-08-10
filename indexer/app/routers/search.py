from fastapi import APIRouter, Depends, Query

from ..deps import get_search_service
from ..models import SearchResponse
from ..service import SearchService

router = APIRouter(tags=["search"])


@router.get("/search", response_model=SearchResponse)
async def search(
    # max_length — внешняя граница: без неё запрос произвольной длины
    # разворачивается в такой же длины список плейсхолдеров в SQL.
    q: str = Query(..., min_length=1, max_length=1000, description="Слово для поиска по title/body"),
    limit: int | None = Query(None, ge=1, le=100),
    service: SearchService = Depends(get_search_service),
) -> SearchResponse:
    """Ищет статьи по слову в title/body.

    Выдача отсортирована по числу вхождений слова - чем чаще слово
    встречается в статье, тем выше она стоит.
    """
    return await service.search(q, limit)
