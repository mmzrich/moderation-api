from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from services.health import readiness

router = APIRouter()


@router.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "alive"}


@router.get("/health/ready")
async def ready(request: Request) -> JSONResponse:
    status, result = await readiness(request.app.state.pool, request.app.state.redis)
    return JSONResponse(result, status_code=status)
