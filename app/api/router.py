from fastapi import APIRouter, HTTPException, Request, Response

from app.api.schemas import BindRequest, UserResponse
from app.db import repo

router = APIRouter(prefix="/api", tags=["users"])


def _to_user_response(user: dict) -> UserResponse:
    return UserResponse(
        id=user["id"],
        fio=user["fio"],
        inn=user["inn"],
        phone=user["phone"],
        status=user["status"],
        permissions=list(user["permissions"] or []),
        message_id=user["message_id"],
        application_id=user["application_id"],
        last_error=user["last_error"],
        created_at=user["created_at"],
        updated_at=user["updated_at"],
    )


@router.post("/users/bind", status_code=202, response_model=UserResponse)
async def bind_user(payload: BindRequest, request: Request, response: Response) -> UserResponse:
    """Запуск привязки: ответ 202 сразу, сценарий уходит в фон."""
    db = request.app.state.db
    runner = request.app.state.runner
    user_id = await repo.create_user(
        db,
        fio=payload.fio,
        inn=None,  # ИНН заполняется только после успешного ответа SOAP (ТЗ)
        phone=payload.phone,
        permissions=payload.permissions,
    )
    user = await repo.get_user(db, user_id)
    assert user is not None
    # put_nowait выполняется в том же event loop, что и сканер и воркеры.
    runner.schedule_user(user_id)
    response.headers["Location"] = request.url_for("get_user_by_id", user_id=user_id).path
    return _to_user_response(user)


@router.get("/users/by-id/{user_id}", response_model=UserResponse)
async def get_user_by_id(user_id: int, request: Request) -> UserResponse:
    """Статус конкретной привязки, в том числе до подтверждения ИНН и при отказе."""
    user = await repo.get_user(request.app.state.db, user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="Пользователь не найден")
    return _to_user_response(user)


@router.get("/users/{inn}", response_model=UserResponse)
async def get_user(inn: str, request: Request) -> UserResponse:
    user = await repo.get_user_by_inn(request.app.state.db, inn)
    if user is None:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Пользователь с ИНН {inn} не найден "
                "(ИНН подтверждается после успешного ответа SOAP)"
            ),
        )
    return _to_user_response(user)
