import asyncio

from app.db import repo


async def wait_for_status(app, user_id: int, statuses: set[str], timeout: float = 5.0) -> dict:
    mono = asyncio.get_event_loop().time
    deadline = mono() + timeout
    last_status = None
    while mono() < deadline:
        user = await repo.get_user(app.state.db, user_id)
        if user is not None:
            last_status = user["status"]
            if user["status"] in statuses:
                return user
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"Статус из {sorted(statuses)} не достигнут за {timeout} с "
        f"(последний: {last_status})"
    )
