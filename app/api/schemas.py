import re

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.constants import ALLOWED_PERMISSIONS


class BindRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    fio: str = Field(min_length=1, max_length=255, description="ФИО самозанятого")
    inn: str | None = Field(
        default=None,
        description="Заявленный ИНН для поиска до подтверждения ФНС",
    )
    phone: str = Field(
        min_length=5,
        max_length=32,
        description="Номер телефона, указанный при регистрации в ПП НПД",
    )
    permissions: list[str] = Field(min_length=1, description="Список разрешений на подключение")

    @field_validator("phone")
    @classmethod
    def normalize_phone(cls, value: str) -> str:
        number = re.sub(r"[ ()\t-]", "", value)
        if not re.fullmatch(r"\+?[0-9]{5,15}", number):
            raise ValueError("Укажите номер из 5–15 цифр, с необязательным + в начале")
        if number.startswith("+"):
            return number
        if len(number) == 10:
            return "+7" + number
        if len(number) == 11 and number[0] in "78":
            return "+7" + number[1:]
        return "+" + number

    @field_validator("inn")
    @classmethod
    def validate_inn(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value.isascii() or not value.isdigit() or len(value) not in (10, 12):
            raise ValueError("ИНН должен состоять из 10 или 12 цифр")
        return value

    @field_validator("permissions")
    @classmethod
    def validate_permissions(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for permission in value:
            item = permission.upper()
            if item not in ALLOWED_PERMISSIONS:
                raise ValueError(f"Неизвестное разрешение: {permission}")
            if item not in cleaned:
                cleaned.append(item)
        if not cleaned:
            raise ValueError("Нужно минимум одно разрешение")
        return cleaned


class UserResponse(BaseModel):
    id: int
    fio: str
    requested_inn: str | None = Field(description="ИНН из POST, не подтверждает личность")
    inn: str | None = Field(description="ИНН из успешного ответа ФНС")
    inn_mismatch: bool = Field(description="Полученный ИНН отличается от заявленного")
    phone: str
    status: str
    permissions: list[str] = Field(
        description="При COMPLETED — подтверждённые права, иначе — запрошенные"
    )
    message_id: str | None = None
    application_id: str | None = None
    last_error: str | None = None
    created_at: str
    updated_at: str
