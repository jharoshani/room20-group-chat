from pydantic import BaseModel, Field

from .config import MESSAGE_LIMIT


class CreateRoomResponse(BaseModel):
    room_id: str


class JoinRequest(BaseModel):
    color_key: str = Field(pattern=r"^[0-9a-f]{32}$")


class MessageRequest(BaseModel):
    text: str = Field(max_length=MESSAGE_LIMIT)


class TypingRequest(BaseModel):
    is_typing: bool
