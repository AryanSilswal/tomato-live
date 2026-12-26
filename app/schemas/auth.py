from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, EmailStr, Field

RoleLiteral = Literal["customer", "restaurant", "rider", "admin"]
PublicRoleLiteral = Literal["customer", "restaurant", "rider"]


class RegisterRequest(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=6, max_length=128)
    name: str = Field(..., min_length=1, max_length=120)
    role: PublicRoleLiteral = "customer"
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)
    capacity: int | None = Field(default=None, ge=1, le=10)


class LoginRequest(BaseModel):
    email: EmailStr
    password: str = Field(..., min_length=1, max_length=128)


class UserOut(BaseModel):
    id: str
    email: str
    name: str
    role: RoleLiteral


class AuthResponse(BaseModel):
    access_token: str
    token: str
    token_type: str = "bearer"
    user: UserOut
