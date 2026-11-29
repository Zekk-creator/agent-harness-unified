"""Pydantic request/response schemas."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class CreateSessionRequest(BaseModel):
    tenant_id: str = Field(default="default", max_length=128)
    user_id: str = Field(default="anonymous", max_length=256)
    title: str = Field(default="", max_length=512)
    system_prompt: str = Field(
        default="You are a reliable enterprise AI assistant.", max_length=20_000
    )
    allowed_tools: Optional[List[str]] = Field(default=None, max_length=200)
    user_roles: List[str] = Field(default_factory=lambda: ["user"], max_length=50)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    agent_id: Optional[str] = Field(default=None, max_length=64)
    agent_version: Optional[str] = Field(default=None, max_length=64)


class CreateRunRequest(BaseModel):
    session_id: str = Field(..., min_length=1, max_length=128)
    input: str = Field(..., min_length=1, max_length=200_000)
    model: Optional[str] = Field(default=None, max_length=200)
    temperature: Optional[float] = Field(default=None, ge=0.0, le=2.0)
    metadata: Dict[str, Any] = Field(default_factory=dict)


class DecideApprovalRequest(BaseModel):
    approved: bool
    resume_async: bool = False
    reviewer: str = Field(default="operator", max_length=256)
    comment: str = Field(default="", max_length=4_000)


class ResumeRunRequest(BaseModel):
    approval_id: Optional[str] = Field(default=None, max_length=128)
    approved: Optional[bool] = None
    reviewer: str = Field(default="operator", max_length=256)
    comment: str = Field(default="", max_length=4_000)
    temperature: Optional[float] = Field(default=None, ge=0.0, le=2.0)


class PublishAgentRequest(BaseModel):
    spec: Dict[str, Any]
