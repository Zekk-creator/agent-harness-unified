"""Pydantic request/response schemas (compatible with both Pydantic v1 and v2)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class CreateSessionRequest(BaseModel):
    tenant_id: str = "default"
    user_id: str = "anonymous"
    title: str = ""
    system_prompt: str = "You are a reliable enterprise AI assistant."
    allowed_tools: Optional[List[str]] = None
    user_roles: List[str] = Field(default_factory=lambda: ["user"])
    metadata: Dict[str, Any] = Field(default_factory=dict)
    agent_id: Optional[str] = None
    agent_version: Optional[str] = None


class CreateRunRequest(BaseModel):
    session_id: str
    input: str
    model: Optional[str] = None
    temperature: Optional[float] = None
    metadata: Dict[str, Any] = Field(default_factory=dict)


class DecideApprovalRequest(BaseModel):
    approved: bool
    reviewer: str = "operator"
    comment: str = ""


class ResumeRunRequest(BaseModel):
    approval_id: Optional[str] = None
    approved: Optional[bool] = None
    reviewer: str = "operator"
    comment: str = ""
    temperature: Optional[float] = None


class PublishAgentRequest(BaseModel):
    spec: Dict[str, Any]
