"""
Modelos Pydantic para mensajes WebSocket
"""
from pydantic import BaseModel
from typing import Optional, List, Dict, Any
from enum import Enum


class ActionType(str, Enum):
    REGISTER = "register"
    GET_FLIGHT_INFO = "get_flight_info"
    DO_GET = "do_get"
    HEARTBEAT = "heartbeat"


class RegisterMessage(BaseModel):
    """Mensaje de registro del Connector al Gateway"""
    action: ActionType = ActionType.REGISTER
    tenant_id: str
    version: str = "1.0"
    datasets: List[str] = []


class RegisterResponse(BaseModel):
    """Respuesta del Gateway al registro"""
    status: str
    session_id: str
    message: Optional[str] = None


class RequestMessage(BaseModel):
    """Mensaje de request del Gateway al Connector"""
    action: ActionType
    tenant_id: str
    request_id: str
    descriptor: Optional[Dict[str, Any]] = None
    ticket: Optional[str] = None


class ResponseMessage(BaseModel):
    """Respuesta del Connector al Gateway"""
    request_id: str
    status: str
    error: Optional[str] = None
    data: Optional[Dict[str, Any]] = None


class HeartbeatMessage(BaseModel):
    """Mensaje de heartbeat"""
    action: ActionType = ActionType.HEARTBEAT
    tenant_id: str
    timestamp: float
