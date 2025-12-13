"""
WebSocket Manager con soporte para Streaming Binario y Conexiones Paralelas
"""
import queue
import asyncio
import uuid
import json
import logging
from dataclasses import dataclass
from typing import Dict, List, Optional, AsyncGenerator
from itertools import cycle

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from .models import RegisterMessage, RegisterResponse, RequestMessage, ActionType

logger = logging.getLogger(__name__)


@dataclass
class RequestContext:
    """Contexto de un request activo, asociando websocket con su cola de respuesta"""
    websocket: WebSocket  # El socket que enviará la respuesta
    queue: queue.Queue    # Cola para esta request específica
    tenant_id: str        # Tenant asociado


class ConnectionManager:
    """Gestor de conexiones con soporte híbrido Texto/Binario y múltiples conexiones por tenant"""
    
    def __init__(self):
        # Almacenamos LISTA de WebSockets por tenant
        self._connections: Dict[str, List[WebSocket]] = {}
        # Iteradores round-robin por tenant
        self._connection_cycles: Dict[str, cycle] = {}
        # Contexto de requests activos: request_id -> RequestContext
        self._request_contexts: Dict[str, RequestContext] = {}
        # NUEVO: Serialización de streams por WebSocket (como Node.js)
        # WebSocket -> request_id del stream activo (None si libre)
        self._active_streams: Dict[WebSocket, Optional[str]] = {}
        # Locks async por WebSocket para esperar turno
        self._stream_locks: Dict[WebSocket, asyncio.Lock] = {}
    
    async def register(self, websocket: WebSocket, message: RegisterMessage) -> RegisterResponse:
        tenant_id = message.tenant_id
        session_id = str(uuid.uuid4())
        
        # Si el tenant no existe, crear lista vacía
        if tenant_id not in self._connections:
            self._connections[tenant_id] = []
        
        # Añadir conexión a la lista del tenant
        self._connections[tenant_id].append(websocket)
        # Actualizar el iterador round-robin
        self._connection_cycles[tenant_id] = cycle(self._connections[tenant_id])
        
        conn_count = len(self._connections[tenant_id])
        logger.info(f"Registered tenant: {tenant_id} (Connection #{conn_count})")
        return RegisterResponse(status="ok", session_id=session_id)
    
    async def unregister(self, tenant_id: str, websocket: WebSocket = None):
        if tenant_id not in self._connections:
            return
            
        if websocket:
            # Remover solo esta conexión específica
            self._connections[tenant_id] = [ws for ws in self._connections[tenant_id] if ws != websocket]
            # NUEVO: Limpiar locks de serialización
            self._stream_locks.pop(websocket, None)
            self._active_streams.pop(websocket, None)
            
            if self._connections[tenant_id]:
                # Actualizar round-robin
                self._connection_cycles[tenant_id] = cycle(self._connections[tenant_id])
            else:
                # No quedan conexiones, limpiar
                del self._connections[tenant_id]
                del self._connection_cycles[tenant_id]
        else:
            # Remover todas las conexiones del tenant
            # NUEVO: Limpiar locks de todas las conexiones del tenant
            for ws in self._connections.get(tenant_id, []):
                self._stream_locks.pop(ws, None)
                self._active_streams.pop(ws, None)
            del self._connections[tenant_id]
            if tenant_id in self._connection_cycles:
                del self._connection_cycles[tenant_id]
                
        logger.info(f"Unregistered connection for tenant: {tenant_id}")

    def is_connected(self, tenant_id: str) -> bool:
        return tenant_id in self._connections and len(self._connections[tenant_id]) > 0

    def get_worker_count(self, tenant_id: str) -> int:
        """Retorna el número de workers/conexiones para un tenant"""
        if tenant_id not in self._connections:
            return 0
        return len(self._connections[tenant_id])

    def get_specific_websocket(self, tenant_id: str, index: int) -> WebSocket:
        """Obtiene un websocket específico por índice (para particiones)"""
        if tenant_id not in self._connections:
            raise ValueError(f"Tenant {tenant_id} not connected")
        workers = self._connections[tenant_id]
        return workers[index % len(workers)]

    def _get_next_websocket(self, tenant_id: str) -> WebSocket:
        """Obtiene la siguiente conexión usando Round-Robin"""
        if tenant_id not in self._connection_cycles:
            raise ValueError(f"Tenant {tenant_id} not connected")
        return next(self._connection_cycles[tenant_id])

    async def send_request_stream(self, tenant_id: str, action: ActionType, ticket: str = None, partition: int = None) -> AsyncGenerator[bytes, None]:
        """
        Envía request y retorna un generador asíncrono que yielderea chunks binarios.
        
        Args:
            tenant_id: ID del tenant
            action: Tipo de acción
            ticket: Ticket del request
            partition: Si se especifica, usa el worker de esa partición específica.
                       Si es None, usa Round-Robin.
        
        IMPORTANTE: Serializa streams por WebSocket (como Node.js) para evitar
        confusión de chunks binarios cuando hay alta concurrencia.
        """
        # Obtener WebSocket: por partición específica o Round-Robin
        if partition is not None:
            websocket = self.get_specific_websocket(tenant_id, partition)
            logger.debug(f"Using partition {partition} websocket for tenant {tenant_id}")
        else:
            websocket = self._get_next_websocket(tenant_id)
        
        # NUEVO: Obtener o crear lock para este WebSocket
        if websocket not in self._stream_locks:
            self._stream_locks[websocket] = asyncio.Lock()
        lock = self._stream_locks[websocket]
        
        # Adquirir lock - espera si otro stream está activo en este WebSocket
        async with lock:
            request_id = str(uuid.uuid4())
            
            # Marcar WebSocket como ocupado
            self._active_streams[websocket] = request_id
            logger.debug(f"Acquired stream lock for websocket {id(websocket)}, request {request_id}")
            
            # Cola Sincrona Thread-Safe
            q = queue.Queue()
            
            # Crear contexto asociando este request con su websocket
            ctx = RequestContext(
                websocket=websocket,
                queue=q,
                tenant_id=tenant_id
            )
            self._request_contexts[request_id] = ctx
            
            try:
                req = RequestMessage(
                    action=action,
                    tenant_id=tenant_id,
                    request_id=request_id,
                    ticket=ticket
                )
                
                await websocket.send_json(req.model_dump())
                
                # Consumir Queue
                while True:
                    # Usar to_thread para no bloquear el loop esperando la cola sincrona
                    item = await asyncio.to_thread(q.get)
                    
                    if isinstance(item, bytes):
                        yield item
                    elif isinstance(item, dict):
                        msg_type = item.get("type")
                        if msg_type == "stream_end":
                            break
                        elif item.get("status") == "error":
                            raise Exception(item.get("error"))
                        elif msg_type == "stream_start":
                            continue 
                    
            finally:
                self._request_contexts.pop(request_id, None)
                self._active_streams.pop(websocket, None)
                logger.debug(f"Released stream lock for websocket {id(websocket)}, request {request_id}")

    async def handle_incoming_message(self, websocket: WebSocket, tenant_id: str, message, is_binary: bool):
        """
        Producer-side (Desde Main Loop Uvicorn).
        
        IMPORTANTE: Para mensajes binarios, ruteamos basándonos en el websocket
        de origen, NO broadcast a todas las colas. Esto permite paralelismo real.
        """
        if is_binary:
            # Buscar el request asociado a ESTE websocket específico
            routed = False
            for req_id, ctx in self._request_contexts.items():
                if ctx.websocket is websocket:
                    ctx.queue.put(message)
                    routed = True
                    break
            
            if not routed:
                logger.warning(f"Binary received from websocket {id(websocket)} but no matching request context")
                
        else:
            try:
                data = json.loads(message)
                request_id = data.get("request_id")
                
                if request_id and request_id in self._request_contexts:
                    self._request_contexts[request_id].queue.put(data)
                elif data.get("action") == "heartbeat":
                    pass 
                else:
                    logger.debug(f"Control Msg: {data}")
            except Exception as e:
                logger.error(f"Error parsing json: {e}")

    @property
    def active_connections(self) -> int:
        """Total de conexiones WebSocket activas (todas las de todos los tenants)"""
        return sum(len(conns) for conns in self._connections.values())
    
    @property
    def connected_tenants(self) -> list:
        return list(self._connections.keys())

    async def send_request(self, tenant_id: str, action: ActionType, descriptor: dict = None, ticket: str = None, timeout: float = 30.0) -> dict:
        """Envía request usando Round-Robin y espera respuesta JSON"""
        websocket = self._get_next_websocket(tenant_id)
            
        request_id = str(uuid.uuid4())
        q = queue.Queue()
        
        # Crear contexto asociando este request con su websocket
        ctx = RequestContext(
            websocket=websocket,
            queue=q,
            tenant_id=tenant_id
        )
        self._request_contexts[request_id] = ctx
        
        try:
            req = RequestMessage(
                action=action,
                tenant_id=tenant_id,
                request_id=request_id,
                descriptor=descriptor,
                ticket=ticket
            )
            await websocket.send_json(req.model_dump())
            
            # Esperar respuesta
            try:
                response = await asyncio.to_thread(q.get, block=True, timeout=timeout)
                from .models import ResponseMessage
                return ResponseMessage(**response)
            except queue.Empty:
                raise asyncio.TimeoutError()
            
        finally:
            self._request_contexts.pop(request_id, None)

manager = ConnectionManager()
