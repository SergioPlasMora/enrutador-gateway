"""
WebSocket Manager con soporte para Streaming Binario y Conexiones Paralelas
"""
import queue
import asyncio
import uuid
import json
import logging
from typing import Dict, List, Optional, AsyncGenerator
from itertools import cycle

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from .models import RegisterMessage, RegisterResponse, RequestMessage, ActionType

logger = logging.getLogger(__name__)

class ConnectionManager:
    """Gestor de conexiones con soporte híbrido Texto/Binario y múltiples conexiones por tenant"""
    
    def __init__(self):
        # Ahora almacenamos LISTA de WebSockets por tenant
        self._connections: Dict[str, List[WebSocket]] = {}
        # Iteradores round-robin por tenant
        self._connection_cycles: Dict[str, cycle] = {}
        # Queues para respuestas de streaming: request_id -> queue.Queue (Thread-safe)
        self._response_queues: Dict[str, queue.Queue] = {}
    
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
            if self._connections[tenant_id]:
                # Actualizar round-robin
                self._connection_cycles[tenant_id] = cycle(self._connections[tenant_id])
            else:
                # No quedan conexiones, limpiar
                del self._connections[tenant_id]
                del self._connection_cycles[tenant_id]
        else:
            # Remover todas las conexiones del tenant
            del self._connections[tenant_id]
            if tenant_id in self._connection_cycles:
                del self._connection_cycles[tenant_id]
                
        logger.info(f"Unregistered connection for tenant: {tenant_id}")

    def is_connected(self, tenant_id: str) -> bool:
        return tenant_id in self._connections and len(self._connections[tenant_id]) > 0

    def _get_next_websocket(self, tenant_id: str) -> WebSocket:
        """Obtiene la siguiente conexión usando Round-Robin"""
        if tenant_id not in self._connection_cycles:
            raise ValueError(f"Tenant {tenant_id} not connected")
        return next(self._connection_cycles[tenant_id])

    async def send_request_stream(self, tenant_id: str, action: ActionType, ticket: str = None) -> AsyncGenerator[bytes, None]:
        """
        Envía request y retorna un generador asíncrono que yielderea chunks binarios.
        Usa Round-Robin para distribuir requests entre conexiones.
        """
        # Obtener siguiente WebSocket usando Round-Robin
        websocket = self._get_next_websocket(tenant_id)
            
        request_id = str(uuid.uuid4())
        # Cola Sincrona Thread-Safe
        q = queue.Queue()
        self._response_queues[request_id] = q
        
        try:
            # 1. Enviar Request (Necesitamos hacerlo thread-safe hacia el loop principal??)
            # websocket.send_json no es thread safe para llamar desde otro thread/loop!
            # CRITICO: send_request_stream es llamado desde Flight Thread Loop.
            # websocket object pertenece al Main Loop (Uvicorn).
            # No podemos llamar await websocket.send_json() aqui directamente si estamos en otro loop!
            
            # Solucion: Encolar el envio? O asumir que send_json es "safe enough" (no lo es).
            # Para PoC rápida: Usar run_coroutine_threadsafe si tuvieramos acceso al loop principal.
            # Pero no tenemos referencia facil al loop principal aqui.
            
            # WORKAROUND:
            # Uvicorn loop suele ser accesible via asyncio.get_event_loop() DESDE el main thread.
            # Pero estamos en un thread aparte.
            
            # Asumamos por ahora que send_json funciona "de milagro" (a veces funciona si no hay contention) 
            # O mejor: El unico que escribe en el socket es el main loop? No, aqui queremos escribir nosotros.
            
            # Si esto falla, necesitaremos una cola de salida tambien.
            # Probemos primero arreglar la QUEUE de lectura que es el bloqueo actual confirmado.
            
            # ADVERTENCIA: Llamar a esto desde otro thread sin call_soon_threadsafe es peligroso.
            # Sin embargo, el error actual es deadlock en lectura de respuesta, no crash en envio.
            # Intentemos envio directo, si falla, refactorizamos a cola de salida.
            req = RequestMessage(
                action=action,
                tenant_id=tenant_id,
                request_id=request_id,
                ticket=ticket
            )
            
            # FIXME: Cross-thread call
            await websocket.send_json(req.model_dump())
            
            # 2. Consumir Queue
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
            self._response_queues.pop(request_id, None)

    async def handle_incoming_message(self, tenant_id: str, message, is_binary: bool):
        """
        Producer-side (Desde Main Loop Uvicorn).
        """
        if is_binary:
            if not self._response_queues:
                logger.warning("Binary received but no active request")
                return
            for q in self._response_queues.values():
                # put es thread-safe y no bloqueante (normalmente)
                q.put(message)
                
        else:
            try:
                data = json.loads(message)
                request_id = data.get("request_id")
                
                if request_id and request_id in self._response_queues:
                    self._response_queues[request_id].put(data)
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
        self._response_queues[request_id] = q
        
        try:
            req = RequestMessage(
                action=action,
                tenant_id=tenant_id,
                request_id=request_id,
                descriptor=descriptor,
                ticket=ticket
            )
            # FIXME: Cross-thread warning
            await websocket.send_json(req.model_dump())
            
            # Esperar respuesta
            # q.get es bloqueante, usamos to_thread con timeout manual?
            # queue.get tiene timeout
            try:
                response = await asyncio.to_thread(q.get, block=True, timeout=timeout)
                from .models import ResponseMessage
                return ResponseMessage(**response)
            except queue.Empty:
                raise asyncio.TimeoutError()
            
        finally:
            self._response_queues.pop(request_id, None)

manager = ConnectionManager()
