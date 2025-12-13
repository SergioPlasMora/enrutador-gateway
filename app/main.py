"""
Enrutador Gateway - Main Application
FastAPI server con WebSocket y Arrow Flight
"""
import asyncio
import logging
import json
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from .websocket_manager import manager
from .flight_server import start_flight_server_thread
from .models import ActionType, RegisterMessage, HeartbeatMessage

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Loop principal de Uvicorn - será capturado al inicio
# Esto permite que threads de gRPC ejecuten corutinas en el loop correcto
main_loop: asyncio.AbstractEventLoop = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifecycle manager para iniciar/detener servicios"""
    global main_loop
    
    # Startup - Capturar el loop principal
    main_loop = asyncio.get_running_loop()
    logger.info(f"Main event loop captured: {id(main_loop)}")
    
    logger.info("Starting Enrutador Gateway...")
    
    # Iniciar Arrow Flight Server en thread separado
    flight_thread = start_flight_server_thread(host="0.0.0.0", port=8815)
    logger.info("Arrow Flight Server started on port 8815")
    
    yield
    
    # Shutdown
    logger.info("Shutting down Enrutador Gateway...")


app = FastAPI(
    title="Enrutador Gateway",
    description="Gateway para Arrow Flight sobre WebSocket",
    version="1.0.0",
    lifespan=lifespan
)


# ============== REST Endpoints ==============

@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return JSONResponse({
        "status": "healthy",
        "active_connections": manager.active_connections,
        "connected_tenants": manager.connected_tenants
    })


@app.get("/tenants")
async def list_tenants():
    """Lista los tenants conectados"""
    return JSONResponse({
        "tenants": manager.connected_tenants,
        "count": manager.active_connections
    })


# ============== WebSocket Endpoint ==============

@app.websocket("/ws/connect")
async def websocket_endpoint(websocket: WebSocket):
    """
    Endpoint WebSocket para Data Connectors.
    Protocolo:
    1. Connector se conecta
    2. Connector envía mensaje de registro con tenant_id
    3. Gateway responde con session_id
    4. Comunicación bidireccional para requests/responses
    """
    await websocket.accept()
    tenant_id = None
    
    try:
        # Esperar mensaje de registro
        raw_message = await asyncio.wait_for(
            websocket.receive_text(), 
            timeout=30.0
        )
        data = json.loads(raw_message)
        
        action = data.get("action")
        
        if action != ActionType.REGISTER.value:
            await websocket.send_json({
                "status": "error",
                "error": "First message must be a register action"
            })
            await websocket.close(code=1002)
            return
        
        # Registrar el Connector
        register_msg = RegisterMessage(**data)
        tenant_id = register_msg.tenant_id
        
        response = await manager.register(websocket, register_msg)
        await websocket.send_json(response.model_dump())
        
        logger.info(f"Connector registered: {tenant_id}")
        
        # Loop principal: recibir mensajes (Texto o Binario)
        while True:
            # receive() devuelve un dict con 'type' y 'text' o 'bytes'
            message = await websocket.receive()
            
            if message["type"] == "websocket.receive":
                if "text" in message:
                    await manager.handle_incoming_message(websocket, tenant_id, message["text"], is_binary=False)
                elif "bytes" in message:
                    await manager.handle_incoming_message(websocket, tenant_id, message["bytes"], is_binary=True)
            elif message["type"] == "websocket.disconnect":
                break
                
    except WebSocketDisconnect:
        logger.info(f"Connector disconnected: {tenant_id}")
    except asyncio.TimeoutError:
        logger.warning("Timeout waiting for registration")
        await websocket.close(code=1002, reason="Registration timeout")
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON from connector: {e}")
        await websocket.close(code=1003, reason="Invalid JSON")
    except Exception as e:
        logger.error(f"Error in WebSocket connection: {e}")
    finally:
        if tenant_id:
            await manager.unregister(tenant_id)


# ============== Main Entry Point ==============

if __name__ == "__main__":
    import uvicorn
    
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=8080,
        reload=False,
        log_level="info",
        ws_max_size=1024 * 1024 * 200,  # 200MB max message size
        timeout_keep_alive=300,         # 5 min HTTP keepalive
        ws_ping_interval=86400,         # 1 day - effectively disables pings (None causes issues)
        ws_ping_timeout=86400           # 1 day - effectively disables ping timeout
    )
