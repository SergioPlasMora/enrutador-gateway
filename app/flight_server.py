"""
Arrow Flight Server
Servidor gRPC que expone datos Arrow a los clientes
"""
import asyncio
import base64
import json
import logging
import threading
from typing import Iterator

import pyarrow as pa
import pyarrow.flight as flight

from .websocket_manager import manager
from .models import ActionType

logger = logging.getLogger(__name__)


class GatewayFlightServer(flight.FlightServerBase):
    """
    Servidor Arrow Flight que actúa como proxy hacia los Data Connectors.
    Recibe requests gRPC de clientes y los rutea via WebSocket.
    """
    
    def __init__(self, location: str = "grpc://0.0.0.0:8815", worker_id: int = 0):
        super().__init__(location)
        self._location = location
        self._worker_id = worker_id
        logger.info(f"Arrow Flight Server worker {worker_id} initialized at {location}")
    
    def get_flight_info(self, context, descriptor: flight.FlightDescriptor):
        """
        Obtiene metadata del dataset desde el Connector.
        El cliente debe enviar tenant_id en los headers.
        """
        # Extraer tenant_id del descriptor path
        # Formato esperado: ["tenant_id", "dataset_name"]
        if descriptor.descriptor_type == flight.DescriptorType.PATH:
            path = descriptor.path
            if len(path) >= 2:
                tenant_id = path[0].decode() if isinstance(path[0], bytes) else path[0]
                dataset_name = path[1].decode() if isinstance(path[1], bytes) else path[1]
                rows = None
                if len(path) >= 3:
                     try:
                         rows = int(path[2].decode() if isinstance(path[2], bytes) else path[2])
                     except:
                         pass
            else:
                raise flight.FlightUnavailableError("Invalid descriptor path")
        else:
            raise flight.FlightUnavailableError("Only PATH descriptors supported")
        
        # Verificar que el tenant está conectado
        if not manager.is_connected(tenant_id):
            raise flight.FlightUnavailableError(f"Tenant {tenant_id} not connected")
        
        # Solicitar info al Connector via WebSocket
        try:
            req_descriptor = {"type": "PATH", "path": [dataset_name]}
            if rows:
                req_descriptor["rows"] = rows
            
            # OPTIMIZACIÓN: Usar el loop principal de Uvicorn para paralelismo real
            from .main import main_loop
            
            async def fetch_info():
                return await manager.send_request(
                    tenant_id=tenant_id,
                    action=ActionType.GET_FLIGHT_INFO,
                    descriptor=req_descriptor
                )
            
            if main_loop is None:
                # Fallback si el loop no está disponible
                logger.warning("Main loop not available, using new event loop")
                loop = asyncio.new_event_loop()
                response = loop.run_until_complete(fetch_info())
                loop.close()
            else:
                # Ejecutar en el loop principal - permite paralelismo real
                future = asyncio.run_coroutine_threadsafe(fetch_info(), main_loop)
                response = future.result(timeout=30.0)
                
        except Exception as e:
            logger.error(f"Error getting flight info: {e}")
            raise flight.FlightUnavailableError(str(e))
        
        if response.status != "ok":
            raise flight.FlightUnavailableError(response.error or "Unknown error")
        
        # Construir FlightInfo desde la respuesta
        data = response.data or {}
        
        # Crear schema desde la respuesta
        schema_bytes = base64.b64decode(data.get("schema", ""))
        if schema_bytes:
            schema = pa.ipc.read_schema(pa.BufferReader(schema_bytes))
        else:
            # Schema por defecto si no viene
            schema = pa.schema([
                ("id", pa.int64()),
                ("value", pa.string()),
                ("amount", pa.float64()),
                ("timestamp", pa.timestamp("ms"))
            ])
        
        # Crear ticket con tenant_id y dataset
        # Cada request es independiente, el paralelismo viene de múltiples requests
        ticket_dict = {
            "tenant_id": tenant_id,
            "dataset": dataset_name
        }
        if rows:
            ticket_dict["rows"] = rows
            
        ticket_data = json.dumps(ticket_dict).encode()
        
        # Un solo endpoint por request - el Gateway usará round-robin entre workers
        endpoints = [
            flight.FlightEndpoint(
                ticket=flight.Ticket(ticket_data),
                locations=[self._location]
            )
        ]
        
        return flight.FlightInfo(
            schema=schema,
            descriptor=descriptor,
            endpoints=endpoints,
            total_records=data.get("total_records", -1),
            total_bytes=data.get("total_bytes", -1)
        )
    
    def do_get(self, context, ticket: flight.Ticket):
        """
        Obtiene datos del Connector y los stream al cliente.
        
        IMPORTANTE: Cada ticket contiene info de partición, permitiendo que el 
        cliente haga múltiples do_get en paralelo, cada uno a un worker diferente.
        """
        try:
            ticket_data = json.loads(ticket.ticket.decode())
            tenant_id = ticket_data["tenant_id"]
            partition = ticket_data.get("partition")  # Nuevo: partición específica
            total_partitions = ticket_data.get("total_partitions", 1)
        except Exception as e:
            raise flight.FlightUnavailableError(f"Invalid ticket: {e}")
        
        if not manager.is_connected(tenant_id):
            raise flight.FlightUnavailableError(f"Tenant {tenant_id} not connected")
        
        logger.info(f"do_get for tenant {tenant_id}, partition {partition}/{total_partitions}")
        
        try:
            batches = []
            schema = None
            
            async def consume_stream():
                nonlocal schema
                # Pasar la partición para dirigir al worker específico
                generator = manager.send_request_stream(
                    tenant_id=tenant_id,
                    action=ActionType.DO_GET,
                    ticket=base64.b64encode(ticket.ticket).decode(),
                    partition=partition  # Nuevo: especificar partición
                )
                
                async for item in generator:
                    reader = pa.ipc.open_stream(item)
                    if not schema:
                        schema = reader.schema
                    
                    for batch in reader:
                        batches.append(batch)
            
            # CLAVE: Usar el loop principal de Uvicorn en lugar de crear uno nuevo
            # Esto permite paralelismo real porque las corutinas comparten el mismo loop
            from .main import main_loop
            
            if main_loop is None:
                # Fallback si el loop no está disponible (edge case durante startup)
                logger.warning("Main loop not available, using new event loop")
                loop = asyncio.new_event_loop()
                loop.run_until_complete(consume_stream())
                loop.close()
            else:
                # Ejecutar en el loop principal - esto permite paralelismo
                future = asyncio.run_coroutine_threadsafe(consume_stream(), main_loop)
                future.result()  # Bloquear este thread hasta completar
            
            if not batches or not schema:
                if not schema:
                     schema = pa.schema([])
                return flight.RecordBatchStream(pa.Table.from_batches([], schema=schema))
            
            return flight.RecordBatchStream(pa.Table.from_batches(batches, schema=schema))

        except Exception as e:
            logger.error(f"Error doing get: {e}")
            raise flight.FlightUnavailableError(str(e))
    
    def list_flights(self, context, criteria):
        """Lista los datasets disponibles de todos los tenants conectados"""
        for tenant_id in manager.connected_tenants:
            descriptor = flight.FlightDescriptor.for_path(tenant_id.encode(), b"default")
            # Simplificado: solo retorna info básica
            yield flight.FlightInfo(
                schema=pa.schema([]),
                descriptor=descriptor,
                endpoints=[],
                total_records=-1,
                total_bytes=-1
            )


def run_flight_server(host: str = "0.0.0.0", port: int = 8815, worker_id: int = 0):
    """Ejecuta el servidor Arrow Flight (puede correr en proceso separado)"""
    location = f"grpc://{host}:{port}"
    server = GatewayFlightServer(location, worker_id=worker_id)
    logger.info(f"Starting Arrow Flight Server worker {worker_id} on {location}")
    server.serve()


def start_flight_server_thread(host: str = "0.0.0.0", port: int = 8815) -> threading.Thread:
    """Inicia el servidor en un thread daemon (modo single-process)"""
    thread = threading.Thread(
        target=run_flight_server,
        args=(host, port, 0),
        daemon=True,
        name="FlightServer"
    )
    thread.start()
    logger.info("Arrow Flight Server thread started")
    return thread


def start_flight_workers(host: str = "0.0.0.0", port: int = 8815, num_workers: int = 4):
    """
    Inicia múltiples procesos Flight Server compartiendo el mismo puerto.
    Usa SO_REUSEPORT para que el OS distribuya conexiones.
    """
    import multiprocessing
    
    processes = []
    for i in range(num_workers):
        p = multiprocessing.Process(
            target=run_flight_server,
            args=(host, port, i),
            daemon=True,
            name=f"FlightWorker-{i}"
        )
        p.start()
        logger.info(f"Started Flight worker process {i} (pid: {p.pid})")
        processes.append(p)
    
    return processes
