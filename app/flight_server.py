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
    
    def __init__(self, location: str = "grpc://0.0.0.0:8815"):
        super().__init__(location)
        self._location = location
        logger.info(f"Arrow Flight Server initialized at {location}")
    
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
            loop = asyncio.new_event_loop()
            req_descriptor = {"type": "PATH", "path": [dataset_name]}
            if rows:
                req_descriptor["rows"] = rows
                
            response = loop.run_until_complete(
                manager.send_request(
                    tenant_id=tenant_id,
                    action=ActionType.GET_FLIGHT_INFO,
                    descriptor=req_descriptor
                )
            )
            loop.close()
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
        ticket_dict = {
            "tenant_id": tenant_id,
            "dataset": dataset_name
        }
        if rows:
            ticket_dict["rows"] = rows
            
        ticket_data = json.dumps(ticket_dict).encode()
        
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
        """
        try:
            ticket_data = json.loads(ticket.ticket.decode())
            tenant_id = ticket_data["tenant_id"]
            # dataset = ticket_data["dataset"]
        except Exception as e:
            raise flight.FlightUnavailableError(f"Invalid ticket: {e}")
        
        if not manager.is_connected(tenant_id):
            raise flight.FlightUnavailableError(f"Tenant {tenant_id} not connected")
        
        try:
            # Necesitamos ejecutar el generador async desde este thread sincrono gRPC
            # Esto es complejo porque flight ES sincrono.
            # Solucion: Usar un runner async que consuma el generador y pone en una Queue sincrona
            # o recolectar todo si no hay soporte nativo facil (KISS, pero con chunks).
            
            # Para PoC High Perf: Recolectar batches en una lista (memoria) pero transmitidos binarios via WS
            # es mejor que JSON.
            # Idealmente: FlightServer deberia ser async, pero pyarrow.flight no lo es totalmente.
            
            # Implementacion Hibrida:
            # Lanzamos una corutina que llena una lista/cola
            
            batches = []
            schema = None
            
            async def consume_stream():
                nonlocal schema
                generator = manager.send_request_stream(
                    tenant_id=tenant_id,
                    action=ActionType.DO_GET,
                    ticket=base64.b64encode(ticket.ticket).decode()
                )
                
                async for item in generator:
                    # item son bytes del RecordBatch (IPC Message)
                    # Necesitamos reconstruir el objeto pyarrow batch
                    # Ojo: Para crear RecordBatchStream necesitamos Schema + Batches
                    
                    # Si aun no tenemos schema, esperar a que el manager lo haya procesado
                    # (En nuestra impl manager send_request_stream descarta stream_start pero 
                    # podriamos haber guardado el schema ahi?
                    # CORRECCION: El manager loop descarta "stream_start" pero es ahi donde viene el schema!
                    # Modificaremos websocket_manager para que yield schema tambien o lo extraemos del primer batch?
                    
                    # IPC Stream Message contiene schema en el primer mensaje usualmente?
                    # Data Loader envia: sink = pa.BufferOutputStream(); with pa.ipc.new_stream(sink, schema) as writer: writer.write_batch(batch)
                    # Esto crea un FULL IPC STREAM por cada batch? Si es asi, contiene schema cada uno.
                    # Si es asi, podemos leer cada chunk independientemente.
                    
                    reader = pa.ipc.open_stream(item)
                    if not schema:
                        schema = reader.schema
                    
                    for batch in reader:
                        batches.append(batch)
            
            # Ejecutar consumo
            loop = asyncio.new_event_loop()
            loop.run_until_complete(consume_stream())
            loop.close()
            
            if not batches or not schema:
                # Fallback vacio
                if not schema:
                     schema = pa.schema([])
                return flight.RecordBatchStream(pa.Table.from_batches([], schema=schema))
            
            # Retornar stream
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


def run_flight_server(host: str = "0.0.0.0", port: int = 8815):
    """Ejecuta el servidor Arrow Flight en un thread separado"""
    location = f"grpc://{host}:{port}"
    server = GatewayFlightServer(location)
    logger.info(f"Starting Arrow Flight Server on {location}")
    server.serve()


def start_flight_server_thread(host: str = "0.0.0.0", port: int = 8815) -> threading.Thread:
    """Inicia el servidor en un thread daemon"""
    thread = threading.Thread(
        target=run_flight_server,
        args=(host, port),
        daemon=True,
        name="FlightServer"
    )
    thread.start()
    logger.info("Arrow Flight Server thread started")
    return thread
