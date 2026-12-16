"""Mock Seestar S30 / S50 telescope server using asyncio, Pydantic V2, and FastAPI.

Expected Seestar API Architecture
---------------------------------
Based on community reverse-engineering projects:
  - zmerlynn/seestar-spec
  - irjudson/seestar-api
  - seestarpy
  - seestar_alp

ZWO Seestar smart telescopes (S30, S50, and Pro models) expose the following services:

1. UDP Discovery (Port 4720):
   - Protocol: UDP broadcast.
   - Probe: Clients send `{"id": 1, "method": "scan_iscope", "params": ""}` to port 4720.
   - Response: Telescope replies with a JSON datagram containing serial number (`sn`),
     product model (`product_model`, e.g. "Seestar S30 Pro"), SSID, verification status,
     and IP address.

2. TCP Control Protocol (Port 4700):
   - Protocol: Line-delimited JSON-RPC 2.0 over TCP (messages terminated with `\\r\\n`).
   - Authentication (Firmware 7.18+): Client requests challenge (`get_verify_str`), scope
     returns challenge string, client signs with RSA-SHA1 (`verify_client`), and scope
     confirms verification (`pi_is_verified`).
   - Heartbeat: Periodic `test_connection` calls every ~4-5s to prevent idle socket drop
     (firmware drops idle sockets after ~15.5s).
   - Core RPC methods:
       * `get_device_state`: Returns hardware status, firmware version, and feature capabilities.
       * `get_albums`: Lists observation folders and counts stored on eMMC (`MyWorks`).
       * `get_img_file_page_number` & `get_img_file_page_name`: Paginated file listings.
       * `scope_goto` / `goto_target`: Slews telescope mount to RA/Dec and triggers plate-solving.
       * `iscope_start_view` / `iscope_start_stack` / `iscope_stop_view`: View & stacking sessions.
       * `get_view_state`: Reports stacking progress (stacked and dropped frame counts).
       * `get_last_solve_result`: Returns plate-solving success/failure codes and coordinates.
       * `set_setting` / `get_setting`: Controls exposures, image transfer mode, dew heaters, etc.
       * `scope_get_equ_coord`, `scope_get_horiz_coord`, `scope_get_ra_dec`, `scope_park`.

3. HTTP File Server (Port 80 / mapped to 8080):
   - Protocol: HTTP/1.1 GET and HEAD requests.
   - Root: Serves observation files from `MyWorks/<observation_folder>/<filename>`.
   - Often mapped locally (e.g. via `seestar-wormhole`) from port 80 to 8080.

4. SMB File Share (Port 445):
   - Protocol: Direct TCP SMB (port 445), share `"EMMC Images"`, root `"MyWorks"`.
   - Used for bulk downloads, recursive folder management, and sub-frame transfers.

Mock Implementation
-------------------
This module emulates:
  1. UDP Discovery Server on port 4720 (`asyncio.DatagramProtocol`).
  2. TCP JSON-RPC Control Server on port 4700 (`asyncio.start_server`).
  3. HTTP File Server and Mock Control Plane on port 8080 (FastAPI + Uvicorn),
     supporting HTTP Range requests (`206 Partial Content`) and `/api/mock/...` endpoints.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from typing import Any, Literal

import numpy as np
import uvicorn
from astropy.io import fits
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError

# --- Port and Directory Defaults ---
DISCOVERY_PORT = 4720
JSONRPC_PORT = 4700
HTTP_PORT = 8080

MOCK_STORAGE_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "mock_storage"
)

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("mock_seestar")


class DeviceHardwareState(BaseModel):
    model_config = ConfigDict(extra="allow")

    sn: str = "s30_mock_001"
    product_model: str = "Seestar S30 Pro"
    firmware_ver_string: str = "9.75"
    is_verified: bool = True
    can_dark_correction: bool = True
    can_dual_capture: bool = True
    can_4k_quality: bool = True


class StationState(BaseModel):
    model_config = ConfigDict(extra="allow")

    ip: str = "127.0.0.1"
    ssid: str = "Seestar_Mock"


class ExposureSettings(BaseModel):
    model_config = ConfigDict(extra="allow")

    stack_l: int = 60000
    continuous: int = 100
    more_exposure: int = 1000


class PreviewSettings(BaseModel):
    model_config = ConfigDict(extra="allow")

    image_transfer_mode: str = "Jpg"
    rtsp_quality: str = "HighQuality"


class StackSettings(BaseModel):
    model_config = ConfigDict(extra="allow")

    save_discrete_frame: bool = True
    capt_type: str = "stack"


class TelescopeSettings(BaseModel):
    model_config = ConfigDict(extra="allow")

    temp_unit: str = "C"
    beep_volume: str = "close"
    lang: str = "en"
    expert_mode: bool = True
    exp_ms: ExposureSettings = Field(default_factory=ExposureSettings)
    preview: PreviewSettings = Field(default_factory=PreviewSettings)
    typec_mode: str = "file"
    usb_en_eth: bool = False
    stack: StackSettings = Field(default_factory=StackSettings)


class UserLocation(BaseModel):
    lat: float = 34.0522
    lon: float = -118.2437


class SolveResult(BaseModel):
    code: int = 0
    ra: float = 0.0
    dec: float = 0.0


class StackStats(BaseModel):
    stacked_frame: int = 10
    dropped_frame: int = 0


class ViewDetails(BaseModel):
    state: str = "stacking"
    Stack: StackStats = Field(default_factory=StackStats)


class ViewState(BaseModel):
    View: ViewDetails = Field(default_factory=ViewDetails)


# JSON-RPC 2.0 Models


class JSONRPCRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    jsonrpc: str | None = "2.0"
    id: int | str = 1
    method: str
    params: Any | None = None


class JSONRPCResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    jsonrpc: str = "2.0"
    id: int | str = 1
    method: str | None = None
    result: Any | None = None
    code: int = 0
    Timestamp: str = Field(default_factory=lambda: str(time.time()))


class ScanIscopeProbe(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int = 1
    method: Literal["scan_iscope"]
    params: Any = ""


class TelescopeState:
    """Manages mutable telescope state in a single asyncio event loop.

    Since all RPC and admin modifications run concurrently on the asyncio
    event loop, no mutex locks are needed for atomic in-memory mutations.
    """

    def __init__(self) -> None:
        self.device = DeviceHardwareState()
        self.station = StationState()
        self.settings = TelescopeSettings()
        self.location = UserLocation()
        self.solve_result = SolveResult()
        self.view_state = ViewState()
        self.coords_equ = {"ra": 0.398, "dec": 41.269}
        self.coords_horiz = {"alt": 45.0, "az": 180.0}

    def reset(self) -> None:
        """Reset state to default values."""
        self.__init__()

    def get_device_state(self, keys: list[str] | None = None) -> dict[str, Any]:
        res: dict[str, Any] = {}
        if not keys or "device" in keys:
            res["device"] = self.device.model_dump()
        if not keys or "station" in keys:
            res["station"] = self.station.model_dump()
        return res

    def get_albums(self) -> dict[str, Any]:
        myworks_path = os.path.join(MOCK_STORAGE_DIR, "MyWorks")
        folders: list[dict[str, Any]] = []
        if os.path.isdir(myworks_path):
            for entry in sorted(os.listdir(myworks_path)):
                entry_path = os.path.join(myworks_path, entry)
                if os.path.isdir(entry_path):
                    count = len(os.listdir(entry_path))
                    folders.append({"name": entry, "count": count})
        return {"list": [{"files": folders}]}

    def get_page_number(self, directory: str | None = None) -> int:
        rel_dir = directory or "MyWorks"
        target_dir = os.path.join(MOCK_STORAGE_DIR, rel_dir)
        if os.path.isdir(target_dir):
            files = os.listdir(target_dir)
            return max(1, (len(files) + 9) // 10)
        return 0

    def get_page_files(self, directory: str | None, page: int) -> list[dict[str, Any]]:
        rel_dir = directory or "MyWorks"
        target_dir = os.path.join(MOCK_STORAGE_DIR, rel_dir)
        if not os.path.isdir(target_dir):
            return []

        all_files = sorted(os.listdir(target_dir))
        start = page * 10
        page_names = all_files[start : start + 10]
        entries: list[dict[str, Any]] = []

        for fname in page_names:
            full_path = os.path.join(target_dir, fname)
            size_bytes = (
                os.path.getsize(full_path) if os.path.exists(full_path) else 4096000
            )
            entries.append(
                {
                    "name": fname,
                    "is_dir": os.path.isdir(full_path),
                    "size_k": size_bytes // 1024,
                }
            )
        return entries


# Shared singleton state across all services
telescope_state = TelescopeState()


def setup_mock_files() -> None:
    """Create mock observation folders and FITS/JPEG files for testing."""
    target = "M31"
    for sub in [target, f"{target}_sub"]:
        folder_path = os.path.join(MOCK_STORAGE_DIR, "MyWorks", sub)
        os.makedirs(folder_path, exist_ok=True)

    sub_dir = os.path.join(MOCK_STORAGE_DIR, "MyWorks", f"{target}_sub")
    fits_filename = "Light_M31_60.0s_IRCUT_20261216-000000.fit"
    fits_path = os.path.join(sub_dir, fits_filename)

    shape = (200, 200)
    data = np.random.normal(500, 20, shape).astype(np.float32)
    # Bright star peak
    data[100, 100] = 30000.0
    data[100, 101] = 20000.0
    data[101, 100] = 20000.0
    data[101, 101] = 20000.0

    if not os.path.exists(fits_path):
        hdu = fits.PrimaryHDU(data=data)
        hdu.header["BAYERPAT"] = "RGGB"
        hdu.header["EXPOSURE"] = 60.0
        hdu.writeto(fits_path, overwrite=True)
        logger.info(f"Created mock FITS file: {fits_path}")

    main_dir = os.path.join(MOCK_STORAGE_DIR, "MyWorks", target)
    stacked_fit = "DSO_Stacked_10_M31_60.0s_20261216-000000.fit"
    stacked_fit_path = os.path.join(main_dir, stacked_fit)
    if not os.path.exists(stacked_fit_path):
        hdu = fits.PrimaryHDU(data=data)
        hdu.header["BAYERPAT"] = "RGGB"
        hdu.writeto(stacked_fit_path, overwrite=True)

    stacked_jpg = "DSO_Stacked_10_M31_60.0s_20261216-000000.jpg"
    stacked_jpg_path = os.path.join(main_dir, stacked_jpg)
    if not os.path.exists(stacked_jpg_path):
        from PIL import Image

        img = Image.fromarray(np.random.randint(0, 255, (100, 100, 3), dtype=np.uint8))
        img.save(stacked_jpg_path)


# UDP Discovery Server
class DiscoveryProtocol(asyncio.DatagramProtocol):
    """Responds to scan_iscope UDP broadcast queries on port 4720."""

    def __init__(self) -> None:
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport
        logger.info(f"[UDP Discovery] Listening on port {DISCOVERY_PORT}...")

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            raw_text = data.decode("utf-8", "replace")
            probe = ScanIscopeProbe.model_validate_json(raw_text)
        except ValueError, ValidationError:
            # Ignore malformed/non-probe datagrams
            return

        reply = {
            "jsonrpc": "2.0",
            "id": probe.id,
            "method": "scan_iscope",
            "result": {
                "sn": telescope_state.device.sn,
                "product_model": telescope_state.device.product_model,
                "ssid": telescope_state.station.ssid,
                "tcp_client_num": 1,
                "connect_lock": False,
                "is_verified": telescope_state.device.is_verified,
            },
            "code": 0,
        }
        if self.transport:
            self.transport.sendto(json.dumps(reply).encode("utf-8"), addr)
            logger.info(
                f"[UDP Discovery] Probe from {addr[0]}:{addr[1]} -> replied with sn={telescope_state.device.sn} ({telescope_state.device.product_model})"
            )

    def error_received(self, exc: Exception) -> None:
        logger.error(f"[UDP Discovery] Socket error: {exc}")


# TCP JSON-RPC Control Server
async def handle_rpc_request(
    req: JSONRPCRequest, conn_context: dict[str, Any], peer: Any = None
) -> JSONRPCResponse:
    """Process a single JSON-RPC request and return a strongly-typed response."""
    method = req.method
    params = req.params
    peer_str = f"{peer[0]}:{peer[1]}" if peer else "unknown"
    logger.info(f"[TCP JSON-RPC] ({peer_str}) Method: {method}, Params: {params}")
    result: Any = "ok"
    code = 0

    if method == "get_verify_str":
        result = {"str": "mock_challenge_12345"}
    elif method == "verify_client":
        result = "ok"
    elif method == "pi_is_verified":
        result = telescope_state.device.is_verified
    elif method == "test_connection":
        result = "ok"
    elif method == "get_device_state":
        keys = params.get("keys", []) if isinstance(params, dict) else []
        result = telescope_state.get_device_state(keys)
    elif method == "get_albums":
        result = telescope_state.get_albums()
    elif method == "get_img_file_page_number":
        directory = (
            params.get("dir")
            if isinstance(params, dict)
            else (params if isinstance(params, str) else None)
        )
        conn_context["current_dir"] = directory
        result = telescope_state.get_page_number(directory)
    elif method == "get_img_file_page_name":
        page = (
            params.get("page", 0)
            if isinstance(params, dict)
            else (params if isinstance(params, int) else 0)
        )
        directory = conn_context.get("current_dir")
        result = telescope_state.get_page_files(directory, page)
    elif method == "get_setting":
        result = telescope_state.settings.model_dump()
    elif method == "set_setting":
        if isinstance(params, dict):
            updated_dict = telescope_state.settings.model_dump()
            updated_dict.update(params)
            telescope_state.settings = TelescopeSettings.model_validate(updated_dict)
        result = "ok"
    elif method == "get_user_location":
        result = [telescope_state.location.lon, telescope_state.location.lat]
    elif method == "set_user_location":
        if isinstance(params, dict):
            telescope_state.location = UserLocation.model_validate(params)
        result = "ok"
    elif method in ("scope_goto", "goto_target"):
        result = {"Event": "ScopeGoto", "state": "success", "code": 0}
    elif method in ("iscope_start_view", "iscope_start_stack"):
        telescope_state.view_state.View.state = "stacking"
        result = "ok"
    elif method in ("iscope_stop_view", "stop_view"):
        telescope_state.view_state.View.state = "stopped"
        result = "ok"
    elif method == "get_view_state":
        result = telescope_state.view_state.model_dump()
    elif method == "get_last_solve_result":
        result = telescope_state.solve_result.model_dump()
    elif method == "scope_get_equ_coord":
        result = telescope_state.coords_equ
    elif method == "scope_get_horiz_coord":
        result = telescope_state.coords_horiz
    elif method == "scope_get_ra_dec":
        result = [
            telescope_state.coords_equ["ra"],
            telescope_state.coords_equ["dec"],
            12.0,
        ]
    elif method in ("scope_move_to_horizon", "scope_park"):
        result = "ok"
    else:
        logger.warning(f"[TCP JSON-RPC] ({peer_str}) Unhandled method: {method}")
        result = "ok"

    logger.debug(f"[TCP JSON-RPC] ({peer_str}) -> Result: {result}")

    return JSONRPCResponse(
        id=req.id,
        method=method,
        result=result,
        code=code,
    )


async def tcp_client_handler(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Handles an active TCP client connection exchanging line-delimited JSON-RPC."""
    peer = writer.get_extra_info("peername")
    logger.info(f"[TCP JSON-RPC] Client connected from {peer}")
    conn_context: dict[str, Any] = {}

    try:
        while True:
            line_bytes = await reader.readline()
            if not line_bytes:
                break

            line = line_bytes.decode("utf-8", "replace").strip()
            if not line:
                continue

            try:
                req = JSONRPCRequest.model_validate_json(line)
            except (ValueError, ValidationError) as exc:
                logger.warning(
                    f"[TCP JSON-RPC] ({peer}) Malformed request: {line!r} (err: {exc})"
                )
                continue

            resp = await handle_rpc_request(req, conn_context, peer=peer)
            out_bytes = (resp.model_dump_json(exclude_none=True) + "\r\n").encode(
                "utf-8"
            )
            writer.write(out_bytes)
            await writer.drain()

    except (
        asyncio.IncompleteReadError,
        ConnectionResetError,
        BrokenPipeError,
        ConnectionAbortedError,
    ):
        pass
    except OSError as exc:
        logger.error(f"[TCP JSON-RPC] Socket error handling client {peer}: {exc}")
    finally:
        writer.close()
        await writer.wait_closed()
        logger.info(f"[TCP JSON-RPC] Client disconnected from {peer}")


# HTTP Server (FastAPI with Range-Capable StaticFiles & Mock Control Plane)
def create_http_app() -> FastAPI:
    """Builds the FastAPI application for file downloads and mock management."""
    app = FastAPI(
        title="Mock Seestar S30/S50 API",
        description="FastAPI mock server serving telescope files and mock control plane.",
        version="2.0.0",
    )

    @app.middleware("http")
    async def log_http_requests(request, call_next):
        start = time.perf_counter()
        response = await call_next(request)
        duration_ms = (time.perf_counter() - start) * 1000
        client_host = request.client.host if request.client else "unknown"
        logger.info(
            f"[HTTP Server] {client_host} - {request.method} {request.url.path} -> {response.status_code} ({duration_ms:.1f}ms)"
        )
        return response

    # --- Mock Management / Test Control Plane Endpoints ---
    @app.get("/api/mock/state", tags=["Mock Control Plane"])
    async def get_mock_state():
        """Retrieve full in-memory telescope state for test assertions."""
        return {
            "device": telescope_state.device.model_dump(),
            "station": telescope_state.station.model_dump(),
            "settings": telescope_state.settings.model_dump(),
            "location": telescope_state.location.model_dump(),
            "solve_result": telescope_state.solve_result.model_dump(),
            "view_state": telescope_state.view_state.model_dump(),
            "coords_equ": telescope_state.coords_equ,
            "coords_horiz": telescope_state.coords_horiz,
        }

    @app.post("/api/mock/reset", tags=["Mock Control Plane"])
    async def reset_mock_state():
        """Reset mock telescope state to defaults."""
        telescope_state.reset()
        return {"status": "reset_complete"}

    @app.post("/api/mock/fault/plate-solve-fail", tags=["Mock Control Plane"])
    async def inject_plate_solve_failure():
        """Simulate a plate solve failure (e.g. cloudy sky)."""
        telescope_state.solve_result = SolveResult(code=1, ra=0.0, dec=0.0)
        return {
            "status": "injected",
            "solve_result": telescope_state.solve_result.model_dump(),
        }

    @app.post("/api/mock/fault/plate-solve-success", tags=["Mock Control Plane"])
    async def inject_plate_solve_success(ra: float = 0.398, dec: float = 41.269):
        """Simulate a successful plate solve."""
        telescope_state.solve_result = SolveResult(code=0, ra=ra, dec=dec)
        return {
            "status": "injected",
            "solve_result": telescope_state.solve_result.model_dump(),
        }

    # --- Mount StaticFiles for observation downloads ---
    # Supports GET, HEAD, and HTTP Range requests (crucial for partial/large FITS reads)
    app.mount(
        "/",
        StaticFiles(directory=MOCK_STORAGE_DIR, html=False),
        name="storage",
    )

    return app


async def run_server() -> None:
    setup_mock_files()

    loop = asyncio.get_running_loop()

    # 1. Start UDP Discovery Server
    udp_transport, _ = await loop.create_datagram_endpoint(
        DiscoveryProtocol,
        local_addr=("0.0.0.0", DISCOVERY_PORT),
        reuse_port=True,
    )

    # 2. Start TCP JSON-RPC Server
    tcp_server = await asyncio.start_server(
        tcp_client_handler,
        host="0.0.0.0",
        port=JSONRPC_PORT,
        reuse_address=True,
    )
    logger.info(f"[TCP JSON-RPC] Listening on port {JSONRPC_PORT}...")

    # 3. Start FastAPI HTTP Server via Uvicorn
    http_app = create_http_app()
    uvicorn_config = uvicorn.Config(
        app=http_app,
        host="0.0.0.0",
        port=HTTP_PORT,
        log_level="warning",
        access_log=False,
    )
    http_server = uvicorn.Server(uvicorn_config)
    logger.info(f"[HTTP Server] Serving files and REST API on port {HTTP_PORT}...")

    print("\n" + "=" * 60)
    print("🚀 Mock Seestar Telescope (AsyncIO + Pydantic V2 + FastAPI)")
    print(f"  • UDP Discovery:       port {DISCOVERY_PORT}")
    print(f"  • TCP JSON-RPC:        port {JSONRPC_PORT}")
    print(f"  • HTTP Files & Admin:  port {HTTP_PORT}")
    print(f"  • Swagger UI Docs:     http://127.0.0.1:{HTTP_PORT}/docs")
    print("=" * 60 + "\n")

    # Run all servers concurrently until cancellation
    stop_event = asyncio.Event()

    def handle_signal():
        logger.info("Shutdown signal received...")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_signal)

    try:
        http_task = asyncio.create_task(http_server.serve())
        await stop_event.wait()
    finally:
        logger.info("Cleaning up servers...")
        http_server.should_exit = True
        await http_task
        tcp_server.close()
        await tcp_server.wait_closed()
        udp_transport.close()
        logger.info("Mock telescope shut down cleanly.")


def main() -> None:
    try:
        asyncio.run(run_server())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
