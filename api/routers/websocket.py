from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect

from api.websocket.manager import ws_manager

router = APIRouter(tags=["websocket"])


@router.websocket("/ws/stream")
async def websocket_stream(
    websocket: WebSocket,
    channels: str = Query(default="all"),
) -> None:
    requested_channels = [channel.strip() for channel in channels.split(",") if channel.strip()]
    if not requested_channels:
        requested_channels = ["all"]

    await ws_manager.connect(websocket, requested_channels)
    await websocket.send_json({"type": "connected", "channels": requested_channels})

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        await ws_manager.disconnect(websocket)

