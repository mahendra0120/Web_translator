from fastapi import FastAPI, BackgroundTasks, HTTPException, Request, Depends
from fastapi.responses import HTMLResponse, EventSourceResponse
from fastapi.sse import ServerSentEvent
from fastapi.middleware.cors import CORSMiddleware
from fastapi.templating import Jinja2Templates
import schemas
import asyncio
import logging
from utils import process_translations, cleanup_expired_requests
from models import TranslationRequest, TranslationResult
from database import Base, engine, get_db, SessionLocal
from events import translation_bus
from sqlalchemy.orm import Session


Base.metadata.create_all(bind=engine)
app = FastAPI()

logging.basicConfig(level=logging.INFO)

# enable CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Setup for Jinja2 templates
templates = Jinja2Templates(directory="templates")

TERMINAL_STATUSES = {"completed", "partial", "failed"}


@app.get("/index", response_class=HTMLResponse)
async def read_index(request: Request):
    return templates.TemplateResponse(request, "index.html")


@app.post("/translate")
async def translate(
    request: schemas.TranslationRequestSchema,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    request_data = TranslationRequest(
        text=request.text,
        languages=request.languages,
    )
    db.add(request_data)
    db.commit()
    db.refresh(request_data)

    # Work continues in the background even if the client disconnects.
    background_tasks.add_task(
        process_translations,
        request_data.id,
        request.text,
        request.languages,
    )
    background_tasks.add_task(cleanup_expired_requests, 1)

    return {
        "id": request_data.id,
        "status": request_data.status,
        "stream_url": f"/translate/{request_data.id}/stream",
        "results_url": f"/translate/{request_data.id}",
    }


@app.get("/translate/{request_id}/stream", response_class=EventSourceResponse)
async def stream_translation_progress(request_id: int, request: Request):
    """
    Hybrid streaming: subscribe to live progress while the background worker
    writes to the DB. Replays persisted results first so reconnects catch up.
    """
    queue = translation_bus.subscribe(request_id)
    seen_result_ids: set[int] = set()

    try:
        # Catch up from DB (works after reconnect / if pub/sub was missed).
        db = SessionLocal()
        try:
            request_obj = (
                db.query(TranslationRequest)
                .filter(TranslationRequest.id == request_id)
                .first()
            )
            if not request_obj:
                yield ServerSentEvent(
                    event="stream_error",
                    data={"detail": "Request not found"},
                )
                return

            languages = [
                lang.strip()
                for lang in request_obj.languages.split(",")
                if lang.strip()
            ]
            total = len(languages)
            existing = (
                db.query(TranslationResult)
                .filter(TranslationResult.request_id == request_id)
                .order_by(TranslationResult.id.asc())
                .all()
            )

            yield ServerSentEvent(
                event="status",
                data={
                    "request_id": request_id,
                    "status": request_obj.status,
                    "completed": len(existing),
                    "total": total,
                },
            )

            for result in existing:
                seen_result_ids.add(result.id)
                yield ServerSentEvent(
                    event="translation",
                    id=str(result.id),
                    data={
                        "request_id": request_id,
                        "result_id": result.id,
                        "language": result.languages,
                        "translated_text": result.translated_text,
                        "completed": len(seen_result_ids),
                        "total": total,
                    },
                )

            if request_obj.status in TERMINAL_STATUSES:
                yield ServerSentEvent(
                    event="completed",
                    data={
                        "request_id": request_id,
                        "status": request_obj.status,
                        "completed": len(existing),
                        "total": total,
                    },
                )
                return
        finally:
            db.close()

        # Live updates from the background worker (+ periodic DB poll).
        while True:
            if await request.is_disconnected():
                break

            try:
                event = await asyncio.wait_for(queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                # Fallback poll: pick up rows if a pub/sub event was missed.
                db = SessionLocal()
                try:
                    request_obj = (
                        db.query(TranslationRequest)
                        .filter(TranslationRequest.id == request_id)
                        .first()
                    )
                    if not request_obj:
                        yield ServerSentEvent(
                            event="stream_error",
                            data={"detail": "Request not found"},
                        )
                        break

                    languages = [
                        lang.strip()
                        for lang in request_obj.languages.split(",")
                        if lang.strip()
                    ]
                    total = len(languages)
                    results_query = db.query(TranslationResult).filter(
                        TranslationResult.request_id == request_id
                    )
                    if seen_result_ids:
                        results_query = results_query.filter(
                            TranslationResult.id.notin_(seen_result_ids)
                        )
                    new_results = results_query.order_by(TranslationResult.id.asc()).all()

                    for result in new_results:
                        seen_result_ids.add(result.id)
                        yield ServerSentEvent(
                            event="translation",
                            id=str(result.id),
                            data={
                                "request_id": request_id,
                                "result_id": result.id,
                                "language": result.languages,
                                "translated_text": result.translated_text,
                                "completed": len(seen_result_ids),
                                "total": total,
                            },
                        )

                    if request_obj.status in TERMINAL_STATUSES:
                        yield ServerSentEvent(
                            event="completed",
                            data={
                                "request_id": request_id,
                                "status": request_obj.status,
                                "completed": len(seen_result_ids),
                                "total": total,
                            },
                        )
                        break

                    # Keep-alive so proxies do not close idle streams.
                    yield ServerSentEvent(comment="keepalive")
                finally:
                    db.close()
                continue

            event_type = event.get("type", "message")
            if event_type == "translation":
                result_id = event.get("result_id")
                if result_id in seen_result_ids:
                    continue
                if result_id is not None:
                    seen_result_ids.add(result_id)

            yield ServerSentEvent(
                event=event_type,
                id=str(event["result_id"]) if event.get("result_id") else None,
                data={k: v for k, v in event.items() if k != "type"},
            )

            if event_type in {"completed", "stream_error", "error"}:
                break
    finally:
        translation_bus.unsubscribe(request_id, queue)


@app.get("/translate/{request_id}")
async def get_translation_status(
    request_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    """HTML poll / results fallback when the client is not on the SSE stream."""
    request_obj = (
        db.query(TranslationRequest)
        .filter(TranslationRequest.id == request_id)
        .first()
    )
    if not request_obj:
        raise HTTPException(status_code=404, detail="Request not found")
    if request_obj.status == "in progress":
        return templates.TemplateResponse(
            request,
            "pending.html",
            {"request_id": request_id},
        )
    translations = (
        db.query(TranslationResult)
        .filter(TranslationResult.request_id == request_id)
        .all()
    )
    requested_languages = [
        lang.strip()
        for lang in request_obj.languages.split(",")
        if lang.strip()
    ]
    saved_languages = {t.languages for t in translations}
    missing_languages = [
        lang for lang in requested_languages if lang not in saved_languages
    ]
    translation_payload = [
        {"languages": t.languages, "translated_text": t.translated_text}
        for t in translations
    ]
    return templates.TemplateResponse(
        request,
        "results.html",
        {
            "translations": translation_payload,
            "missing_languages": missing_languages,
            "status": request_obj.status,
        },
    )