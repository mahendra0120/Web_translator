import asyncio
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta, UTC
import os
from typing import List, Union

from dotenv import load_dotenv
from openai import AsyncOpenAI, RateLimitError, APIConnectionError, APITimeoutError
from sqlalchemy.exc import SQLAlchemyError

from database import get_db
from events import translation_bus
from models import TranslationRequest, TranslationResult, IndividualTranslations

load_dotenv(override=True)
logger = logging.getLogger(__name__)

rq_key = os.getenv("requesty_api")
rq_base = os.getenv("requesty_base")
rq_client = AsyncOpenAI(
    base_url=rq_base,
    api_key=rq_key,
    max_retries=3,
    timeout=60.0,
)

# Adjust to 1 if the provider strictly allows 1 concurrent stream on your plan.
TRANSLATION_SEMAPHORE = asyncio.Semaphore(2)


async def translate_text_streaming(request_id: int, text: str, language: str) -> str:
    """Stream LLM tokens; publish each character over the event bus for live UI."""
    stream = None
    for attempt in range(4):
        try:
            stream = await rq_client.chat.completions.create(
                model="gemma-4-31b-it",
                messages=[
                    {
                        "role": "system",
                        "content": f"You are a helpful assistant that translates every text whatever user has typed into {language}",
                    },
                    {"role": "user", "content": text},
                ],
                stream=True,
            )
            break
        except (RateLimitError, APIConnectionError, APITimeoutError):
            if attempt == 3:
                raise
            delay = 2 * (2 ** attempt)  # 2s, 4s, 8s
            logger.warning("Transient LLM error for %s; retrying in %ss", language, delay)
            await asyncio.sleep(delay)

    parts: list[str] = []
    async for chunk in stream:
        if not chunk.choices:
            continue
        delta = chunk.choices[0].delta.content or ""
        if not delta:
            continue
        parts.append(delta)
        for char in delta:
            await translation_bus.publish(
                request_id,
                {
                    "type": "token",
                    "request_id": request_id,
                    "language": language,
                    "delta": char,
                },
            )

    return "".join(parts).strip()


async def _save_translation_with_retry(
    request_id: int, language: str, translated_text: str, retries: int = 3
) -> int | None:
    """Persist one translation with backoff if the DB connection briefly drops."""
    for attempt in range(retries):
        try:
            with contextmanager(get_db)() as session:
                translation_result = TranslationResult(
                    request_id=request_id,
                    languages=language,
                    translated_text=translated_text,
                )
                individual_translation = IndividualTranslations(
                    request_id=request_id,
                    translated_text=translated_text,
                )
                session.add(translation_result)
                session.add(individual_translation)
                session.commit()
                session.refresh(translation_result)
                return translation_result.id
        except SQLAlchemyError:
            if attempt == retries - 1:
                logger.exception(
                    "DB save failed after retries for language=%s request_id=%s",
                    language,
                    request_id,
                )
                return None
            delay = 2 * (2 ** attempt)
            logger.warning("DB save failed for %s; retrying in %ss", language, delay)
            await asyncio.sleep(delay)
    return None


async def _mark_request_status_with_retry(
    request_id: int, status: str, retries: int = 3
) -> bool:
    """Update the parent request status with backoff if the DB is briefly unreachable."""
    for attempt in range(retries):
        try:
            with contextmanager(get_db)() as session:
                request = (
                    session.query(TranslationRequest)
                    .filter(TranslationRequest.id == request_id)
                    .first()
                )
                if request:
                    request.status = status
                    request.updated_at = datetime.now(UTC)
                    session.add(request)
                    session.commit()
                return True
        except SQLAlchemyError:
            if attempt == retries - 1:
                logger.exception("Failed to update status for request_id=%s", request_id)
                return False
            delay = 2 * (2 ** attempt)
            logger.warning("DB status update failed for %s; retrying in %ss", request_id, delay)
            await asyncio.sleep(delay)
    return False


async def process_translations(request_id: int, text: str, languages: Union[str, List[str]]):
    """Background worker: streams languages concurrently, then persists valid results to SQL."""
    if isinstance(languages, str):
        language_list = [lang.strip() for lang in languages.split(",") if lang.strip()]
    else:
        language_list = languages

    total = len(language_list)
    completed_count = 0
    failed_count = 0

    await translation_bus.publish(
        request_id,
        {
            "type": "status",
            "request_id": request_id,
            "status": "in progress",
            "completed": 0,
            "total": total,
        },
    )

    async def translate_one(index: int, language: str) -> None:
        nonlocal completed_count, failed_count

        await translation_bus.publish(
            request_id,
            {
                "type": "language_start",
                "request_id": request_id,
                "language": language,
                "completed": completed_count,
                "total": total,
            },
        )

        # Small stagger avoids burst 429s while keeping streams concurrent.
        if index > 0:
            await asyncio.sleep(index * 0.4)

        try:
            async with TRANSLATION_SEMAPHORE:
                translated_text = await translate_text_streaming(request_id, text, language)
        except Exception as exc:
            failed_count += 1
            logger.exception("Translation failed for language=%s request_id=%s", language, request_id)
            await translation_bus.publish(
                request_id,
                {
                    "type": "language_error",
                    "request_id": request_id,
                    "language": language,
                    "detail": str(exc),
                },
            )
            return

        result_id = await _save_translation_with_retry(request_id, language, translated_text)

        completed_count += 1
        await translation_bus.publish(
            request_id,
            {
                "type": "translation",
                "request_id": request_id,
                "result_id": result_id,
                "language": language,
                "translated_text": translated_text,
                "completed": completed_count,
                "total": total,
            },
        )

    await asyncio.gather(
        *(translate_one(idx, lang) for idx, lang in enumerate(language_list)),
        return_exceptions=True,
    )

    if failed_count == 0:
        final_status = "completed"
    elif completed_count > 0:
        final_status = "partial"
    else:
        final_status = "failed"

    saved_status = await _mark_request_status_with_retry(request_id, final_status)
    if saved_status:
        await translation_bus.publish(
            request_id,
            {
                "type": "completed",
                "request_id": request_id,
                "status": final_status,
                "completed": completed_count,
                "total": total,
            },
        )
    else:
        await translation_bus.publish(
            request_id,
            {
                "type": "stream_error",
                "detail": "Database unavailable while saving final status.",
            },
        )


def cleanup_expired_requests(max_age_hours: int = 1) -> None:
    """Delete translation requests and child rows older than max_age_hours."""
    cutoff = datetime.now(UTC) - timedelta(hours=max_age_hours)
    with contextmanager(get_db)() as session:
        expired_ids = [
            row[0]
            for row in session.query(TranslationRequest.id)
            .filter(TranslationRequest.created_at < cutoff)
            .all()
        ]
        if not expired_ids:
            return
        session.query(TranslationResult).filter(
            TranslationResult.request_id.in_(expired_ids)
        ).delete(synchronize_session=False)
        session.query(IndividualTranslations).filter(
            IndividualTranslations.request_id.in_(expired_ids)
        ).delete(synchronize_session=False)
        session.query(TranslationRequest).filter(
            TranslationRequest.id.in_(expired_ids)
        ).delete(synchronize_session=False)
        session.commit()


def cleanup_translation_request(request_id: int) -> None:
    """Remove a finished request and its rows so later traffic stays fast."""
    with contextmanager(get_db)() as session:
        session.query(TranslationResult).filter(
            TranslationResult.request_id == request_id
        ).delete(synchronize_session=False)
        session.query(IndividualTranslations).filter(
            IndividualTranslations.request_id == request_id
        ).delete(synchronize_session=False)
        session.query(TranslationRequest).filter(
            TranslationRequest.id == request_id
        ).delete(synchronize_session=False)
        session.commit()