import json
import logging
import asyncio
import random
import time
from datetime import UTC, datetime

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import select, text

from app.api.schemas import TransferQuoteRequest
from app.core.config import settings
from app.db.models import Booking, Tariff
from app.db.session import SessionLocal
from app.services.quotes import calculate_quote

logger = logging.getLogger(__name__)


class BookCommand(TransferQuoteRequest):
    compositeBookingId: int = Field(strict=True, gt=0, le=2**63 - 1)
    tariff_id: int = Field(strict=True, gt=0, le=2**63 - 1)


class CancelCommand(BaseModel):
    compositeBookingId: int = Field(strict=True, gt=0, le=2**63 - 1)
    bookingId: int = Field(strict=True, gt=0, le=2**63 - 1)


def _booking_result(command: BookCommand) -> dict:
    with SessionLocal() as db:
        db.execute(text("SELECT pg_advisory_xact_lock(CAST(:id AS bigint))"), {"id": command.compositeBookingId})
        result = {"compositeBookingId": command.compositeBookingId, "bookingId": 0,
                  "tariff_id": command.tariff_id, "start_datetime": command.start_datetime.isoformat(),
                  "calculated_price": 0.0, "bookingStatus": "REJECTED"}
        prior = db.scalar(select(Booking).where(
            Booking.composite_booking_id == command.compositeBookingId))
        if prior:
            if any(getattr(prior, name) != value for name, value in
                   command.model_dump(exclude={"compositeBookingId"}).items()):
                return {**result, "rejectionReason": "Booking payload differs from the original command"}
            if prior.booking_status != "CONFIRMED":
                return {**result, "rejectionReason": "Booking is no longer confirmed"}
            return {"compositeBookingId": command.compositeBookingId, "bookingId": prior.id,
                    "tariff_id": prior.tariff_id, "start_datetime": prior.start_datetime.isoformat(),
                    "calculated_price": float(prior.calculated_price), "bookingStatus": prior.booking_status,
                    "created_at": prior.created_at.isoformat() if prior.created_at else None}

        if command.start_datetime.astimezone(UTC).date() < datetime.now(UTC).date():
            return {**result, "rejectionReason": "Trip date is in the past"}
        tariff = db.get(Tariff, command.tariff_id)
        if tariff is None:
            result["rejectionReason"] = "Тариф не найден"
            return result
        request = TransferQuoteRequest(**command.model_dump(exclude={"compositeBookingId", "tariff_id"}))
        quote = calculate_quote(db, request)
        selected = next((item for item in quote.tariffs if item.tariff_id == command.tariff_id), None)
        if selected is None:
            result["rejectionReason"] = "Тариф недоступен для всего маршрута"
            return result
        booking = Booking(tariff_id=command.tariff_id, composite_booking_id=command.compositeBookingId,
                          start_datetime=command.start_datetime, start_latitude=command.start_latitude,
                          start_longitude=command.start_longitude, end_latitude=command.end_latitude,
                          end_longitude=command.end_longitude, calculated_price=selected.calculated_price,
                          currency=selected.currency, booking_status="CONFIRMED")
        db.add(booking)
        db.commit()
        db.refresh(booking)
        result.update(bookingId=booking.id, calculated_price=float(booking.calculated_price),
                      bookingStatus="CONFIRMED", created_at=booking.created_at.isoformat())
        return result


def _cancellation_result(command: CancelCommand) -> dict:
    result = {"compositeBookingId": command.compositeBookingId, "bookingId": command.bookingId,
              "cancellationStatus": "REJECTED"}
    with SessionLocal() as db:
        db.execute(text("SELECT pg_advisory_xact_lock(CAST(:id AS bigint))"), {"id": command.compositeBookingId})
        booking = db.get(Booking, command.bookingId)
        if booking is None:
            result["rejectionReason"] = "Бронирование не найдено"
        elif booking.composite_booking_id != command.compositeBookingId:
            result["rejectionReason"] = "Идентификатор общей операции не совпадает"
        elif booking.booking_status == "CANCELLED":
            result["cancellationStatus"] = "CANCELLED"
        elif booking.booking_status != "CONFIRMED":
            result["rejectionReason"] = "Отменить можно только подтвержденное бронирование"
        else:
            booking.booking_status = "CANCELLED"
            db.commit()
            result["cancellationStatus"] = "CANCELLED"
    return result


async def _run_worker_session() -> None:
    security = {"security_protocol": settings.kafka_security_protocol}
    if settings.kafka_sasl_mechanism:
        security.update(sasl_mechanism=settings.kafka_sasl_mechanism,
                        sasl_plain_username=settings.kafka_sasl_username,
                        sasl_plain_password=settings.kafka_sasl_password)
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        request_timeout_ms=15000,
        max_request_size=1048576,
        acks="all",
        **security
    )
    consumer = AIOKafkaConsumer(settings.kafka_booking_topic, settings.kafka_cancel_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers, group_id=settings.kafka_group_id,
        enable_auto_commit=False, auto_offset_reset="earliest", **security)
    producer_started = False
    consumer_started = False
    try:
        await producer.start()
        producer_started = True
        await consumer.start()
        consumer_started = True
        logger.info("Connected to Kafka at %s", settings.kafka_bootstrap_servers)
        async for message in consumer:
            offset = {TopicPartition(message.topic, message.partition): message.offset + 1}
            booking = message.topic == settings.kafka_booking_topic
            try:
                command = (BookCommand if booking else CancelCommand).model_validate_json(message.value)
            except ValidationError:
                logger.warning("Invalid Kafka command %s:%s:%s", message.topic, message.partition, message.offset)
                await consumer.commit(offset)
                continue
            topic = settings.kafka_status_topic if booking else settings.kafka_cancellation_result_topic
            result = await asyncio.to_thread(_booking_result if booking else _cancellation_result, command)
            await asyncio.sleep(random.uniform(1, 3))
            await producer.send_and_wait(topic, json.dumps(result).encode(), key=str(command.compositeBookingId).encode())
            await consumer.commit(offset)
    finally:
        try:
            if consumer_started:
                await consumer.stop()
        finally:
            if producer_started:
                await producer.stop()


async def run_kafka_worker() -> None:
    """Keep Kafka processing alive and reconnect with capped exponential backoff."""
    retry_delay = 1
    while True:
        session_started = time.monotonic()
        try:
            await _run_worker_session()
            logger.warning("Kafka worker session ended; reconnecting")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Kafka worker disconnected; reconnecting in %s seconds", retry_delay)

        if time.monotonic() - session_started >= 60:
            retry_delay = 1
        await asyncio.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, 30)
