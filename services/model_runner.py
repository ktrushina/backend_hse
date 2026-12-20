"""Model execution with delays, fault injection and monitoring."""

import asyncio
import random
import time

import config

from observability.metrics import (
    MODEL_PREDICTIONS_TOTAL,
    MODEL_PREDICTION_DURATION,
    MODEL_IN_FLIGHT,
    MODEL_REJECTED_TOTAL,
)

from schemas.predict import PredictionRequest
from services.predict import PredictionService


class ModelError(Exception):
    """Simulated model failure."""


class ModelOverloaded(Exception):
    """The model could not accept another request before the queue deadline."""


async def run_model_prediction(
    service: PredictionService,
    request: PredictionRequest,
    *,
    limiter: asyncio.Semaphore | None = None,
) -> bool:
    """Run model inference with timeout and metrics."""

    if limiter is not None:
        try:
            async with asyncio.timeout(config.MODEL_QUEUE_TIMEOUT_S):
                await limiter.acquire()
        except TimeoutError as exc:
            MODEL_REJECTED_TOTAL.inc()
            raise ModelOverloaded from exc

    MODEL_IN_FLIGHT.inc()
    start_time = time.perf_counter()
    inference = None

    def release_slot(completed=None):
        if completed is not None and not completed.cancelled():
            completed.exception()
        MODEL_IN_FLIGHT.dec()
        if limiter is not None:
            limiter.release()

    try:
        async with asyncio.timeout(config.MODEL_TIMEOUT_S):

            # Simulate model inference latency.
            delay = random.uniform(
                config.MODEL_DELAY_MIN_S,
                config.MODEL_DELAY_MAX_S,
            )

            await asyncio.sleep(delay)

            # Simulate model failures for reliability testing.
            if random.random() < config.MODEL_FAILURE_RATE:
                raise ModelError("Simulated model failure")

            # Run synchronous inference without blocking the event loop.
            inference = asyncio.create_task(asyncio.to_thread(service.predict, request))
            result = await asyncio.shield(inference)

        # Count successful predictions by their result.
        result_label = "violation" if result else "ok"

        MODEL_PREDICTIONS_TOTAL.labels(
            result=result_label,
        ).inc()

        return result

    except TimeoutError:
        MODEL_PREDICTIONS_TOTAL.labels(
            result="timeout",
        ).inc()
        raise

    except Exception:
        MODEL_PREDICTIONS_TOTAL.labels(
            result="error",
        ).inc()
        raise

    finally:
        duration = time.perf_counter() - start_time

        MODEL_PREDICTION_DURATION.observe(duration)
        # A timed-out HTTP request cannot stop a thread already running inference.
        if inference is not None and not inference.done():
            inference.add_done_callback(release_slot)
        else:
            release_slot(inference)
