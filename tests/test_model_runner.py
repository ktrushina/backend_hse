import asyncio

from unittest.mock import Mock, patch

import pytest

from prometheus_client import REGISTRY

from schemas.predict import PredictionRequest
from services.model_runner import (
    ModelError,
    run_model_prediction,
)


@pytest.fixture
def prediction_request():
    return PredictionRequest(
        seller_id=1,
        is_verified_seller=True,
        item_id=1,
        name="Test item",
        description="Test description",
        category=1,
        images_qty=1,
    )


def metric_value(result):
    return REGISTRY.get_sample_value(
        "model_predictions_total",
        {"result": result},
    ) or 0.0


def test_model_prediction_success(prediction_request):
    """Successful prediction increments the correct counter."""

    service = Mock()
    service.predict.return_value = False

    before = metric_value("ok")

    with patch("config.MODEL_DELAY_MIN_S", 0):
        with patch("config.MODEL_DELAY_MAX_S", 0):
            result = asyncio.run(
                run_model_prediction(service, prediction_request)
            )

    after = metric_value("ok")

    assert result is False
    assert after - before == 1
    service.predict.assert_called_once_with(prediction_request)


def test_model_prediction_timeout(prediction_request):
    """A slow model must be interrupted by a timeout."""

    service = Mock()

    before = metric_value("timeout")

    with patch("config.MODEL_DELAY_MIN_S", 0.2):
        with patch("config.MODEL_DELAY_MAX_S", 0.2):
            with patch("config.MODEL_TIMEOUT_S", 0.01):

                with pytest.raises(TimeoutError):
                    asyncio.run(
                        run_model_prediction(
                            service,
                            prediction_request,
                        )
                    )

    after = metric_value("timeout")

    assert after - before == 1
    service.predict.assert_not_called()


def test_model_prediction_failure(prediction_request):
    """An artificial model failure increments the error counter."""

    service = Mock()

    before = metric_value("error")

    with patch("config.MODEL_DELAY_MIN_S", 0):
        with patch("config.MODEL_DELAY_MAX_S", 0):
            with patch("config.MODEL_FAILURE_RATE", 1.0):

                with pytest.raises(ModelError):
                    asyncio.run(
                        run_model_prediction(
                            service,
                            prediction_request,
                        )
                    )

    after = metric_value("error")

    assert after - before == 1
    service.predict.assert_not_called()