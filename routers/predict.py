from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request

from jobs.audit import write_prediction
from schemas.predict import PredictionRequest
from services.predict import PredictionService
from services.model_runner import ModelOverloaded, run_model_prediction


router = APIRouter()


def get_prediction_service() -> PredictionService:
    return PredictionService()


@router.post(
    "/predict",
    response_model=bool,
    responses={
        400: {
            "description": "Некорректные входные данные",
        },
        500: {
            "description": "Внутренняя ошибка предсказания",
        },
        503: {
            "description": "Модель перегружена или не успела выполнить предсказание",
        },
    },
)
async def predict(
    request: PredictionRequest,
    background_tasks: BackgroundTasks,
    http_request: Request,
    service: PredictionService = Depends(get_prediction_service),
) -> bool:
    """Return true when the ad is predicted to contain a violation."""

    try:
        result = await run_model_prediction(
            service,
            request,
            limiter=getattr(http_request.app.state, "model_limiter", None),
        )

        background_tasks.add_task(
            write_prediction,
            request.item_id,
            result,
            "/predict",
        )

        return result

    except ModelOverloaded:
        raise

    except TimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail=(
                "Model prediction timed out. "
                "Try asynchronous moderation via /async_predict."
            ),
        ) from exc

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Prediction failed",
        ) from exc