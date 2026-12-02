"""
extractor.py — забирает данные из OpenF1 API.
"""

import logging
import time
from typing import Any

import requests


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)

BASE_URL = "https://api.openf1.org/v1"

MAX_RETRIES = 3
REQUEST_TIMEOUT_SECONDS = 30
SUCCESS_REQUEST_DELAY_SECONDS = 3.0



def fetch(
    endpoint: str,
    params: dict[str, Any] | None = None,
    allow_not_found: bool = False,
) -> list[dict[str, Any]]:
    """Выполняет запрос к OpenF1 API с обработкой ошибок."""

    url = f"{BASE_URL}/{endpoint}"

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(
                url,
                params=params,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )

            response.raise_for_status()

            data = response.json()

            if not isinstance(data, list) or not all(
                isinstance(item, dict) for item in data
            ):
                raise RuntimeError(
                    f"GET /{endpoint} вернул некорректную структуру данных"
                )

            logger.info(
                "GET /%s → %s записей, параметры: %s",
                endpoint,
                len(data),
                params,
            )

            time.sleep(SUCCESS_REQUEST_DELAY_SECONDS)

            return data

        except requests.exceptions.JSONDecodeError as error:
            raise RuntimeError(
                f"Некорректный JSON в ответе GET /{endpoint}. "
                f"Параметры: {params}"
            ) from error

        except requests.exceptions.HTTPError as error:
            status_code = (
                error.response.status_code
                if error.response is not None
                else None
            )

            if status_code == 404 and allow_not_found:
                logger.warning(
                    "GET /%s → данные не найдены (404), параметры: %s",
                    endpoint,
                    params,
                )
                time.sleep(SUCCESS_REQUEST_DELAY_SECONDS)
                return []

            # Повторяем запрос только при временных ошибках.
            if status_code not in (408, 429, 500, 502, 503, 504):
                raise RuntimeError(
                    f"GET /{endpoint}: HTTP {status_code}. "
                    f"Параметры: {params}"
                ) from error

            if attempt == MAX_RETRIES:
                raise RuntimeError(
                    f"GET /{endpoint}: HTTP {status_code}. "
                    f"Исчерпаны все попытки. Параметры: {params}"
                ) from error

            if status_code == 429:
                retry_after = error.response.headers.get("Retry-After", "")

                retry_delay = (
                    int(retry_after)
                    if retry_after.isdigit()
                    else 15 * attempt
                )
            else:
                retry_delay = 2 ** (attempt - 1)

            logger.warning(
                "Попытка %s/%s для GET /%s не удалась. "
                "HTTP %s. Повтор через %s сек.",
                attempt,
                MAX_RETRIES,
                endpoint,
                status_code,
                retry_delay,
            )

            time.sleep(retry_delay)

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as error:

            if attempt == MAX_RETRIES:
                raise RuntimeError(
                    f"GET /{endpoint}: ошибка соединения. "
                    f"Исчерпаны все попытки. Параметры: {params}"
                ) from error

            retry_delay = 2 ** (attempt - 1)

            logger.warning(
                "Попытка %s/%s для GET /%s не удалась: %s. "
                "Повтор через %s сек.",
                attempt,
                MAX_RETRIES,
                endpoint,
                error,
                retry_delay,
            )

            time.sleep(retry_delay)

        except requests.exceptions.RequestException as error:
            raise RuntimeError(
                f"Ошибка запроса GET /{endpoint}. "
                f"Параметры: {params}"
            ) from error

    raise RuntimeError(
        f"Не удалось получить данные из GET /{endpoint}"
    )


def get_sessions(year: int) -> list[dict[str, Any]]:
    """Возвращает все сессии за указанный год."""
    return fetch("sessions", {"year": year})


def get_drivers(session_key: int) -> list[dict[str, Any]]:
    """
    Возвращает пилотов конкретной сессии.

    Для отдельных сессий OpenF1 может не содержать данные о пилотах.
    В таком случае возвращается пустой список.
    """
    return fetch(
        "drivers",
        {"session_key": session_key},
        allow_not_found=True,
    )


def get_laps(session_key: int) -> list[dict[str, Any]]:
    """
    Возвращает данные о кругах конкретной сессии.

    Для отдельных сессий OpenF1 может не содержать данные о кругах.
    В таком случае возвращается пустой список.
    """
    return fetch(
        "laps",
        {"session_key": session_key},
        allow_not_found=True,
    )


def get_pit_stops(session_key: int) -> list[dict[str, Any]]:
    """
    Возвращает данные о пит-стопах конкретной сессии.

    Для сессий без пит-стопов OpenF1 может вернуть 404.
    В таком случае возвращается пустой список.
    """
    return fetch(
        "pit",
        {"session_key": session_key},
        allow_not_found=True,
    )


def get_weather(session_key: int) -> list[dict[str, Any]]:
    """Возвращает погодные данные конкретной сессии."""
    return fetch(
        "weather",
        {"session_key": session_key},
        allow_not_found=True,
    )


def get_positions(session_key: int) -> list[dict[str, Any]]:
    """
    Возвращает историю позиций пилотов конкретной сессии.

    Для отдельных сессий OpenF1 может не содержать данные о позициях.
    В таком случае возвращается пустой список.
    """
    return fetch(
        "position",
        {"session_key": session_key},
        allow_not_found=True,
    )