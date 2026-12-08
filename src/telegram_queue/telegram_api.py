from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


class TelegramAPIError(RuntimeError):
    def __init__(self, status: int | None, description: str) -> None:
        super().__init__(description)
        self.status = status
        self.description = description


class TelegramClient:
    """Minimal standard-library Telegram Bot API client.

    The token is used only to build request URLs and is never logged.
    """

    def __init__(self, token: str, *, timeout_seconds: float = 35.0) -> None:
        if not token:
            raise ValueError("token is required")
        self._base_url = f"https://api.telegram.org/bot{token}"
        self._timeout_seconds = timeout_seconds

    def call(self, method: str, payload: dict[str, Any]) -> Any:
        request = urllib.request.Request(
            f"{self._base_url}/{method}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(
                request, timeout=self._timeout_seconds
            ) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read().decode("utf-8"))
                description = str(body.get("description") or exc.reason)
            except Exception:
                description = str(exc.reason)
            raise TelegramAPIError(exc.code, description) from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TelegramAPIError(None, f"network error: {type(exc).__name__}") from None

        if not body.get("ok"):
            raise TelegramAPIError(
                int(body.get("error_code") or 0) or None,
                str(body.get("description") or "Telegram API error"),
            )
        return body.get("result")

    def get_updates(self, *, offset: int, timeout: int) -> list[dict[str, Any]]:
        result = self.call(
            "getUpdates",
            {
                "offset": offset,
                "timeout": timeout,
                "allowed_updates": ["message"],
            },
        )
        return result if isinstance(result, list) else []

    def send_message(self, chat_id: int, text: str) -> Any:
        return self.call("sendMessage", {"chat_id": chat_id, "text": text})

    def send_chat_action(self, chat_id: int, action: str = "typing") -> Any:
        return self.call("sendChatAction", {"chat_id": chat_id, "action": action})
