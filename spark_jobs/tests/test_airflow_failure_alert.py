import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

DAGS_PATH = str(Path(__file__).resolve().parents[2] / "airflow" / "dags")
if DAGS_PATH not in sys.path:
    sys.path.insert(0, DAGS_PATH)

from credit_card_batch_dag import telegram_failure_callback, wait_for_silver_target


class TelegramFailureAlertTests(unittest.TestCase):
    def setUp(self) -> None:
        self.context = {
            "task_instance": SimpleNamespace(
                dag_id="test_dag",
                task_id="test_task",
                log_url="http://airflow/log",
            ),
            "dag_run": SimpleNamespace(run_id="manual__test"),
        }

    def test_missing_telegram_credentials_raise_visible_configuration_error(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "TELEGRAM_BOT_TOKEN"):
                telegram_failure_callback(self.context)

    def test_sends_task_identity_and_log_link_to_telegram(self) -> None:
        response = Mock()
        response.status_code = 200
        response.json.return_value = {"ok": True}
        with (
            patch.dict(
                os.environ,
                {"TELEGRAM_BOT_TOKEN": "test-token", "TELEGRAM_CHAT_ID": "test-chat"},
                clear=True,
            ),
            patch("credit_card_batch_dag.requests.post", return_value=response) as post,
        ):
            telegram_failure_callback(self.context)

        payload = post.call_args.kwargs["json"]
        self.assertIn("DAG: test_dag", payload["text"])
        self.assertIn("Task: test_task", payload["text"])
        self.assertIn("Run: manual__test", payload["text"])
        self.assertIn("http://airflow/log", payload["text"])

    def test_http_failure_does_not_expose_bot_token(self) -> None:
        response = Mock()
        response.status_code = 401
        token = "test-secret-token"
        with (
            patch.dict(
                os.environ,
                {"TELEGRAM_BOT_TOKEN": token, "TELEGRAM_CHAT_ID": "test-chat"},
                clear=True,
            ),
            patch("credit_card_batch_dag.requests.post", return_value=response),
        ):
            with self.assertRaisesRegex(RuntimeError, "HTTP 401") as raised:
                telegram_failure_callback(self.context)

        self.assertNotIn(token, str(raised.exception))

    def test_readiness_captures_end_offsets_once_and_uses_inclusive_progress(self) -> None:
        task_instance = Mock()
        task_instance.xcom_pull.return_value = None
        context = {"ti": task_instance}
        with (
            patch("credit_card_batch_dag.get_topic_end_offsets", return_value={"0": 10}) as capture,
            patch("credit_card_batch_dag.get_streaming_progress", return_value={0: 9}),
        ):
            self.assertTrue(wait_for_silver_target(**context))

        capture.assert_called_once_with()
        task_instance.xcom_push.assert_called_once_with(
            key="target_end_offsets",
            value={"0": 10},
        )

    def test_readiness_waits_when_silver_has_not_reached_fixed_target(self) -> None:
        task_instance = Mock()
        task_instance.xcom_pull.return_value = {"0": 10}
        with patch("credit_card_batch_dag.get_streaming_progress", return_value={0: 8}):
            self.assertFalse(wait_for_silver_target(ti=task_instance))
        task_instance.xcom_push.assert_not_called()


if __name__ == "__main__":
    unittest.main()
