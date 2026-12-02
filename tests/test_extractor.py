import unittest
from unittest.mock import patch, Mock

import requests
import extractor


class TestExtractor(unittest.TestCase):

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_successful_request(self, mock_get, mock_sleep):
        response = Mock()
        response.json.return_value = [{"session_key": 123}]
        mock_get.return_value = response

        result = extractor.fetch("sessions")

        self.assertEqual(result, [{"session_key": 123}])
        mock_get.assert_called_once()

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_empty_response(self, mock_get, mock_sleep):
        response = Mock()
        response.json.return_value = []
        mock_get.return_value = response

        self.assertEqual(extractor.fetch("laps"), [])

    @patch("extractor.requests.get")
    def test_invalid_response(self, mock_get):
        response = Mock()
        response.json.return_value = {"error": "invalid"}
        mock_get.return_value = response

        with self.assertRaises(RuntimeError):
            extractor.fetch("sessions")

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_retry_after_timeout(self, mock_get, mock_sleep):
        response = Mock()
        response.json.return_value = [{"session_key": 123}]

        mock_get.side_effect = [
            requests.exceptions.Timeout(),
            response,
        ]

        result = extractor.fetch("sessions")

        self.assertEqual(result, [{"session_key": 123}])
        self.assertEqual(mock_get.call_count, 2)

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_retry_limit(self, mock_get, mock_sleep):
        mock_get.side_effect = requests.exceptions.Timeout()

        with self.assertRaises(RuntimeError):
            extractor.fetch("sessions")

        self.assertEqual(
            mock_get.call_count,
            extractor.MAX_RETRIES,
        )

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_allowed_404(self, mock_get, mock_sleep):
        response = requests.Response()
        response.status_code = 404
        mock_get.return_value = response

        result = extractor.fetch(
            "laps",
            allow_not_found=True,
        )

        self.assertEqual(result, [])
        mock_get.assert_called_once()

    @patch("extractor.time.sleep")
    @patch("extractor.requests.get")
    def test_disallowed_404(self, mock_get, mock_sleep):
        response = requests.Response()
        response.status_code = 404
        mock_get.return_value = response

        with self.assertRaises(RuntimeError):
            extractor.fetch("sessions")

        mock_get.assert_called_once()


if __name__ == "__main__":
    unittest.main()