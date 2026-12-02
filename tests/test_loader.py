import unittest
from unittest.mock import patch, MagicMock

import loader


class TestLoader(unittest.TestCase):

    def test_valid_records(self):
        records = [{"session_key": 123}]

        loader.validate_records(records, "laps", 123)

    def test_invalid_records_type(self):
        with self.assertRaises(TypeError):
            loader.validate_records({}, "laps")

    def test_invalid_record_type(self):
        with self.assertRaises(TypeError):
            loader.validate_records([123], "laps")

    def test_wrong_session_key(self):
        with self.assertRaises(ValueError):
            loader.validate_records(
                [{"session_key": 456}],
                "laps",
                123,
            )

    def test_wrong_session_in_insert_functions(self):
        functions = [
            loader.insert_laps,
            loader.insert_pit_stops,
            loader.insert_weather,
            loader.insert_positions,
        ]

        with patch("loader.get_connection") as mock_connection:
            for function in functions:
                with self.subTest(function=function.__name__):
                    with self.assertRaises(ValueError):
                        function([{"session_key": 456}], 123)

            mock_connection.assert_not_called()

    def test_parse_rainfall(self):
        cases = [
            (0, False),
            (1, True),
            ("0", False),
            ("1", True),
            (None, None),
        ]

        for value, expected in cases:
            with self.subTest(value=value):
                self.assertIs(
                    loader.parse_rainfall(value),
                    expected,
                )

    def test_invalid_rainfall(self):
        with self.assertRaises(ValueError):
            loader.parse_rainfall("invalid")

    @patch("loader.get_connection")
    def test_empty_data_preserves_existing(self, mock_connection):
        result = loader.insert_laps([], 123)

        self.assertEqual(result, 0)
        mock_connection.assert_not_called()

    @patch("loader.get_connection")
    def test_reject_incomplete_data(self, mock_connection):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        mock_connection.return_value = connection

        cursor.fetchone.return_value = (100,)

        positions = [
            {
                "session_key": 123,
                "driver_number": 1,
                "date": "2026-01-01T12:00:00",
                "position": 1,
            }
        ]

        with self.assertRaises(ValueError):
            loader.insert_positions(positions, 123)

        # Выполняется только SELECT COUNT, без DELETE.
        self.assertEqual(cursor.execute.call_count, 1)
        connection.close.assert_called_once()

    @patch("loader.execute_batch")
    @patch("loader.get_connection")
    def test_duplicate_records(self, mock_connection, mock_batch):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        mock_connection.return_value = connection

        cursor.fetchone.return_value = (0,)

        record = {
            "session_key": 123,
            "driver_number": 1,
            "date": "2026-01-01T12:00:00",
            "position": 1,
        }

        result = loader.insert_positions(
            [record, record.copy()],
            123,
        )

        self.assertEqual(result, 1)

        inserted_rows = mock_batch.call_args.args[2]
        self.assertEqual(len(inserted_rows), 1)


if __name__ == "__main__":
    unittest.main()