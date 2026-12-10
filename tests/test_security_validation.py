import base64
import json
import os
import unittest
from unittest.mock import MagicMock, patch

from cf.main import (
    GaExportedNestedDataStorage,
    InputValidator,
    validate_dataset,
    validate_date_shard,
    validate_flat_table,
    validate_gcp_project,
    validate_table_type,
)
from cfconfigbuilder.main import (
    FlattenerDatasetConfigStorage as ConfigBuilderStorage,
)
from cfconfigbuilderps.main import (
    FlattenerDatasetConfigStorage as ConfigBuilderPsStorage,
)
from cfintraday.main import InputValidatorIntraday as IntradaySchedulerValidator
from cfintradaysqlview.main import (
    InputValidatorIntraday as IntradayViewValidator,
    IntradaySQLView,
)


def _encode_pubsub(payload):
    return {
        "data": base64.b64encode(json.dumps(payload).encode("utf-8")),
    }


def _mock_storage_client(config_dict):
    client = MagicMock()
    blob = MagicMock()
    blob.download_as_text.return_value = json.dumps(config_dict)
    client.bucket.return_value.blob.return_value = blob
    return client, blob


class TestSecurityValidation(unittest.TestCase):
    def setUp(self):
        self._orig_bucket = os.environ.get("CONFIG_BUCKET_NAME")
        self._orig_filename = os.environ.get("CONFIG_FILENAME")
        os.environ["CONFIG_BUCKET_NAME"] = "test-config-bucket"
        os.environ["CONFIG_FILENAME"] = "config_datasets.json"

    def tearDown(self):
        if self._orig_bucket is None:
            os.environ.pop("CONFIG_BUCKET_NAME", None)
        else:
            os.environ["CONFIG_BUCKET_NAME"] = self._orig_bucket
        if self._orig_filename is None:
            os.environ.pop("CONFIG_FILENAME", None)
        else:
            os.environ["CONFIG_FILENAME"] = self._orig_filename

    def test_valid_identifiers(self):
        self.assertEqual(validate_gcp_project("my-gcp-project-123"), "my-gcp-project-123")
        self.assertEqual(validate_gcp_project("example.com:my-project"), "example.com:my-project")
        self.assertEqual(validate_dataset("analytics_123456789"), "analytics_123456789")
        self.assertEqual(validate_date_shard("20250113"), "20250113")
        for table_type in ("events", "events_intraday", "users", "pseudonymous_users"):
            self.assertEqual(validate_table_type(table_type), table_type)
        self.assertEqual(validate_flat_table("flat_events"), "flat_events")

    def test_rejects_sql_injection_identifiers(self):
        for bad_project in (
            "proj`; DROP TABLE x;--",
            "YOUR_GCP_PROJECT_ID",
            "-starts-with-dash",
            "ends-with-dash-",
            "a" * 31,
            "short",
            "proj/../../etc",
            "",
        ):
            with self.assertRaises(ValueError):
                validate_gcp_project(bad_project)

        for bad_dataset in (
            "analytics_123`; DROP TABLE x;--",
            "dataset-with-hyphen",
            "dataset.with.dot",
            "dataset with space",
            "",
        ):
            with self.assertRaises(ValueError):
                validate_dataset(bad_dataset)

        for bad_table_type in (
            "users`; DROP TABLE x;--",
            "users_injected",
            "events_extra",
            "other_table",
            "",
        ):
            with self.assertRaises(ValueError):
                validate_table_type(bad_table_type)

        for bad_shard in ("2025011", "20250113; DROP", "19990101", ""):
            with self.assertRaises(ValueError):
                validate_date_shard(bad_shard)

        with self.assertRaises(ValueError):
            validate_flat_table("flat_events`; DROP TABLE x;--")

    def test_cf_extract_values_and_in_memory_config_load(self):
        config = {
            "analytics_123456789": {
                "tables_to_flatten": ["events", "event_params", "users", "pseudo_users"]
            }
        }
        client, blob = _mock_storage_client(config)
        for table_type in ("events", "events_intraday", "users", "pseudonymous_users"):
            event = _encode_pubsub(
                {
                    "protoPayload": {
                        "resourceName": f"projects/my-gcp-project/datasets/analytics_123456789/tables/{table_type}_20250113"
                    }
                }
            )
            with patch("cf.main.storage.Client", return_value=client):
                iv = InputValidator(event)
            self.assertEqual(iv.gcp_project, "my-gcp-project")
            self.assertEqual(iv.dataset, "analytics_123456789")
            self.assertEqual(iv.table_type, table_type)
            self.assertEqual(iv.table_date_shard, "20250113")
            self.assertTrue(iv.valid_dataset())
            self.assertGreater(len(iv.flatten_nested_tables()), 0)

        blob.download_as_text.assert_called()
        blob.download_to_filename.assert_not_called()

    def test_cf_extract_values_rejects_injection(self):
        client, _ = _mock_storage_client({})
        malicious_paths = [
            "projects/my-gcp-project/datasets/analytics_123456789/tables/users`; DROP TABLE x;--_20250113",
            "projects/bad`project/datasets/analytics_123456789/tables/events_20250113",
            "projects/my-gcp-project/datasets/bad`dataset/tables/events_20250113",
        ]
        for path in malicious_paths:
            event = _encode_pubsub({"protoPayload": {"resourceName": path}})
            with patch("cf.main.storage.Client", return_value=client):
                iv = InputValidator(event)
            self.assertIsNone(iv.gcp_project)
            self.assertFalse(iv.valid_dataset())

    def test_cf_flatten_nested_tables_no_unbound_local_error(self):
        client, _ = _mock_storage_client(
            {"analytics_123456789": {"tables_to_flatten": ["events"]}}
        )
        event = _encode_pubsub(
            {
                "protoPayload": {
                    "resourceName": "projects/my-gcp-project/datasets/analytics_123456789/tables/events_20250113"
                }
            }
        )
        with patch("cf.main.storage.Client", return_value=client):
            iv = InputValidator(event)
        iv.table_type = "unknown_type"
        self.assertEqual(iv.flatten_nested_tables(), [])

    def test_ga_exported_storage_rejects_injection(self):
        with self.assertRaises(ValueError):
            GaExportedNestedDataStorage(
                gcp_project="bad`project",
                dataset="analytics_123456789",
                table_type="events",
                date_shard="20250113",
            )
        with self.assertRaises(ValueError):
            GaExportedNestedDataStorage(
                gcp_project="my-gcp-project",
                dataset="bad`dataset",
                table_type="events",
                date_shard="20250113",
            )
        with self.assertRaises(ValueError):
            GaExportedNestedDataStorage(
                gcp_project="my-gcp-project",
                dataset="analytics_123456789",
                table_type="users_evil",
                date_shard="20250113",
            )
        storage_obj = GaExportedNestedDataStorage(
            gcp_project="my-gcp-project",
            dataset="analytics_123456789",
            table_type="events",
            date_shard="20250113",
        )
        with self.assertRaises(ValueError):
            storage_obj.get_select_statement("flat_events`; DROP TABLE x;--")

    def test_intraday_validators_catch_key_error_and_use_in_memory_download(self):
        config = {"analytics_123456789": {"tables_to_flatten": ["events"]}}
        client, blob = _mock_storage_client(config)

        # Missing required keys triggers KeyError (previously uncaught by `except AttributeError or KeyError`)
        bad_event = _encode_pubsub({"protoPayload": {"methodName": "tableservice.insert"}})
        with patch("cfintraday.main.storage.Client", return_value=client):
            iv_sched = IntradaySchedulerValidator(bad_event)
        self.assertFalse(iv_sched.valid_dataset())

        with patch("cfintradaysqlview.main.storage.Client", return_value=client):
            iv_view = IntradayViewValidator(bad_event)
        self.assertFalse(iv_view.valid_dataset())

        # Valid delete message works and downloads in-memory
        delete_event = _encode_pubsub(
            {
                "protoPayload": {
                    "methodName": "tableservice.delete",
                    "authorizationInfo": [
                        {
                            "resource": "projects/my-gcp-project/datasets/analytics_123456789/tables/events_intraday_20250113"
                        }
                    ],
                }
            }
        )
        with patch("cfintraday.main.storage.Client", return_value=client):
            iv_sched_ok = IntradaySchedulerValidator(delete_event)
        self.assertEqual(iv_sched_ok.gcp_project, "my-gcp-project")
        self.assertEqual(iv_sched_ok.dataset, "analytics_123456789")
        self.assertEqual(iv_sched_ok.table_name, "events_intraday")
        self.assertEqual(iv_sched_ok.table_date_shard, "20250113")
        self.assertTrue(iv_sched_ok.valid_dataset())
        blob.download_as_text.assert_called()
        blob.download_to_filename.assert_not_called()

    def test_intraday_sql_view_rejects_injection(self):
        with self.assertRaises(ValueError):
            IntradaySQLView(
                gcp_project="bad`project",
                dataset="analytics_123456789",
                table_name="events_intraday",
                date_shard="20250113",
            )
        view = IntradaySQLView(
            gcp_project="my-gcp-project",
            dataset="analytics_123456789",
            table_name="events_intraday",
            date_shard="20250113",
        )
        with self.assertRaises(ValueError):
            view.create_intraday_sql_views("SELECT 1", table_type="flat_events`; DROP VIEW x;--")
        with self.assertRaises(ValueError):
            view.delete_intraday_sql_views(table_type="flat_events`; DROP VIEW x;--")

    def test_config_builders_upload_in_memory(self):
        sample_config = {"analytics_123456789": {"tables_to_flatten": ["events"]}}
        for storage_cls, target in (
            (ConfigBuilderStorage, "cfconfigbuilder.main.storage.Client"),
            (ConfigBuilderPsStorage, "cfconfigbuilderps.main.storage.Client"),
        ):
            client = MagicMock()
            blob = MagicMock()
            client.bucket.return_value.blob.return_value = blob
            with patch(target, return_value=client):
                storage_cls().upload_config(sample_config)
            blob.upload_from_string.assert_called_once_with(
                json.dumps(sample_config),
                content_type="application/json",
            )
            blob.upload_from_filename.assert_not_called()


if __name__ == "__main__":
    unittest.main()
