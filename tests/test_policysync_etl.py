"""Unit tests for PolicySync AWS Glue ETL transformation logic.

Uses small synthetic test fixtures and the real JSON configuration files in config/.
Does not read, modify, or overwrite the original CSV datasets in data/ or access AWS.
"""

from __future__ import annotations

import datetime as dt
import io
import json
import sys
import unittest
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
GLUE_DIR = ROOT_DIR / "glue"
CONFIG_DIR = ROOT_DIR / "config"

if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import policysync_etl as etl  # noqa: E402


class _FakeS3Client:
    """Minimal in-memory mock of boto3 S3 client for config loading & audit writing tests."""

    def __init__(self, objects: dict[tuple[str, str], bytes] | None = None) -> None:
        self.objects: dict[tuple[str, str], bytes] = dict(objects or {})
        self.puts: list[dict] = []

    def get_object(self, Bucket: str, Key: str) -> dict:
        if (Bucket, Key) not in self.objects:
            raise KeyError(f"s3://{Bucket}/{Key} not found")
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str = "") -> dict:
        self.objects[(Bucket, Key)] = Body
        self.puts.append({"Bucket": Bucket, "Key": Key, "Body": Body, "ContentType": ContentType})
        return {"ETag": "fake-etag"}


def _load_local_configs() -> dict[str, dict]:
    loaded: dict[str, dict] = {}
    for key_name, filename in etl.REQUIRED_CONFIG_FILES.items():
        with open(CONFIG_DIR / filename, "r", encoding="utf-8") as fh:
            loaded[key_name] = json.load(fh)
    return loaded


class TestPolicySyncETL(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.configs = _load_local_configs()
        cls.batch_id = "batch_test_20261219"

    # ------------------------------------------------------------------
    # Config & S3 helper tests
    # ------------------------------------------------------------------

    def test_load_configs_from_s3_and_write_audit_json(self) -> None:
        bucket = "policysync-hackathon-2026-satish"
        fake_objs = {
            (bucket, f"config/{filename}"): (CONFIG_DIR / filename).read_bytes()
            for filename in etl.REQUIRED_CONFIG_FILES.values()
        }
        fake_s3 = _FakeS3Client(fake_objs)

        loaded = etl.load_configs_from_s3(bucket, "config", s3_client=fake_s3)
        self.assertEqual(set(loaded.keys()), set(etl.REQUIRED_CONFIG_FILES.keys()))

        uri = etl.write_json_to_s3(
            bucket,
            f"audit/batch_id={self.batch_id}/processing_summary.json",
            {"status": "SUCCEEDED", "batch_id": self.batch_id},
            s3_client=fake_s3,
        )
        self.assertEqual(
            uri,
            f"s3://{bucket}/audit/batch_id={self.batch_id}/processing_summary.json",
        )
        self.assertEqual(len(fake_s3.puts), 1)
        written = json.loads(fake_s3.puts[0]["Body"].decode("utf-8"))
        self.assertEqual(written["status"], "SUCCEEDED")

    def test_validate_loaded_configs_rejects_missing_file(self) -> None:
        incomplete = dict(self.configs)
        incomplete.pop("date_formats")
        with self.assertRaises(ValueError):
            etl.validate_loaded_configs(incomplete)

    def test_resolve_target_regions(self) -> None:
        rm = self.configs["regional_mappings"]
        self.assertEqual(etl.resolve_target_regions(rm, ""), ["England", "Scotland", "Wales"])
        self.assertEqual(etl.resolve_target_regions(rm, "england, WALES, england"), ["England", "Wales"])
        with self.assertRaises(ValueError):
            etl.resolve_target_regions(rm, "Atlantis")

    def test_parse_job_args_defaults_and_overrides(self) -> None:
        defaults = etl.parse_job_args([])
        self.assertEqual(defaults.S3_BUCKET, "policysync-hackathon-2026-satish")
        self.assertEqual(defaults.AWS_REGION, "ap-south-1")
        self.assertEqual(defaults.RAW_PREFIX, "raw/")

        custom = etl.parse_job_args(
            ["--JOB_NAME", "my-job", "--TARGET_REGIONS", "Scotland", "--BATCH_ID", "b-1"]
        )
        self.assertEqual(custom.JOB_NAME, "my-job")
        self.assertEqual(custom.TARGET_REGIONS, "Scotland")
        self.assertEqual(custom.BATCH_ID, "b-1")

    # ------------------------------------------------------------------
    # Field normalization tests
    # ------------------------------------------------------------------

    def test_parse_premium_value_valid_formats(self) -> None:
        cases = [
            ("306.32", "306.32"),
            ("£360.64", "360.64"),
            ("£ 344.71", "344.71"),
            ("£1,021.05", "1021.05"),
            ("£ 2,051.62", "2051.62"),
            ("1,904.55", "1904.55"),
            ("GBP 481.46", "481.46"),
            ("gbp 2,664.62", "2664.62"),
            ("  £808.20  ", "808.20"),
            ("100", "100.00"),
            ("-2134.71", "-2134.71"),
            ("-1,798.90", "-1798.90"),
            ("GBP -148.91", "-148.91"),
            ("-£2,161.05", "-2161.05"),
            ("£-200.00", "-200.00"),
            ("0.00", "0.00"),
        ]
        invalid_tokens = self.configs["validation_rules"]["rules"][7]["known_invalid_tokens"]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                val, status = etl.parse_premium_value(raw, invalid_tokens)
                self.assertEqual(status, "OK")
                self.assertEqual(val, expected)

    def test_parse_premium_value_empty_and_invalid(self) -> None:
        invalid_tokens = ["ABC", "CALL_US", "ERROR", "FREE", "INVALID", "N/A", "NOT_SET", "PENDING", "TBD", "UNKNOWN"]
        self.assertEqual(etl.parse_premium_value(None, invalid_tokens), (None, "EMPTY"))
        self.assertEqual(etl.parse_premium_value("", invalid_tokens), (None, "EMPTY"))
        self.assertEqual(etl.parse_premium_value("   ", invalid_tokens), (None, "EMPTY"))

        for bad in invalid_tokens + ["GBP", "£", "12,34", "12.34.56", "100.123", "NaN", "USD 50.00"]:
            with self.subTest(bad=bad):
                self.assertEqual(etl.parse_premium_value(bad, invalid_tokens), (None, "INVALID"))

    def test_parse_regional_date_strict_formats(self) -> None:
        # England: DD/MM/YYYY
        self.assertEqual(etl.parse_regional_date("08/11/2023 ", "%d/%m/%Y"), ("2023-11-08", "OK"))
        self.assertEqual(etl.parse_regional_date("29/02/2024", "%d/%m/%Y"), ("2024-02-29", "OK"))
        for bad in ["29/02/2023", "29/02/2025", "30/02/2024", "31/09/2023", "32-13-2024", "2023-11-08", "UNKNOWN"]:
            with self.subTest(region="England", bad=bad):
                self.assertEqual(etl.parse_regional_date(bad, "%d/%m/%Y"), (None, "INVALID"))

        # Scotland: YYYY-MM-DD
        self.assertEqual(etl.parse_regional_date(" 2025-04-23 ", "%Y-%m-%d"), ("2025-04-23", "OK"))
        for bad in ["2025-02-29", "2024-04-31", "2024-13-15", "2024-XX-01", "23/04/2025", "DATE_TBD"]:
            with self.subTest(region="Scotland", bad=bad):
                self.assertEqual(etl.parse_regional_date(bad, "%Y-%m-%d"), (None, "INVALID"))

        # Wales: DD-Mon-YYYY (case-insensitive month)
        self.assertEqual(etl.parse_regional_date("07-Dec-2022", "%d-%b-%Y", True), ("2022-12-07", "OK"))
        self.assertEqual(etl.parse_regional_date("20-MAY-2026", "%d-%b-%Y", True), ("2026-05-20", "OK"))
        self.assertEqual(etl.parse_regional_date("08-jun-2026 ", "%d-%b-%Y", True), ("2026-06-08", "OK"))
        for bad in ["15-Foo-2024", "29-Feb-2023", "31-Sep-2023", "99/99/9999", "NOT-A-DATE"]:
            with self.subTest(region="Wales", bad=bad):
                self.assertEqual(etl.parse_regional_date(bad, "%d-%b-%Y", True), (None, "INVALID"))
        self.assertEqual(etl.parse_regional_date("08-jun-2026", "%d-%b-%Y", False), (None, "INVALID"))
        self.assertEqual(etl.parse_regional_date("", "%Y-%m-%d"), (None, "EMPTY"))

    def test_parse_renewal_flag_all_tokens(self) -> None:
        cfg = self.configs["allowed_values"]["boolean_mappings"]["renewal_flag"]
        tv, fv = cfg["true_values"], cfg["false_values"]
        for tok in ["True", "true", "Y", " Y ", "YES", "Yes", "1"]:
            self.assertEqual(etl.parse_renewal_flag(tok, tv, fv), (True, "OK"))
        for tok in [" N ", "false", "N", "0", "False", "NO", "No"]:
            self.assertEqual(etl.parse_renewal_flag(tok, tv, fv), (False, "OK"))
        self.assertEqual(etl.parse_renewal_flag("", tv, fv), (None, "EMPTY"))
        self.assertEqual(etl.parse_renewal_flag("MAYBE", tv, fv), (None, "INVALID"))

    def test_normalize_uk_postcode(self) -> None:
        self.assertEqual(etl.normalize_uk_postcode(" dd2 8uf "), "DD2 8UF")
        self.assertEqual(etl.normalize_uk_postcode("IV33XW"), "IV3 3XW")
        self.assertEqual(etl.normalize_uk_postcode("NG1 5LQ"), "NG1 5LQ")
        self.assertIsNone(etl.normalize_uk_postcode("   "))

    # ------------------------------------------------------------------
    # End-to-end record mapping & validation tests (synthetic fixtures)
    # ------------------------------------------------------------------

    def test_valid_england_record_mapping(self) -> None:
        raw = {
            "PolicyID": "ENG-0000001",
            "CustomerID": "CUST-ENG-123456",
            "CustomerName": "  alice   smith  ",
            "PolicyType": " pet ",
            "Premium": "GBP 1,234.50",
            "StartDate": " 01/03/2024 ",
            "EndDate": "01/03/2025",
            "Currency": " gbp ",
            "Status": " ACTIVE ",
            "Postcode": "m27tt",
        }
        rec = etl.map_and_validate_record(raw, "England", "England_Policies.csv", 1, self.batch_id, self.configs)
        self.assertEqual(rec["error_codes"], [])
        self.assertEqual(rec["warning_codes"], [])
        self.assertEqual(rec["policy_id"], "ENG-0000001")
        self.assertEqual(rec["customer_name"], "Alice Smith")
        self.assertEqual(rec["policy_type"], "Pet")
        self.assertEqual(rec["premium_amount"], "1234.50")
        self.assertEqual(rec["currency"], "GBP")
        self.assertEqual(rec["start_date"], "2024-03-01")
        self.assertEqual(rec["end_date"], "2025-03-01")
        self.assertEqual(rec["status"], "Active")
        self.assertEqual(rec["postcode"], "M2 7TT")
        self.assertIsNone(rec["city"])
        self.assertIsNone(rec["broker_code"])
        self.assertIsNone(rec["renewal_flag"])
        self.assertEqual(rec["region"], "England")
        self.assertEqual(rec["batch_id"], self.batch_id)
        self.assertEqual(rec["source_filename"], "England_Policies.csv")
        self.assertEqual(rec["source_record_number"], 1)
        self.assertEqual(json.loads(rec["original_record_json"]), raw)

    def test_valid_scotland_record_mapping(self) -> None:
        raw = {
            "Customer_Name": "BOB BROWN",
            "Policy_Number": "SCO-0000002",
            "Premium_Amount": "£ 450.25",
            "Insurance_Type": "MOTOR",
            "Effective_Date": "2025-01-15",
            "City": " edinburgh ",
            "Expiry_Date": "2026-01-15",
            "Currency_Code": "Gbp",
            "Policy_Status": "pending ",
            "Post_Code": "eh82ul",
            "Broker_Code": " BRK-205 ",
            "Renewal_Flag": " YES ",
        }
        rec = etl.map_and_validate_record(raw, "Scotland", "Scotland_Policies.csv", 5, self.batch_id, self.configs)
        self.assertEqual(rec["error_codes"], [])
        self.assertEqual(rec["warning_codes"], [])
        self.assertIsNone(rec["customer_id"])
        self.assertEqual(rec["customer_name"], "Bob Brown")
        self.assertEqual(rec["policy_type"], "Motor")
        self.assertEqual(rec["premium_amount"], "450.25")
        self.assertEqual(rec["city"], "Edinburgh")
        self.assertEqual(rec["postcode"], "EH8 2UL")
        self.assertEqual(rec["broker_code"], "BRK-205")
        self.assertIs(rec["renewal_flag"], True)

    def test_valid_wales_record_mapping(self) -> None:
        raw = {
            "PolicyNo": "WAL-0000003",
            "InsuredName": "carol davis",
            "PolicyCategory": "Landlord",
            "AnnualPremium": "£2,500.00",
            "CommencementDate": "20-MAY-2026",
            "EndDate": "20-may-2027",
            "Currency": "GBP",
            "PolicyStatus": "Expired",
        }
        rec = etl.map_and_validate_record(raw, "Wales", "Wales_Policies.csv", 10, self.batch_id, self.configs)
        self.assertEqual(rec["error_codes"], [])
        self.assertEqual(rec["start_date"], "2026-05-20")
        self.assertEqual(rec["end_date"], "2027-05-20")
        self.assertIsNone(rec["customer_id"])
        self.assertIsNone(rec["postcode"])
        self.assertIsNone(rec["city"])
        self.assertIsNone(rec["broker_code"])
        self.assertIsNone(rec["renewal_flag"])

    def test_validation_error_rules_and_multi_error_collection(self) -> None:
        bad_eng = {
            "PolicyID": "SCO-1234567",  # Wrong regional prefix -> R002
            "CustomerID": "BAD-CUST",   # Warning only -> R005
            "CustomerName": "",         # Missing -> R004
            "PolicyType": "Spacecraft", # Not allowed -> R006
            "Premium": "CALL_US",       # Non-numeric -> R008
            "StartDate": "31/09/2023",  # Invalid calendar date -> R011
            "EndDate": "INVALID",       # Invalid -> R012
            "Currency": "EUR",          # Not allowed -> R010
            "Status": "Paused",         # Not allowed -> R014
            "Postcode": "BADPC",        # Warning only -> R015
        }
        rec = etl.map_and_validate_record(bad_eng, "England", "England_Policies.csv", 2, self.batch_id, self.configs)
        self.assertEqual(
            set(rec["error_codes"]),
            {
                "R002_POLICY_ID_FORMAT",
                "R004_REQUIRED_CUSTOMER_NAME",
                "R006_REQUIRED_POLICY_TYPE",
                "R008_NUMERIC_PREMIUM",
                "R010_ALLOWED_CURRENCY",
                "R011_VALID_START_DATE",
                "R012_VALID_END_DATE",
                "R014_ALLOWED_STATUS",
            },
        )
        self.assertEqual(set(rec["warning_codes"]), {"R005_CUSTOMER_ID_FORMAT", "R015_POSTCODE_FORMAT"})

        # Individual rule checks: R001, R007, R009, R013, R017
        bad_sco = {
            "Customer_Name": "Jane Doe",
            "Policy_Number": "",
            "Premium_Amount": "-£50.00",
            "Insurance_Type": "Home",
            "Effective_Date": "2025-05-10",
            "City": "Perth",
            "Expiry_Date": "2025-05-01",
            "Currency_Code": "GBP",
            "Policy_Status": "Active",
            "Post_Code": "PH1 1AA",
            "Broker_Code": "WRONG",
            "Renewal_Flag": "MAYBE",
        }
        rec2 = etl.map_and_validate_record(bad_sco, "Scotland", "Scotland_Policies.csv", 3, self.batch_id, self.configs)
        self.assertEqual(
            set(rec2["error_codes"]),
            {
                "R001_REQUIRED_POLICY_ID",
                "R009_POSITIVE_PREMIUM",
                "R013_DATE_ORDER",
                "R017_RENEWAL_FLAG_BOOLEAN",
            },
        )
        self.assertEqual(rec2["warning_codes"], ["R016_BROKER_CODE_FORMAT"])

        # Missing premium -> R007 (not R008/R009)
        wal_missing_prem = {
            "PolicyNo": "WAL-0000009",
            "InsuredName": "Evan Rees",
            "PolicyCategory": "Pet",
            "AnnualPremium": "",
            "CommencementDate": "01-Jan-2024",
            "EndDate": "01-Jan-2025",
            "Currency": "GBP",
            "PolicyStatus": "Active",
        }
        rec3 = etl.map_and_validate_record(wal_missing_prem, "Wales", "Wales_Policies.csv", 4, self.batch_id, self.configs)
        self.assertEqual(rec3["error_codes"], ["R007_REQUIRED_PREMIUM"])

    def test_duplicate_policy_id_check(self) -> None:
        base_wal = {
            "PolicyNo": "WAL-0001000",
            "InsuredName": "Aled Evans",
            "PolicyCategory": "Home",
            "AnnualPremium": "500.00",
            "CommencementDate": "01-Jan-2024",
            "EndDate": "01-Jan-2025",
            "Currency": "GBP",
            "PolicyStatus": "Active",
        }
        r1 = etl.map_and_validate_record(base_wal, "Wales", "Wales_Policies.csv", 1, self.batch_id, self.configs)
        r2 = etl.map_and_validate_record(base_wal, "Wales", "Wales_Policies.csv", 2, self.batch_id, self.configs)
        blank1 = dict(base_wal, PolicyNo="")
        b1 = etl.map_and_validate_record(blank1, "Wales", "Wales_Policies.csv", 3, self.batch_id, self.configs)
        b2 = etl.map_and_validate_record(blank1, "Wales", "Wales_Policies.csv", 4, self.batch_id, self.configs)

        checked = {r["source_record_number"]: r for r in etl.apply_duplicate_policy_id_check([r2, b2, r1, b1])}
        self.assertEqual(checked[1]["error_codes"], [])
        self.assertEqual(checked[2]["error_codes"], ["R003_DUPLICATE_POLICY_ID"])
        # Blank policy IDs should NOT be flagged as duplicates of each other
        self.assertEqual(checked[3]["error_codes"], ["R001_REQUIRED_POLICY_ID"])
        self.assertEqual(checked[4]["error_codes"], ["R001_REQUIRED_POLICY_ID"])

    def test_build_audit_summary(self) -> None:
        start = dt.datetime(2026, 12, 19, 9, 0, 0, tzinfo=dt.timezone.utc)
        end = dt.datetime(2026, 12, 19, 9, 1, 15, tzinfo=dt.timezone.utc)
        summary = etl.build_audit_summary(
            batch_id=self.batch_id,
            job_name="policysync-regional-etl",
            bucket="policysync-hackathon-2026-satish",
            raw_prefix="raw/",
            config_prefix="config/",
            processed_path="s3://policysync-hackathon-2026-satish/processed/",
            quarantine_path="s3://policysync-hackathon-2026-satish/quarantine/",
            audit_path="s3://policysync-hackathon-2026-satish/audit/batch_id=batch_test_20261219/processing_summary.json",
            started_at=start,
            completed_at=end,
            configs=self.configs,
            region_stats={
                "England": {
                    "input_records": 10,
                    "valid_records": 8,
                    "quarantined_records": 2,
                    "warning_records": 1,
                },
                "Wales": {
                    "input_records": 10,
                    "valid_records": 9,
                    "quarantined_records": 1,
                    "warning_records": 0,
                },
            },
            global_error_counts={"R003_DUPLICATE_POLICY_ID": 1, "R008_NUMERIC_PREMIUM": 2},
            global_warning_counts={"R005_CUSTOMER_ID_FORMAT": 1},
        )
        self.assertEqual(summary["status"], "SUCCEEDED")
        self.assertEqual(summary["duration_seconds"], 75.0)
        self.assertEqual(summary["totals"]["input_records"], 20)
        self.assertEqual(summary["totals"]["valid_records"], 17)
        self.assertEqual(summary["totals"]["quarantined_records"], 3)
        self.assertEqual(summary["totals"]["validation_pass_rate_pct"], 85.0)
        self.assertEqual(summary["totals"]["duplicate_policy_id_count"], 1)
        self.assertEqual(summary["config_versions"]["canonical_schema"], "1.0.0")


if __name__ == "__main__":
    unittest.main()
