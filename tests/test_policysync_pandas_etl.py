"""Unit and integration tests for PolicySync Python + Pandas ETL runner.

Tests synthetic fixtures across all three regional schemas (England, Scotland, Wales)
in both local and mocked-S3 modes without modifying original datasets or accessing AWS.
"""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

ROOT_DIR = Path(__file__).resolve().parent.parent
ETL_DIR = ROOT_DIR / "etl"
CONFIG_DIR = ROOT_DIR / "config"
if str(ETL_DIR) not in sys.path:
    sys.path.insert(0, str(ETL_DIR))

import policysync_pandas_etl as petl  # noqa: E402


class _FakeS3Client:
    """In-memory fake boto3 S3 client supporting get/put/list/delete operations."""

    def __init__(self, objects: dict[tuple[str, str], bytes] | None = None) -> None:
        self.objects: dict[tuple[str, str], bytes] = dict(objects or {})
        self.error_map: dict[tuple[str, str], str] = {}
        self.put_calls: list[tuple[str, str]] = []
        self.delete_calls: list[tuple[str, str]] = []

    def get_object(self, Bucket: str, Key: str) -> dict:
        err_code = self.error_map.get((Bucket, Key))
        if err_code:
            raise ClientError(
                {"Error": {"Code": err_code, "Message": f"Injected {err_code}"}},
                "GetObject",
            )
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": f"{Key} not found"}},
                "GetObject",
            )
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str = "") -> dict:
        self.objects[(Bucket, Key)] = Body
        self.put_calls.append((Bucket, Key))
        return {"ETag": "fake-etag"}

    def list_objects_v2(self, Bucket: str, Prefix: str, ContinuationToken: str | None = None) -> dict:
        matched = [
            {"Key": k, "Size": len(v)}
            for (b, k), v in sorted(self.objects.items())
            if b == Bucket and k.startswith(Prefix)
        ]
        return {"Contents": matched, "IsTruncated": False}

    def delete_objects(self, Bucket: str, Delete: dict) -> dict:
        deleted = []
        for entry in Delete.get("Objects", []):
            key = entry["Key"]
            self.objects.pop((Bucket, key), None)
            self.delete_calls.append((Bucket, key))
            deleted.append({"Key": key})
        return {"Deleted": deleted}


SYNTHETIC_ENGLAND_CSV = "\n".join(
    [
        "PolicyID,CustomerID,CustomerName,PolicyType,Premium,StartDate,EndDate,Currency,Status,Postcode",
        "ENG-0000001,CUST-ENG-100001,  alice   smith ,pet,£360.64,08/11/2023 ,07/11/2024,gbp,ACTIVE,ng15lq",
        "ENG-0000001,CUST-ENG-100001,  alice   smith ,pet,£360.64,08/11/2023 ,07/11/2024,gbp,ACTIVE,ng15lq",
        ",CUST-ENG-100002,Bob Jones,Home,500.00,01/01/2024,01/01/2025,GBP,Active,M2 7TT",
        "ENG-0000003,BAD-CID,Cara Lee,Motor,N/A,10/05/2024,10/05/2025,GBP,Active,BADPC",
        "ENG-0000004,,Dan Ray,Travel,-£45.00,31/09/2023,15/10/2023,GBP,Pending,E1 8RL",
        "ENG-0000005,CUST-ENG-100005,Eve Kim,Life,1200.50,15/06/2024,10/06/2024,GBP,Expired,OX1 6DN",
    ]
)

SYNTHETIC_SCOTLAND_CSV = "\n".join(
    [
        "Customer_Name,Policy_Number,Premium_Amount,Insurance_Type,Effective_Date,City,Expiry_Date,Currency_Code,Policy_Status,Post_Code,Broker_Code,Renewal_Flag",
        'grace cooper,SCO-0000010,"GBP 1,250.75",CONTENTS,2024-02-01, edinburgh ,2025-02-01,GBP ,Active,eh82ul, BRK-205 , YES ',
        "Henry Ross,SCO-0000011,400.00,Home,2025-02-29,Aberdeen,2026-02-28,GBP,Active,AB11 3LF,BRK-101,0",
        " ,SCO-0000012,,Landlord,2024-03-01,Glasgow,2025-03-01,GBP,Active,G4 6JG,BADBRK,MAYBE",
    ]
)

SYNTHETIC_WALES_CSV = "\n".join(
    [
        "PolicyNo,InsuredName,PolicyCategory,AnnualPremium,CommencementDate,EndDate,Currency,PolicyStatus",
        'WAL-0000020,molly murphy,Building,"£ 2,100.00",20-MAY-2025,20-may-2026,Gbp,Active',
        "WAL-0000021,Toby Hill,Pet,CALL_US,15-Foo-2024,15-Jun-2025,GBP,Lapsed",
        'WAL-0000020,molly murphy,Building,"£ 2,100.00",20-MAY-2025,20-may-2026,Gbp,Active',
    ]
)


def _write_synthetic_data_dir(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "England_Policies.csv").write_text(SYNTHETIC_ENGLAND_CSV, encoding="utf-8")
    (data_dir / "Scotland_Policies.csv").write_text(SYNTHETIC_SCOTLAND_CSV, encoding="utf-8")
    (data_dir / "Wales_Policies.csv").write_text(SYNTHETIC_WALES_CSV, encoding="utf-8")


class TestPolicySyncPandasETL(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.configs = petl.load_configs_local(CONFIG_DIR)

    def test_identify_region_from_filename(self) -> None:
        rm = self.configs["regional_mappings"]
        self.assertEqual(petl.identify_region_from_filename("England_Policies.csv", rm), "England")
        self.assertEqual(petl.identify_region_from_filename("raw/Scotland_Policies.csv", rm), "Scotland")
        self.assertEqual(petl.identify_region_from_filename("custom_wales_drop.csv", rm), "Wales")
        with self.assertRaises(ValueError):
            petl.identify_region_from_filename("Ireland_Policies.csv", rm)

    def test_deterministic_batch_ids(self) -> None:
        h1 = petl.compute_sha256_bytes(b"sample-a")
        h2 = petl.compute_sha256_bytes(b"sample-b")
        self.assertEqual(petl.build_region_batch_id("England", h1), petl.build_region_batch_id("England", h1))
        self.assertNotEqual(petl.build_region_batch_id("England", h1), petl.build_region_batch_id("England", h2))
        self.assertNotEqual(petl.build_region_batch_id("England", h1), petl.build_region_batch_id("Scotland", h1))
        self.assertEqual(
            petl.build_run_batch_id({"Wales": h2, "England": h1}),
            petl.build_run_batch_id({"England": h1, "Wales": h2}),
        )

    def test_csv_reader_preserves_na_tokens_and_blanks(self) -> None:
        raw = b"PolicyID,Premium\nENG-1,N/A\nENG-2,NULL\nENG-3,\nENG-4,0\n"
        df = petl.read_csv_bytes_to_dataframe(raw, "synthetic.csv")
        self.assertEqual(df["Premium"].tolist(), ["N/A", "NULL", "", "0"])

    def test_three_regional_datasets_end_to_end_local_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            data_dir = tmp_path / "data"
            out_dir = tmp_path / "output"
            _write_synthetic_data_dir(data_dir)

            summary = petl.run_pandas_etl(
                mode="local",
                data_dir=data_dir,
                config_dir=CONFIG_DIR,
                output_dir=out_dir,
            )

            # Input: ENG=6 (1 valid, 5 rejected), SCO=3 (1 valid, 2 rejected), WAL=3 (1 valid, 2 rejected)
            self.assertEqual(summary["status"], "SUCCEEDED")
            self.assertEqual(summary["execution_mode"], "local")
            self.assertEqual(summary["totals"]["input_records"], 12)
            self.assertEqual(summary["totals"]["valid_records"], 3)
            self.assertEqual(summary["totals"]["quarantined_records"], 9)
            self.assertEqual(
                summary["totals"]["input_records"],
                summary["totals"]["valid_records"] + summary["totals"]["quarantined_records"],
            )
            self.assertEqual(summary["totals"]["duplicate_policy_id_count"], 2)

            # Inspect processed Parquet schema, Snappy compression, column mappings & lineage
            for region, expected_pid, expected_prem in [
                ("England", "ENG-0000001", Decimal("360.64")),
                ("Scotland", "SCO-0000010", Decimal("1250.75")),
                ("Wales", "WAL-0000020", Decimal("2100.00")),
            ]:
                pfile = out_dir / "processed" / f"region={region}" / "part-00000.parquet"
                self.assertTrue(pfile.is_file(), f"Missing {pfile}")
                with pq.ParquetFile(pfile) as pf:
                    self.assertEqual(pf.metadata.row_group(0).column(0).compression, "SNAPPY")
                    tbl = pf.read()
                self.assertEqual(tbl.schema, petl.PROCESSED_ARROW_SCHEMA)
                self.assertEqual(tbl.num_rows, 1)
                row = tbl.to_pylist()[0]
                self.assertEqual(row["policy_id"], expected_pid)
                self.assertEqual(row["premium_amount"], expected_prem)
                self.assertEqual(row["source_region"], region)
                self.assertEqual(row["source_filename"], f"{region}_Policies.csv")
                self.assertEqual(row["source_record_number"], 1)
                self.assertTrue(row["batch_id"].startswith(f"batch_{region.lower()}_"))
                self.assertIsNotNone(row["processed_at"])

            # Verify regional optional nulling & Scotland boolean conversion
            sco_row = pq.read_table(out_dir / "processed" / "region=Scotland" / "part-00000.parquet").to_pylist()[0]
            self.assertIsNone(sco_row["customer_id"])
            self.assertEqual(sco_row["city"], "Edinburgh")
            self.assertEqual(sco_row["postcode"], "EH8 2UL")
            self.assertEqual(sco_row["broker_code"], "BRK-205")
            self.assertIs(sco_row["renewal_flag"], True)

            wal_row = pq.read_table(out_dir / "processed" / "region=Wales" / "part-00000.parquet").to_pylist()[0]
            self.assertIsNone(wal_row["postcode"])
            self.assertIsNone(wal_row["city"])
            self.assertIsNone(wal_row["broker_code"])
            self.assertIsNone(wal_row["renewal_flag"])

            # Inspect quarantine Parquet & original rejected record preservation
            eng_q = pq.read_table(out_dir / "quarantine" / "region=England" / "part-00000.parquet")
            self.assertEqual(eng_q.schema, petl.QUARANTINE_ARROW_SCHEMA)
            eng_q_rows = {r["source_record_number"]: r for r in eng_q.to_pylist()}
            self.assertEqual(eng_q_rows[2]["error_codes"], ["R003_DUPLICATE_POLICY_ID"])
            self.assertEqual(eng_q_rows[3]["error_codes"], ["R001_REQUIRED_POLICY_ID"])
            self.assertEqual(eng_q_rows[4]["error_codes"], ["R008_NUMERIC_PREMIUM"])
            self.assertEqual(set(eng_q_rows[4]["warning_codes"]), {"R005_CUSTOMER_ID_FORMAT", "R015_POSTCODE_FORMAT"})
            self.assertEqual(set(eng_q_rows[5]["error_codes"]), {"R009_POSITIVE_PREMIUM", "R011_VALID_START_DATE"})
            self.assertEqual(eng_q_rows[6]["error_codes"], ["R013_DATE_ORDER"])
            orig_row4 = json.loads(eng_q_rows[4]["original_record_json"])
            self.assertEqual(orig_row4["Premium"], "N/A")

            sco_q = {
                r["source_record_number"]: r
                for r in pq.read_table(out_dir / "quarantine" / "region=Scotland" / "part-00000.parquet").to_pylist()
            }
            self.assertEqual(sco_q[2]["error_codes"], ["R011_VALID_START_DATE"])
            self.assertEqual(
                set(sco_q[3]["error_codes"]),
                {"R004_REQUIRED_CUSTOMER_NAME", "R007_REQUIRED_PREMIUM", "R017_RENEWAL_FLAG_BOOLEAN"},
            )
            self.assertEqual(sco_q[3]["warning_codes"], ["R016_BROKER_CODE_FORMAT"])

            # Verify audit summary JSON exists at exact deterministic path
            audit_file = out_dir / "audit" / f"batch_id={summary['batch_id']}" / "processing_summary.json"
            self.assertTrue(audit_file.is_file())
            audit_json = json.loads(audit_file.read_text(encoding="utf-8"))
            self.assertEqual(audit_json["totals"]["input_records"], 12)
            self.assertEqual(audit_json["by_region"]["England"]["valid_records"], 1)
            self.assertEqual(audit_json["by_region"]["Scotland"]["quarantined_records"], 2)
            self.assertEqual(audit_json["by_region"]["Wales"]["quarantined_records"], 2)

    def test_idempotent_rerun_does_not_inflate_counts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            data_dir = tmp_path / "data"
            out_dir = tmp_path / "output"
            _write_synthetic_data_dir(data_dir)

            s1 = petl.run_pandas_etl(mode="local", data_dir=data_dir, config_dir=CONFIG_DIR, output_dir=out_dir)
            # Drop a stale file in England partition to verify cleanup
            stale = out_dir / "processed" / "region=England" / "stale-part.parquet"
            stale.write_bytes(b"stale")
            s2 = petl.run_pandas_etl(mode="local", data_dir=data_dir, config_dir=CONFIG_DIR, output_dir=out_dir)

            self.assertEqual(s1["batch_id"], s2["batch_id"])
            self.assertFalse(stale.exists())
            eng_files = list((out_dir / "processed" / "region=England").glob("*.parquet"))
            self.assertEqual(len(eng_files), 1)
            self.assertEqual(pq.read_table(eng_files[0]).num_rows, 1)

    def test_s3_mode_with_mock_client_and_raw_protection(self) -> None:
        bucket = "policysync-hackathon-2026-satish"
        objs: dict[tuple[str, str], bytes] = {
            (bucket, f"config/{fname}"): (CONFIG_DIR / fname).read_bytes()
            for fname in petl.core.REQUIRED_CONFIG_FILES.values()
        }
        objs[(bucket, "raw/England_Policies.csv")] = SYNTHETIC_ENGLAND_CSV.encode("utf-8")
        objs[(bucket, "raw/Scotland_Policies.csv")] = SYNTHETIC_SCOTLAND_CSV.encode("utf-8")
        objs[(bucket, "raw/Wales_Policies.csv")] = SYNTHETIC_WALES_CSV.encode("utf-8")
        # Stale output object that should be cleared on rerun
        objs[(bucket, "processed/region=England/stale.parquet")] = b"old"

        fake_s3 = _FakeS3Client(objs)
        summary = petl.run_pandas_etl(mode="s3", bucket=bucket, s3_client=fake_s3)

        self.assertEqual(summary["execution_mode"], "s3")
        self.assertEqual(summary["totals"]["input_records"], 12)
        self.assertEqual(summary["totals"]["valid_records"], 3)
        self.assertEqual(summary["totals"]["quarantined_records"], 9)

        # Verify stale file deleted and raw/ never touched
        self.assertNotIn((bucket, "processed/region=England/stale.parquet"), fake_s3.objects)
        self.assertTrue(all(not key.startswith("raw/") for _, key in fake_s3.put_calls))
        self.assertTrue(all(not key.startswith("raw/") for _, key in fake_s3.delete_calls))

        # Verify uploaded Parquet & audit JSON are readable
        eng_bytes = fake_s3.objects[(bucket, "processed/region=England/part-00000.parquet")]
        eng_tbl = pq.read_table(io.BytesIO(eng_bytes))
        self.assertEqual(eng_tbl.num_rows, 1)

        audit_key = f"audit/batch_id={summary['batch_id']}/processing_summary.json"
        self.assertIn((bucket, audit_key), fake_s3.objects)

    def test_missing_config_and_s3_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            empty_cfg = Path(tmp) / "empty_cfg"
            empty_cfg.mkdir()
            with self.assertRaises(FileNotFoundError):
                petl.load_configs_local(empty_cfg)

        bucket = "policysync-hackathon-2026-satish"
        fake_s3 = _FakeS3Client()
        with self.assertRaises(FileNotFoundError):
            petl.load_configs_s3(bucket, "config/", fake_s3)

        fake_s3.error_map[(bucket, "config/canonical_schema.json")] = "AccessDenied"
        with self.assertRaises(RuntimeError):
            petl.load_configs_s3(bucket, "config/", fake_s3)

        # Missing expected CSV column fails fast
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            data_dir = tmp_path / "data"
            data_dir.mkdir()
            (data_dir / "Wales_Policies.csv").write_text("PolicyNo,InsuredName\nWAL-1,Test\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                petl.run_pandas_etl(
                    mode="local",
                    data_dir=data_dir,
                    config_dir=CONFIG_DIR,
                    output_dir=tmp_path / "out",
                    target_regions_arg="Wales",
                )

    def test_upload_local_outputs_mode_is_non_destructive_and_verifies(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            data_dir = tmp_path / "data"
            out_dir = tmp_path / "output"
            _write_synthetic_data_dir(data_dir)
            summary = petl.run_pandas_etl(
                mode="local",
                data_dir=data_dir,
                config_dir=CONFIG_DIR,
                output_dir=out_dir,
            )

            bucket = "policysync-hackathon-2026-satish"
            fake_s3 = _FakeS3Client(
                {
                    (bucket, "raw/England_Policies.csv"): b"original-raw",
                    (bucket, "config/canonical_schema.json"): b"original-cfg",
                }
            )
            report = petl.upload_local_outputs_to_s3(
                output_dir=out_dir,
                bucket=bucket,
                s3_client=fake_s3,
            )
            self.assertEqual(report["failed_count"], 0)
            self.assertEqual(report["uploaded_count"], 7)
            self.assertEqual(report["verified_count"], 7)
            self.assertEqual(report["counts_by_prefix"], {"processed": 3, "quarantine": 3, "audit": 1})
            # Never deletes anything and never touches raw/ or config/
            self.assertEqual(fake_s3.delete_calls, [])
            self.assertTrue(
                all(key.startswith(("processed/", "quarantine/", "audit/")) for _, key in fake_s3.put_calls)
            )
            self.assertEqual(fake_s3.objects[(bucket, "raw/England_Policies.csv")], b"original-raw")
            self.assertEqual(fake_s3.objects[(bucket, "config/canonical_schema.json")], b"original-cfg")
            audit_key = f"audit/batch_id={summary['batch_id']}/processing_summary.json"
            self.assertIn((bucket, audit_key), fake_s3.objects)


if __name__ == "__main__":
    unittest.main()
