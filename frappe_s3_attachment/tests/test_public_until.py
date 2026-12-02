from datetime import timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import get_system_timezone, now_datetime

from frappe_s3_attachment.controller import (
    S3Operations,
    get_temporary_url,
    make_expired_files_private,
    make_public_until,
)
from frappe_s3_attachment.tests.test_controller import (
    USER_WITHOUT_ACCESS,
    enable_s3,
    insert_s3_file,
    insert_user,
)

FOLDER = "ci/2026/12/02/File"
USER_WITH_READ = "s3-reader@example.com"


class TestPublicUntil(FrappeTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # adds the S3 columns, which commits; keep it before the test data
        enable_s3()
        for user in (USER_WITHOUT_ACCESS, USER_WITH_READ):
            insert_user(user)

    def setUp(self):
        frappe.db.savepoint("s3_test")
        self.now = now_datetime().replace(microsecond=0)

    def tearDown(self):
        frappe.set_user("Administrator")
        frappe.db.rollback(save_point="s3_test")

    def test_the_temporary_url_shows_the_file_inline(self):
        file = insert_s3_file(f"{FOLDER}/a1_return.pdf", 'Rück"schein 1.pdf')
        result = get_temporary_url(file.name)
        query = parse_qs(urlparse(result["url"]).query)
        self.assertEqual(
            query["response-content-disposition"],
            [
                'inline; filename="Rueckschein_1.pdf"; '
                "filename*=UTF-8''R%C3%BCck%22schein%201.pdf"
            ],
        )
        self.assertEqual(query["X-Amz-Expires"], [str(result["expires_in"])])

    def test_a_reader_gets_a_temporary_url_but_cannot_make_the_file_public(self):
        key = f"{FOLDER}/a2_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        frappe.share.add_docshare("File", file.name, USER_WITH_READ, read=1)
        frappe.set_user(USER_WITH_READ)
        url = get_temporary_url(file.name)["url"]
        self.assertTrue(urlparse(url).path.endswith(key))
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            with self.assertRaises(frappe.PermissionError):
                make_public_until(file.name, str(self.now + timedelta(days=14)))
        set_file_permission.assert_not_called()
        self.assertEqual(frappe.db.get_value("File", file.name, "is_private"), 1)

    def test_a_user_without_read_access_gets_no_temporary_url(self):
        file = insert_s3_file(f"{FOLDER}/a3_label.pdf", "label.pdf")
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            get_temporary_url(file.name)

    def test_a_file_outside_s3_is_not_found(self):
        # is_s3_file_url matches any https URL
        file = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/manual.pdf"}
        ).insert()
        until = str(self.now + timedelta(days=14))
        with patch("frappe_s3_attachment.public_until.S3Operations") as s3:
            for name in (file.name, "no-such-file", {"is_private": 0}):
                with self.assertRaises(frappe.DoesNotExistError):
                    get_temporary_url(name)
                with self.assertRaises(frappe.DoesNotExistError):
                    make_public_until(name, until)
        s3.assert_not_called()

    def test_a_private_file_is_made_public_until_the_date(self):
        key = f"{FOLDER}/a4_merged.pdf"
        file, copy = (insert_s3_file(key, "merged.pdf") for _ in range(2))
        until = self.now + timedelta(days=14)
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            result = make_public_until(file.name, str(until))
        set_file_permission.assert_called_once_with(key, 0)
        public_url = S3Operations().get_file_url(key, is_private=False)
        self.assertEqual(result, {"file_url": public_url, "public_until": until})
        self.assertEqual(
            frappe.db.get_value(
                "File", copy.name, ["is_private", "file_url", "public_until"]
            ),
            (0, public_url, until),
        )

    def test_the_date_is_only_extended(self):
        key = f"{FOLDER}/a5_export.csv"
        file, copy = (insert_s3_file(key, "export.csv") for _ in range(2))
        until = self.now + timedelta(days=14)
        make_public(file, until)
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            earlier = make_public_until(file.name, str(until - timedelta(days=7)))
            later = make_public_until(file.name, str(until + timedelta(days=7)))
        set_file_permission.assert_not_called()
        self.assertEqual(earlier["public_until"], until)
        self.assertEqual(later["public_until"], until + timedelta(days=7))
        self.assertEqual(
            frappe.db.get_value("File", copy.name, "public_until"),
            until + timedelta(days=7),
        )

    def test_a_public_file_without_a_date_stays_public_for_good(self):
        file = insert_s3_file(f"{FOLDER}/a6_manual.pdf", "manual.pdf")
        make_public(file)
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            result = make_public_until(file.name, str(self.now + timedelta(days=14)))
        set_file_permission.assert_not_called()
        self.assertEqual(result, {"file_url": file.file_url, "public_until": None})

    def test_the_date_must_be_in_the_future(self):
        file = insert_s3_file(f"{FOLDER}/a7_label.pdf", "label.pdf")
        for until in (str(self.now - timedelta(minutes=1)), "next week", "", None):
            with self.assertRaises(frappe.ValidationError):
                make_public_until(file.name, until)

    def test_a_utc_date_is_stored_in_system_time(self):
        file = insert_s3_file(f"{FOLDER}/a8_label.pdf", "label.pdf")
        until = self.now + timedelta(days=60)
        system_time = until.replace(tzinfo=ZoneInfo(get_system_timezone()))
        utc = system_time.astimezone(timezone.utc)
        with patch.object(S3Operations, "set_file_permission"):
            result = make_public_until(file.name, utc.isoformat().replace("+00:00", "Z"))
        self.assertEqual(result["public_until"], until)

    def test_making_a_file_private_clears_the_date(self):
        key = f"{FOLDER}/a9_label.pdf"
        file, copy = (insert_s3_file(key, "label.pdf") for _ in range(2))
        make_public(file, self.now + timedelta(days=14))
        with patch.object(S3Operations, "set_file_permission"):
            file.is_private = 1
            file.save()
        for name in (file.name, copy.name):
            self.assertEqual(
                frappe.db.get_value("File", name, ["is_private", "public_until"]),
                (1, None),
            )

    def test_the_job_makes_expired_files_private(self):
        key = f"{FOLDER}/b1_label.pdf"
        expired, copy = (insert_s3_file(key, "label.pdf") for _ in range(2))
        make_public(expired, self.now - timedelta(hours=1))
        current = insert_s3_file(f"{FOLDER}/b1_current.pdf", "current.pdf")
        make_public(current, self.now + timedelta(hours=1))
        undated = insert_s3_file(f"{FOLDER}/b1_manual.pdf", "manual.pdf")
        make_public(undated)
        outside = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/flyer.pdf"}
        ).insert()
        outside.db_set("public_until", self.now - timedelta(hours=1))

        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            run_job()
        # the copy went along with the first
        set_file_permission.assert_called_once_with(key, 1)
        for file, state in (
            (expired, (1, None)),
            (copy, (1, None)),
            (current, (0, self.now + timedelta(hours=1))),
            (undated, (0, None)),
            (outside, (0, self.now - timedelta(hours=1))),
        ):
            self.assertEqual(
                frappe.db.get_value("File", file.name, ["is_private", "public_until"]),
                state,
            )

    def test_a_failing_file_does_not_stop_the_job(self):
        failing = insert_s3_file(f"{FOLDER}/b2_failing.pdf", "failing.pdf")
        make_public(failing, self.now - timedelta(days=2))
        other = insert_s3_file(f"{FOLDER}/b2_other.pdf", "other.pdf")
        make_public(other, self.now - timedelta(days=1))

        def set_file_permission(key, private=True):
            if key == failing.s3_file_key:
                frappe.throw("Access denied: Could not change file permission")

        with patch.object(
            S3Operations, "set_file_permission", side_effect=set_file_permission
        ), patch("frappe.log_error") as log_error:
            run_job()
        log_error.assert_called_once()
        self.assertEqual(log_error.call_args.kwargs["reference_name"], failing.name)
        self.assertEqual(frappe.db.get_value("File", failing.name, "is_private"), 0)
        self.assertEqual(frappe.db.get_value("File", other.name, "is_private"), 1)

    def test_the_job_stops_at_its_time_budget(self):
        file = insert_s3_file(f"{FOLDER}/b3_label.pdf", "label.pdf")
        make_public(file, self.now - timedelta(hours=1))
        with patch("frappe_s3_attachment.public_until.TIME_BUDGET", 0):
            with patch.object(S3Operations, "set_file_permission") as set_file_permission:
                run_job()
        set_file_permission.assert_not_called()


def make_public(file, public_until=None):
    # through save(), which takes past dates that make_public_until refuses
    with patch.object(S3Operations, "set_file_permission"):
        file.update({"is_private": 0, "public_until": public_until})
        file.save()


def run_job():
    # the job commits each File, which would end the test's transaction
    with patch.object(frappe.db, "commit"):
        make_expired_files_private()
