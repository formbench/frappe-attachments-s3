from datetime import timedelta, timezone
from functools import partial
from itertools import chain, repeat
from unittest.mock import call, patch
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

import frappe
from frappe.permissions import setup_custom_perms
from frappe.tests.utils import FrappeTestCase
from frappe.utils import CallbackManager, get_system_timezone, now_datetime

from frappe_s3_attachment.controller import (
    S3Operations,
    get_attachment_url,
    get_attachments,
    get_temporary_url,
    make_expired_files_private,
    make_public_until,
)
from frappe_s3_attachment.overrides.file import S3File
from frappe_s3_attachment.public_until import ENABLE_JOB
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

    def test_a_reader_of_the_attached_document_gets_a_temporary_url(self):
        # core's File permission lets whoever reads the document read its private
        # Files, as for a Shipping Label's label
        todo = frappe.get_doc(
            {"doctype": "ToDo", "description": "S3 label", "allocated_to": USER_WITH_READ}
        ).insert()
        key = f"{FOLDER}/a16_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        file.db_set({"attached_to_doctype": "ToDo", "attached_to_name": todo.name})
        frappe.set_user(USER_WITH_READ)
        url = get_temporary_url(file.name)["url"]
        self.assertTrue(urlparse(url).path.endswith(key))
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            get_temporary_url(file.name)

    def test_a_reader_of_the_attached_document_needs_no_file_role(self):
        # as on prod, where a role reads only the Files its user owns, for a Website
        # User with no role of its own, like ehrencare's
        restrict_file_read_to_owner(self)
        user = frappe.get_doc(
            {
                "doctype": "User",
                "email": "s3-website-reader@example.com",
                "first_name": "S3",
                "user_type": "Website User",
                "send_welcome_email": 0,
            }
        ).insert()
        self.assertEqual(set(frappe.get_roles(user.name)), {"All", "Guest"})
        todo = frappe.get_doc(
            {"doctype": "ToDo", "description": "S3 label", "allocated_to": user.name}
        ).insert()
        key = f"{FOLDER}/a24_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        file.db_set({"attached_to_doctype": "ToDo", "attached_to_name": todo.name})
        self.assertFalse(frappe.has_permission("File", "read", doc=file, user=user.name))

        frappe.set_user(user.name)
        url = get_temporary_url(file.name)["url"]
        self.assertTrue(urlparse(url).path.endswith(key))
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            get_temporary_url(file.name)

    def test_a_reader_of_a_document_gets_its_s3_files(self):
        todo = frappe.get_doc(
            {"doctype": "ToDo", "description": "S3 files", "allocated_to": USER_WITH_READ}
        ).insert()
        private, public = (
            insert_s3_file(f"{FOLDER}/a17_{name}", name)
            for name in ("label.pdf", "photo.jpg")
        )
        until = self.now + timedelta(days=14)
        make_public(public, until)
        outside = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/manual.pdf"}
        ).insert()
        for file in (private, public, outside):
            file.db_set({"attached_to_doctype": "ToDo", "attached_to_name": todo.name})

        frappe.set_user(USER_WITH_READ)
        files = get_attachments("ToDo", todo.name)
        self.assertEqual(
            [
                (file.name, file.is_private, file.file_url, file.public_until)
                for file in files
            ],
            [(private.name, 1, None, None), (public.name, 0, public.file_url, until)],
        )
        self.assertEqual(
            set(files[0]),
            {
                "name",
                "file_name",
                "file_type",
                "is_private",
                "file_url",
                "public_until",
                "s3_file_key",
            },
        )

        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            get_attachments("ToDo", todo.name)

    def test_a_reader_of_a_document_gets_a_link_to_its_file_in_one_call(self):
        todo = frappe.get_doc(
            {"doctype": "ToDo", "description": "S3 link", "allocated_to": USER_WITH_READ}
        ).insert()
        key = f"{FOLDER}/a18_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        file.db_set({"attached_to_doctype": "ToDo", "attached_to_name": todo.name})
        unattached = insert_s3_file(f"{FOLDER}/a19_label.pdf", "label.pdf")

        frappe.set_user(USER_WITH_READ)
        for result in (
            get_attachment_url("ToDo", todo.name, file=file.name),
            get_attachment_url("ToDo", todo.name, key=key),
        ):
            self.assertTrue(urlparse(result["url"]).path.endswith(key))
            self.assertGreater(result["expires_in"], 0)

        frappe.set_user("Administrator")
        for file_or_key in (
            {"file": unattached.name},
            {"key": unattached.s3_file_key},
            {"key": key.upper()},
            {},
        ):
            with self.assertRaises(frappe.DoesNotExistError):
                get_attachment_url("ToDo", todo.name, **file_or_key)

        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            get_attachment_url("ToDo", todo.name, file=file.name)

    def test_the_files_of_a_missing_document_are_not_found(self):
        for doctype, name in (
            ("ToDo", "no-such-todo"),
            ("No Such DocType", "x"),
            ("ToDo", {"description": "S3 files"}),
        ):
            with self.assertRaises(frappe.DoesNotExistError):
                get_attachments(doctype, name)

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
        with patch("frappe_s3_attachment.controller.S3Operations") as s3:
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

    def test_a_failed_save_leaves_the_object_private(self):
        key = f"{FOLDER}/a10_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        callbacks = CallbackManager()
        with patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission, patch.object(
            frappe.db, "after_rollback", callbacks
        ), patch.object(
            S3File, "db_update", side_effect=frappe.ValidationError
        ):
            with self.assertRaises(frappe.ValidationError):
                make_public_until(file.name, str(self.now + timedelta(days=14)))
            # what the request's rollback runs
            callbacks.run()
        self.assertEqual(
            set_file_permission.call_args_list, [call(key, 0), call(key, True)]
        )

    def test_a_failed_commit_leaves_the_object_private(self):
        failed, committed = (
            insert_s3_file(f"{FOLDER}/a20_{name}", name)
            for name in ("failed.pdf", "committed.pdf")
        )
        until = str(self.now + timedelta(days=14))
        # the test's savepoints leave earlier tests' callbacks queued
        queues = {
            queue: CallbackManager()
            for queue in (
                "before_commit",
                "after_commit",
                "before_rollback",
                "after_rollback",
            )
        }
        with patch.multiple(frappe.db, **queues), patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission:
            make_public_until(failed.name, until)
            frappe.db.before_commit.add(partial(frappe.throw, "A hook failed"))
            with self.assertRaisesRegex(frappe.ValidationError, "A hook failed"):
                end_transaction(frappe.db.commit)
            end_transaction(frappe.db.rollback)
            # a rollback after the commit leaves the object public
            make_public_until(committed.name, until)
            end_transaction(frappe.db.commit)
            end_transaction(frappe.db.rollback)
        self.assertEqual(
            set_file_permission.call_args_list,
            [
                call(failed.s3_file_key, 0),
                call(failed.s3_file_key, True),
                call(committed.s3_file_key, 0),
            ],
        )

    def test_a_failed_acl_call_is_undone(self):
        key = f"{FOLDER}/a13_label.pdf"
        file = insert_s3_file(key, "label.pdf")
        with patch.object(
            S3Operations, "set_file_permission", side_effect=[TimeoutError, None]
        ) as set_file_permission:
            with self.assertRaises(TimeoutError):
                make_public_until(file.name, str(self.now + timedelta(days=14)))
        self.assertEqual(
            set_file_permission.call_args_list, [call(key, 0), call(key, True)]
        )

    def test_a_failed_undo_is_logged(self):
        file = insert_s3_file(f"{FOLDER}/a15_label.pdf", "label.pdf")
        with patch.object(
            S3Operations,
            "set_file_permission",
            side_effect=[TimeoutError, frappe.ValidationError],
        ), patch("frappe.logger") as logger:
            with self.assertRaises(TimeoutError):
                make_public_until(file.name, str(self.now + timedelta(days=14)))
        self.assertIn(file.name, logger.return_value.exception.call_args.args[0])

    def test_making_a_file_public_follows_cores_restriction(self):
        file = insert_s3_file(f"{FOLDER}/a11_label.pdf", "label.pdf")
        get_system_settings = frappe.get_system_settings

        def only_system_managers(key):
            if key == "only_allow_system_managers_to_upload_public_files":
                return 1
            return get_system_settings(key)

        # v15's only_for lets every user pass in tests
        with patch("frappe.get_system_settings", side_effect=only_system_managers), patch(
            "frappe.only_for", side_effect=frappe.PermissionError
        ) as only_for, patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission:
            # a REST client may send the checkbox as a string
            for is_private in (0, "0"):
                # a failed save leaves a newer `modified` on the doc
                file = frappe.get_doc("File", file.name)
                file.is_private = is_private
                with self.assertRaises((frappe.PermissionError, frappe.ValidationError)):
                    file.save()
        self.assertEqual(only_for.call_args_list, [call("System Manager")] * 2)
        set_file_permission.assert_not_called()

    def test_a_copy_takes_the_date_of_the_object(self):
        key = f"{FOLDER}/a12_flyer.pdf"
        file = insert_s3_file(key, "flyer.pdf")
        until = self.now + timedelta(days=14)
        make_public(file, until)
        copy = frappe.get_doc({"doctype": "File", "file_url": file.file_url}).insert()
        self.assertEqual(copy.public_until, until)
        keyed = frappe.get_doc(
            {
                "doctype": "File",
                "file_url": file.file_url,
                "s3_file_key": key,
                "public_until": self.now + timedelta(days=60),
            }
        ).insert()
        self.assertEqual(keyed.public_until, until)
        # the private URL links a private copy, and a private File carries no date
        private = insert_s3_file(key, "flyer.pdf")
        self.assertEqual(
            frappe.db.get_value("File", private.name, ["is_private", "public_until"]),
            (1, None),
        )

    def test_cores_attachment_copy_shares_the_object(self):
        key = f"{FOLDER}/a14_flyer.pdf"
        file = insert_s3_file(key, "flyer.pdf")
        until = self.now + timedelta(days=14)
        make_public(file, until)
        todo = frappe.get_doc({"doctype": "ToDo", "description": "S3 copy"}).insert()
        with patch.object(S3Operations, "upload_file") as upload_file:
            copy = file.create_attachment_copy("ToDo", todo.name)
        upload_file.assert_not_called()
        self.assertEqual(
            frappe.db.get_value(
                "File", copy.name, ["s3_file_key", "file_url", "public_until"]
            ),
            (key, file.file_url, until),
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

    def test_a_new_date_neither_shortens_nor_dates_a_copy(self):
        key = f"{FOLDER}/a21_label.pdf"
        file, earlier, later, undated = (
            insert_s3_file(key, "label.pdf") for _ in range(4)
        )
        make_public(file, self.now + timedelta(days=1))
        # backdating or a direct update can leave the copies apart
        later.db_set("public_until", self.now + timedelta(days=14))
        undated.db_set("public_until", None)
        # extended, then made public for good on this File alone
        for public_until in (self.now + timedelta(days=2), None):
            file.public_until = public_until
            file.save()
        for copy, date in (
            (earlier, self.now + timedelta(days=2)),
            (later, self.now + timedelta(days=14)),
            (undated, None),
        ):
            self.assertEqual(frappe.db.get_value("File", copy.name, "public_until"), date)

    def test_a_request_the_date_in_effect_covers_changes_nothing(self):
        # a copy with a later date, or none, keeps the object public that long
        for index, kept in enumerate((self.now + timedelta(days=14), None)):
            with self.subTest(kept=kept):
                key = f"{FOLDER}/a22_{index}_label.pdf"
                file, dated, copy = (insert_s3_file(key, "label.pdf") for _ in range(3))
                make_public(file, self.now + timedelta(days=1))
                copy.db_set("public_until", kept)
                # nothing to write, so no write access to the copies is needed either
                with patch.object(S3File, "save") as save:
                    result = make_public_until(
                        file.name, str(self.now + timedelta(days=2))
                    )
                save.assert_not_called()
                self.assertEqual(result["public_until"], kept)
                # once that copy is gone, the others' own dates are in force
                with patch.object(
                    S3Operations, "set_file_permission"
                ) as set_file_permission:
                    copy.delete()
                set_file_permission.assert_not_called()
                for name in (file.name, dated.name):
                    self.assertEqual(
                        frappe.db.get_value(
                            "File", name, ["is_private", "public_until"]
                        ),
                        (0, self.now + timedelta(days=1)),
                    )

    def test_making_a_private_copy_public_keeps_the_others_dates(self):
        key = f"{FOLDER}/a23_label.pdf"
        undated, later, earlier = (insert_s3_file(key, "label.pdf") for _ in range(3))
        make_public(undated)
        later.db_set("public_until", self.now + timedelta(days=14))
        earlier.db_set("public_until", self.now + timedelta(days=1))
        # the private URL links a private copy to the public object
        private = insert_s3_file(key, "label.pdf")
        until = self.now + timedelta(days=2)
        with patch.object(S3Operations, "set_file_permission"):
            result = make_public_until(private.name, str(until))
        # the undated copy keeps the object public for good
        self.assertIsNone(result["public_until"])
        for file, date in (
            (private, until),
            (undated, None),
            (later, self.now + timedelta(days=14)),
            (earlier, until),
        ):
            self.assertEqual(
                frappe.db.get_value("File", file.name, ["is_private", "public_until"]),
                (0, date),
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

        with patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission, patch(
            "frappe_s3_attachment.overrides.file.S3Operations"
        ) as new_client, patch(
            "frappe_s3_attachment.controller.S3Operations", wraps=S3Operations
        ) as job_client:
            run_job()
        # the copy went along with the first, through the job's own client
        set_file_permission.assert_called_once_with(key, 1)
        new_client.assert_not_called()
        config = S3Operations(**job_client.call_args.kwargs).s3_client.meta.config
        self.assertEqual(
            (config.connect_timeout, config.read_timeout),
            (5, 10),
        )
        self.assertEqual(config.retries["total_max_attempts"], 2)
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
        key = f"{FOLDER}/b2_label.pdf"
        # by name, as the job reads them
        failing, copy = sorted(
            (insert_s3_file(key, "label.pdf") for _ in range(2)),
            key=lambda file: file.name,
        )
        make_public(failing, self.now - timedelta(days=2))
        later = insert_s3_file(f"{FOLDER}/b2_later.pdf", "later.pdf")
        make_public(later, self.now - timedelta(days=1))
        save = S3File.save

        def fail_first(file, *args, **kwargs):
            if file.name == failing.name:
                frappe.throw("Lock wait timeout exceeded")
            return save(file, *args, **kwargs)

        # one File a batch: the copy takes the failed File along, so an offset that
        # counted the failure would skip `later`
        with patch("frappe_s3_attachment.public_until.BATCH_SIZE", 1), patch.object(
            S3File, "save", autospec=True, side_effect=fail_first
        ), patch.object(S3Operations, "set_file_permission"), patch(
            "frappe.log_error"
        ) as log_error:
            rollback = run_job()
        rollback.assert_called_once_with()
        log_error.assert_called_once()
        self.assertEqual(log_error.call_args.kwargs["reference_name"], failing.name)
        for file in (failing, copy, later):
            self.assertEqual(frappe.db.get_value("File", file.name, "is_private"), 1)

    def test_a_failed_commit_does_not_stop_the_job(self):
        first = insert_s3_file(f"{FOLDER}/b5_first.pdf", "first.pdf")
        make_public(first, self.now - timedelta(days=2))
        second = insert_s3_file(f"{FOLDER}/b5_second.pdf", "second.pdf")
        make_public(second, self.now - timedelta(days=1))
        # the File's commit fails, then the Error Log's
        commit = chain([frappe.ValidationError] * 2, repeat(None))
        with patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission, patch("frappe.log_error") as log_error, patch(
            "frappe.logger"
        ) as logger:
            rollback = run_job(commit=commit)
        rollback.assert_called_once_with()
        self.assertEqual(log_error.call_args.kwargs["reference_name"], first.name)
        logger.return_value.exception.assert_called_once_with(
            f"Could not make File {first.name} private"
        )
        set_file_permission.assert_called_with(second.s3_file_key, 1)

    def test_a_file_whose_document_is_gone_is_made_private(self):
        file = insert_s3_file(f"{FOLDER}/b4_label.pdf", "label.pdf")
        file.db_set({"attached_to_doctype": "ToDo", "attached_to_name": "deleted"})
        make_public(file, self.now - timedelta(hours=1))
        with patch.object(S3Operations, "set_file_permission"):
            run_job()
        self.assertEqual(frappe.db.get_value("File", file.name, "is_private"), 1)

    def test_the_job_updates_only_a_field_that_holds_the_files_url(self):
        # ToDo has no field "attachment", as for an Attach field in a child table
        todo = frappe.get_doc({"doctype": "ToDo", "description": "S3 child"}).insert()
        current, replaced, in_child = (
            insert_s3_file(f"{FOLDER}/b8_{name}", name)
            for name in ("current.png", "replaced.png", "child.pdf")
        )
        for file, doctype, name, field in (
            (current, "User", USER_WITH_READ, "user_image"),
            (replaced, "User", USER_WITHOUT_ACCESS, "user_image"),
            (in_child, "ToDo", todo.name, "attachment"),
        ):
            make_public(file, self.now - timedelta(hours=1))
            file.db_set(
                {
                    "attached_to_doctype": doctype,
                    "attached_to_name": name,
                    "attached_to_field": field,
                }
            )
        frappe.db.set_value("User", USER_WITH_READ, "user_image", current.file_url)
        frappe.db.set_value("User", USER_WITHOUT_ACCESS, "user_image", "/files/new.png")

        with patch.object(S3Operations, "set_file_permission"), patch(
            "frappe.log_error"
        ) as log_error:
            run_job()
        log_error.assert_not_called()
        self.assertEqual(
            frappe.db.get_value("User", USER_WITH_READ, "user_image"),
            frappe.db.get_value("File", current.name, "file_url"),
        )
        self.assertEqual(
            frappe.db.get_value("User", USER_WITHOUT_ACCESS, "user_image"),
            "/files/new.png",
        )
        self.assertEqual(frappe.db.get_value("File", in_child.name, "is_private"), 1)

    def test_a_copy_without_a_date_keeps_the_object_public(self):
        key = f"{FOLDER}/b6_label.pdf"
        dated, undated, later = (insert_s3_file(key, "label.pdf") for _ in range(3))
        make_public(dated, self.now - timedelta(hours=1))
        # a direct database update can date some copies only
        undated.db_set("public_until", None)
        later.db_set("public_until", self.now + timedelta(hours=1))
        for copy in (undated, later):
            with self.subTest(copy=copy.name):
                with patch.object(
                    S3Operations, "set_file_permission"
                ) as set_file_permission:
                    run_job()
                set_file_permission.assert_not_called()
                self.assertEqual(
                    frappe.db.get_value("File", dated.name, "is_private"), 0
                )
                copy.db_set("public_until", self.now - timedelta(hours=1))

        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            run_job()
        set_file_permission.assert_called_once_with(key, 1)

    def test_the_job_only_runs_where_the_site_config_enables_it(self):
        file = insert_s3_file(f"{FOLDER}/b7_label.pdf", "label.pdf")
        make_public(file, self.now - timedelta(hours=1))
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            run_job(enabled=False)
        set_file_permission.assert_not_called()
        self.assertEqual(frappe.db.get_value("File", file.name, "is_private"), 0)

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


def end_transaction(end):
    # commit's or rollback's steps without the SQL that would end the test's transaction
    with patch.object(frappe.db, "sql"):
        end()


def run_job(commit=None, enabled=True):
    # the job commits each File and rolls a failed one back, which would end the
    # test's transaction
    with patch.dict(frappe.local.conf, {ENABLE_JOB: enabled}), patch.object(
        frappe.db, "commit", side_effect=commit
    ), patch.object(frappe.db, "rollback") as rollback:
        make_expired_files_private()

    return rollback


def restrict_file_read_to_owner(test):
    setup_custom_perms("File")
    frappe.db.set_value(
        "Custom DocPerm", {"parent": "File", "role": "All"}, "if_owner", 1
    )
    frappe.clear_cache(doctype="File")
    # runs after tearDown's rollback, so the next test reads the standard permissions
    test.addCleanup(frappe.clear_cache, doctype="File")
