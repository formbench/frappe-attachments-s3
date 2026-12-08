from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from frappe_s3_attachment.controller import (
    S3Operations,
    generate_file,
    get_files_with_key,
)
from frappe_s3_attachment.patches.link_public_copies import execute as link_public_copies

KEY = "ci/2026/10/23/File/abcd1234_invoice.pdf"
USER_WITHOUT_ACCESS = "s3-no-access@example.com"
USER_WITH_COPY = "s3-copy-owner@example.com"
URL = "/api/method/frappe_s3_attachment.controller.generate_file?key={}&file_name={}"


class TestGenerateFile(FrappeTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # adds the S3 columns, which commits; keep it before the test data
        enable_s3()
        for user in (USER_WITHOUT_ACCESS, USER_WITH_COPY):
            insert_user(user)

        # the user's copy is the older row, so the check must look past the first match
        insert_s3_file(KEY, "invoice.pdf").db_set("owner", USER_WITH_COPY)
        # a private File on S3, owned by Administrator and attached to nothing
        insert_s3_file(KEY, "invoice.pdf")

    # after_insert refuses a File once it is inserted, so undo each test's rows
    def setUp(self):
        frappe.db.savepoint("s3_test")

    def tearDown(self):
        frappe.set_user("Administrator")
        frappe.db.rollback(save_point="s3_test")

    def test_user_without_read_access_is_refused(self):
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaises(frappe.PermissionError):
            generate_file(key=KEY, file_name="invoice.pdf")

    def test_permitted_user_is_redirected_to_a_signed_url(self):
        generate_file(key=KEY, file_name="invoice.pdf")
        self.assertEqual(frappe.local.response["type"], "redirect")
        self.assertIn("abcd1234_invoice.pdf", frappe.local.response["location"])

    def test_owner_of_a_copy_is_redirected(self):
        frappe.set_user(USER_WITH_COPY)
        generate_file(key=KEY, file_name="invoice.pdf")
        self.assertEqual(frappe.local.response["type"], "redirect")

    def test_unknown_key_is_not_found(self):
        with self.assertRaises(frappe.DoesNotExistError):
            generate_file(key="ci/2026/10/23/File/unknown.pdf")

    # the message tells our check apart from core's create-permission check
    def test_copy_under_another_name_needs_read_access(self):
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaisesRegex(frappe.PermissionError, "Not permitted"):
            frappe.get_doc(
                {
                    "doctype": "File",
                    "file_name": "renamed.pdf",
                    "file_url": URL.format(KEY, "renamed.pdf"),
                }
            ).insert()

    def test_copy_under_another_name_is_linked_for_a_reader(self):
        frappe.set_user(USER_WITH_COPY)
        # a URL of its own: core refuses other users a copy of an existing private URL
        # before our check runs
        file = frappe.get_doc(
            {
                "doctype": "File",
                "file_name": "reader-copy.pdf",
                "file_url": URL.format(KEY, "reader-copy.pdf"),
            }
        ).insert()
        self.assertEqual(file.s3_file_key, KEY)

    def test_the_key_of_a_file_cannot_change(self):
        frappe.set_user(USER_WITH_COPY)
        own = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/own.pdf"}
        ).insert()
        copy = insert_s3_file(KEY, "kept.pdf")
        # taking an object, or dropping one so the expiry job no longer sees it
        for file, key in ((own, KEY), (copy, None)):
            file.s3_file_key = key
            with self.assertRaisesRegex(frappe.ValidationError, "cannot be changed"):
                file.save()

    def test_a_fragment_is_not_part_of_the_key(self):
        file_url = URL.format(KEY, "page.pdf") + "#page=2"
        file = frappe.get_doc({"doctype": "File", "file_url": file_url}).insert()
        self.assertEqual(file.s3_file_key, KEY)

    def test_setting_a_key_needs_read_access(self):
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaisesRegex(frappe.PermissionError, "Not permitted"):
            frappe.get_doc(
                {
                    "doctype": "File",
                    "file_url": "https://example.com/invoice.pdf",
                    "s3_file_key": KEY,
                }
            ).insert()

    # only the upload sets one, as insert_s3_file does for every test
    def test_a_key_no_file_has_is_refused(self):
        unknown = "ci/2026/10/23/File/uvwx1234_secret.pdf"
        private_url = URL.format(unknown, "secret.pdf")
        public_url = S3Operations().get_file_url(unknown, is_private=False)
        frappe.set_user(USER_WITH_COPY)
        # with the key, or by either URL alone
        for doc in (
            {"file_url": private_url, "s3_file_key": unknown},
            {"file_url": private_url},
            {"file_url": public_url},
        ):
            with self.assertRaisesRegex(frappe.ValidationError, "of an existing File"):
                frappe.get_doc({"doctype": "File", **doc}).insert()

    def test_a_new_copy_must_point_to_its_key(self):
        other = "ci/2026/10/23/File/yzab5678_other.pdf"
        with self.assertRaisesRegex(frappe.ValidationError, "point to its S3 key"):
            frappe.get_doc(
                {
                    "doctype": "File",
                    "file_url": URL.format(other, "invoice.pdf"),
                    "s3_file_key": KEY,
                }
            ).insert()

    def test_a_key_with_markup_is_refused(self):
        # core would strip the tag after validate and store KEY
        frappe.set_user(USER_WITHOUT_ACCESS)
        with self.assertRaisesRegex(frappe.ValidationError, "Invalid S3 key"):
            frappe.get_doc(
                {
                    "doctype": "File",
                    "file_url": "https://example.com/markup.pdf",
                    "s3_file_key": f"<x>{KEY}</x>",
                }
            ).insert()

    def test_a_public_file_cannot_take_a_private_key(self):
        frappe.set_user(USER_WITH_COPY)
        with self.assertRaisesRegex(frappe.ValidationError, "private S3 object"):
            frappe.get_doc(
                {
                    "doctype": "File",
                    "file_url": "https://example.com/public.pdf",
                    "is_private": 0,
                    "s3_file_key": KEY,
                }
            ).insert()

    def test_a_key_differing_in_case_is_another_object(self):
        # MariaDB's collation matches the two keys, S3 does not
        variant = KEY.replace("invoice", "Invoice")
        insert_s3_file(variant, "Invoice.pdf")
        frappe.set_user(USER_WITH_COPY)
        with self.assertRaises(frappe.PermissionError):
            generate_file(key=variant, file_name="Invoice.pdf")

    def test_deleting_a_copy_keeps_the_object_for_the_others(self):
        key = "ci/2026/10/23/File/efgh5678_shared.pdf"
        first, last = (insert_s3_file(key, "shared.pdf") for _ in range(2))
        with patch.object(S3Operations, "delete_file") as delete_file:
            first.delete()
            delete_file.assert_not_called()
            last.delete()
        delete_file.assert_called_once_with(key)

    def test_a_kept_object_turns_private_with_its_last_public_file(self):
        kept, deleted, private = (
            f"ci/2026/10/23/File/uvwx9012_{name}.pdf"
            for name in ("kept", "deleted", "private")
        )
        file, copy = (insert_s3_file(kept, "kept.pdf") for _ in range(2))
        other = insert_s3_file(deleted, "deleted.pdf")
        with patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission, patch.object(S3Operations, "delete_file"):
            for public in (file, other):
                public.is_private = 0
                public.save()
            set_file_permission.reset_mock()
            copy.delete()
            set_file_permission.assert_not_called()
            file.delete()
            insert_s3_file(private, "private.pdf").delete()
            # "Delete From Cloud" takes the object itself
            frappe.db.set_single_value(
                "S3 File Attachment Settings", "delete_file_from_cloud", 1
            )
            other.delete()
        set_file_permission.assert_called_once_with(kept, True)

    def test_a_private_copy_does_not_keep_the_object_public(self):
        key = "ci/2026/10/23/File/uvwx9012_mixed.pdf"
        file = insert_s3_file(key, "mixed.pdf")
        with patch.object(
            S3Operations, "set_file_permission"
        ) as set_file_permission, patch.object(
            S3Operations, "delete_file"
        ) as delete_file:
            file.is_private = 0
            file.save()
            # the private URL links a private copy to the public object
            private = insert_s3_file(key, "mixed.pdf")
            # a failed ACL call keeps the File, so the delete can be tried again
            set_file_permission.side_effect = frappe.ValidationError
            with self.assertRaises(frappe.ValidationError):
                file.delete()
            self.assertTrue(frappe.db.exists("File", file.name))
            set_file_permission.reset_mock(side_effect=True)
            file.delete()
            set_file_permission.assert_called_once_with(key, True)
            delete_file.assert_not_called()
            private.delete()
        set_file_permission.assert_called_once_with(key, True)
        delete_file.assert_called_once_with(key)

    def test_making_a_copy_public_needs_write_access_to_the_others(self):
        frappe.set_user(USER_WITH_COPY)
        file = insert_s3_file(KEY, "public-copy.pdf")
        file.is_private = 0
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            with self.assertRaisesRegex(frappe.PermissionError, "Not permitted"):
                file.save()
        set_file_permission.assert_not_called()

    def test_making_a_file_public_makes_only_its_copies_public(self):
        key = "ci/2026/10/23/File/ijkl9012_flyer.pdf"
        file, copy = (insert_s3_file(key, "flyer.pdf") for _ in range(2))
        # MariaDB's collation matches this key too
        other = insert_s3_file(key.replace("flyer", "Flyer"), "Flyer.pdf")
        file.is_private = 0
        with patch.object(S3Operations, "set_file_permission") as set_file_permission:
            file.save()
        set_file_permission.assert_called_once_with(key, 0)
        self.assertEqual(
            frappe.db.get_value("File", copy.name, ["is_private", "file_url"]),
            (0, file.file_url),
        )
        self.assertEqual(frappe.db.get_value("File", other.name, "is_private"), 1)

    def test_a_public_s3_url_is_linked_to_its_key(self):
        key = "ci/2026/10/23/File/mnop3456_logo.png"
        original = insert_s3_file(key, "logo.png")
        original.is_private = 0
        with patch.object(S3Operations, "set_file_permission"):
            original.save()
        file = frappe.get_doc({"doctype": "File", "file_url": original.file_url}).insert()
        self.assertEqual(file.s3_file_key, key)
        # only the exact download route carries a key
        lookalike = URL.format(key, "logo.png").replace("generate_file", "generate_file2")
        file = frappe.get_doc({"doctype": "File", "file_url": lookalike}).insert()
        self.assertFalse(file.s3_file_key)

    def test_a_public_url_to_a_private_object_needs_read_access(self):
        frappe.set_user(USER_WITHOUT_ACCESS)
        file_url = S3Operations().get_file_url(KEY, is_private=False)
        with self.assertRaisesRegex(frappe.PermissionError, "Not permitted"):
            frappe.get_doc({"doctype": "File", "file_url": file_url}).insert()

    # core's attach_files_to_document makes a File with an http(s) URL public
    def test_a_public_url_cannot_open_a_private_object(self):
        frappe.set_user(USER_WITH_COPY)
        file_url = S3Operations().get_file_url(KEY, is_private=False)
        with self.assertRaisesRegex(frappe.ValidationError, "private S3 object"):
            frappe.get_doc(
                {"doctype": "File", "file_url": file_url, "is_private": 1}
            ).insert()

    def test_a_private_copy_cannot_move_to_an_http_url(self):
        frappe.set_user(USER_WITH_COPY)
        file = insert_s3_file(KEY, "moved.pdf")
        file.file_url = "https://example.com/moved.pdf"
        with self.assertRaisesRegex(frappe.ValidationError, "private S3 object"):
            file.save()

    def test_the_patch_links_existing_public_copies(self):
        key = "ci/2026/10/23/File/qrst7890_banner.png"
        # a public copy from before copies got a key
        file = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/banner.png"}
        ).insert()
        file.db_set("file_url", S3Operations().get_file_url(key, is_private=False))
        # a copy from before KEY's object was made private
        stale = frappe.get_doc(
            {"doctype": "File", "file_url": "https://example.com/stale.pdf"}
        ).insert()
        stale.db_set("file_url", S3Operations().get_file_url(KEY, is_private=False))
        link_public_copies()
        self.assertEqual(frappe.db.get_value("File", file.name, "s3_file_key"), key)
        self.assertFalse(frappe.db.get_value("File", stale.name, "s3_file_key"))


def enable_s3():
    settings = frappe.get_single("S3 File Attachment Settings")
    # dummy credentials: signing a URL needs no network call
    settings.update(
        {
            "enable_s3_file_attachment": 1,
            "bucket_name": "ci-bucket",
            "aws_key": "ci",
            "aws_secret": "ci",
            "region_name": "eu-central-1",
        }
    )
    settings.save()


def insert_user(email):
    if not frappe.db.exists("User", email):
        frappe.get_doc(
            {
                "doctype": "User",
                "email": email,
                "first_name": "S3",
                "send_welcome_email": 0,
            }
        ).insert()


def insert_s3_file(key, file_name):
    # an upload brings the first File of an object, copies link to it by URL
    if not get_files_with_key(key):
        with patch.object(S3Operations, "upload_file", return_value=key):
            file = frappe.get_doc(
                {
                    "doctype": "File",
                    "file_name": "upload.txt",
                    "content": frappe.generate_hash(),
                    "is_private": 1,
                }
            ).insert()
        # the name and URL a copy would have
        file.db_set({"file_name": file_name, "file_url": URL.format(key, file_name)})
        return file

    return frappe.get_doc(
        {
            "doctype": "File",
            "file_name": file_name,
            "file_url": URL.format(key, file_name),
            "is_private": 1,
        }
    ).insert()
