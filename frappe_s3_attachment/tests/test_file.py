from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from frappe_s3_attachment.controller import S3Operations
from frappe_s3_attachment.tests.test_controller import enable_s3

FILE_NAME = "stock_projected_qty_2026-12-09-19-47.json.gz"
PROTECTED_DOCTYPE = "S3 Protected Test"
PROTECTED_KEY = "ci/protected/delivery_note.txt"


class TestSaveFileOnFilesystem(FrappeTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        enable_s3()

    def setUp(self):
        frappe.db.savepoint("s3_file_test")

    def tearDown(self):
        frappe.db.rollback(save_point="s3_file_test")

    # core finds the name free for both Files before either writes; the second one is
    # inserted while the first one uploads
    def test_files_inserted_at_the_same_time_upload_their_own_content(self):
        uploads = []
        second = []

        def upload(file_path, file_name, *args):
            uploads.append(file_name)
            if len(uploads) == 1:
                second.append(insert_file("second"))
            with open(file_path, "rb") as f:
                return f"ci/{f.read().decode()}/{file_name}"

        with (
            patch(
                "frappe.core.doctype.file.file.generate_file_name",
                side_effect=lambda name, **kwargs: name,
            ),
            patch.object(S3Operations, "upload_file", side_effect=upload),
        ):
            first = insert_file("first")

        self.assertEqual(uploads, [FILE_NAME, FILE_NAME])
        self.assertEqual(first.s3_file_key, f"ci/first/{FILE_NAME}")
        self.assertEqual(second[0].s3_file_key, f"ci/second/{FILE_NAME}")
        self.assertEqual(first.file_name, FILE_NAME)

    def test_a_file_that_stays_local_keeps_its_path(self):
        file = insert_local_file()

        self.assertEqual(file.file_url, f"/private/files/{file.file_name}")
        self.assertTrue(file.exists_on_disk())

    # "Optimize" on an image rewrites an existing File this way
    def test_rewriting_an_existing_file_keeps_its_path(self):
        file = insert_local_file()
        file_url = file.file_url

        file.save_file(content=frappe.generate_hash(), overwrite=True)

        self.assertEqual(file.file_url, file_url)


class TestProtectedAttachment(FrappeTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # creating a DocType commits; keep it before the settings and test data
        if not frappe.db.exists("DocType", PROTECTED_DOCTYPE):
            frappe.get_doc(
                {
                    "doctype": "DocType",
                    "name": PROTECTED_DOCTYPE,
                    "module": "Frappe S3 Attachment",
                    "custom": 1,
                    "is_submittable": 1,
                    "protect_attached_files": 1,
                    "fields": [
                        {"fieldname": "title", "label": "Title", "fieldtype": "Data"}
                    ],
                    "permissions": [
                        {"role": "System Manager", "read": 1, "write": 1, "submit": 1}
                    ],
                }
            ).insert()
            cls.addClassCleanup(delete_protected_doctype)
        enable_s3()

    def setUp(self):
        frappe.db.savepoint("s3_protected_test")

    def tearDown(self):
        frappe.db.rollback(save_point="s3_protected_test")

    def test_a_file_of_a_submitted_document_is_uploaded(self):
        file = insert_protected_file(insert_submitted_document())

        self.assertEqual(file.s3_file_key, PROTECTED_KEY)

    def test_the_file_of_a_submitted_document_stays_protected(self):
        file = insert_protected_file(insert_submitted_document())

        file.attached_to_name = insert_submitted_document()
        with self.assertRaisesRegex(frappe.ValidationError, "protected document"):
            file.save()


def delete_protected_doctype():
    # dropping the table commits, so roll the class's changes back first
    frappe.db.rollback()
    frappe.delete_doc(
        "DocType", PROTECTED_DOCTYPE, force=True, delete_permanently=True
    )
    frappe.db.commit()


def insert_submitted_document():
    doc = frappe.get_doc({"doctype": PROTECTED_DOCTYPE}).insert()
    doc.submit()
    return doc.name


def insert_protected_file(name):
    with patch.object(S3Operations, "upload_file", return_value=PROTECTED_KEY):
        return frappe.get_doc(
            {
                "doctype": "File",
                "file_name": "delivery_note.txt",
                "content": frappe.generate_hash(),
                "attached_to_doctype": PROTECTED_DOCTYPE,
                "attached_to_name": name,
                "is_private": 1,
            }
        ).insert()


def insert_file(content):
    return frappe.get_doc(
        {
            "doctype": "File",
            "file_name": FILE_NAME,
            "content": content,
            "is_private": 1,
        }
    ).insert()


def insert_local_file():
    conf = {"ignore_s3_upload_for_doctype": ["User"]}
    with patch.dict(frappe.local.conf, conf):
        return frappe.get_doc(
            {
                "doctype": "File",
                "file_name": f"{frappe.generate_hash(length=8)}.txt",
                "content": frappe.generate_hash(),
                "attached_to_doctype": "User",
                "attached_to_name": "Administrator",
                "is_private": 1,
            }
        ).insert()
