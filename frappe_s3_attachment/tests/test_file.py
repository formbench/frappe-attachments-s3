from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from frappe_s3_attachment.controller import S3Operations
from frappe_s3_attachment.tests.test_controller import enable_s3

FILE_NAME = "stock_projected_qty_2026-12-09-19-47.json.gz"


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
            if not second:
                second.append(insert_file("second"))
            with open(file_path, "rb") as f:
                content = f.read().decode()
            uploads.append(file_name)
            return f"ci/{content}/{file_name}"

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


def insert_file(content):
    return frappe.get_doc(
        {
            "doctype": "File",
            "file_name": FILE_NAME,
            "content": content,
            "is_private": 1,
        }
    ).insert()
