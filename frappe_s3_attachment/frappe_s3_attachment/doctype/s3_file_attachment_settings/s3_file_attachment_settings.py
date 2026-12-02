# -*- coding: utf-8 -*-
# Copyright (c) 2018, Frappe and contributors
# For license information, please see license.txt

from __future__ import unicode_literals

from frappe.custom.doctype.custom_field.custom_field import create_custom_fields
from frappe.model.document import Document


class S3FileAttachmentSettings(Document):
    def is_enabled(self):
        return bool(self.enable_s3_file_attachment)

    def validate(self):
        if self.is_enabled():
            setup_custom_fields()

        if self.folder_name:
            self.folder_name = self.folder_name.strip("/")

        if self.bucket_name:
            self.bucket_name = self.bucket_name.strip("/")


def setup_custom_fields():
    custom_fields = {
        "File": [
            dict(
                fieldname="s3_file_key",
                label="S3 File Key",
                fieldtype="Data",
                # keys (`folder/YYYY/MM/DD/doctype/hash_filename`) can exceed 140
                length=255,
                # generate_file looks Files up by key
                search_index=1,
                insert_after="content_hash",
                read_only=1,
                print_hide=1,
                translatable=0,
            ),
            dict(
                fieldname="public_until",
                label="Public until",
                fieldtype="Datetime",
                description="The file becomes private at this time. "
                "Empty: public with no end.",
                # make_expired_files_private looks Files up by it
                search_index=1,
                insert_after="is_private",
                # only S3 Files are made private when it passes
                depends_on="eval:doc.s3_file_key && !doc.is_private",
                print_hide=1,
            ),
        ],
    }

    create_custom_fields(custom_fields)
