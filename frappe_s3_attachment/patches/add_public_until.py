import frappe

from frappe_s3_attachment.frappe_s3_attachment.doctype.s3_file_attachment_settings.s3_file_attachment_settings import (
    setup_custom_fields,
)


def execute():
    # sites that enabled S3 before the field existed; others get it when they enable S3
    if frappe.db.exists("Custom Field", {"dt": "File", "fieldname": "s3_file_key"}):
        setup_custom_fields()
