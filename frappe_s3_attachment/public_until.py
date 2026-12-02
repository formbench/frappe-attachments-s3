"""Temporary links to S3 Files, and public Files that turn private at `public_until`.

Re-exported from `controller`, which is the path clients and hooks use.
"""

import datetime
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo

import frappe
from frappe import _
from frappe.utils import get_datetime, get_system_timezone, now_datetime

from frappe_s3_attachment.controller import S3Operations, check_key_access
from frappe_s3_attachment.utils import strip_non_ascii

# stays under the long queue's 25-minute timeout, with room for the File in progress
TIME_BUDGET = 20 * 60
BATCH_SIZE = 500


@frappe.whitelist(methods=["GET", "POST"])
def get_temporary_url(file):
    file = get_s3_file(file)
    check_key_access(file.s3_file_key)

    s3 = S3Operations()
    url = s3.get_signed_file_url(
        file.s3_file_key, content_disposition=inline_disposition(file.file_name)
    )
    return {"url": url, "expires_in": s3.signed_url_expiry}


@frappe.whitelist(methods=["POST"])
def make_public_until(file, until):
    until = parse_until(until)
    file = get_s3_file(file)
    # checked here too, as the no-op paths don't save
    file.check_permission("write")

    if file.is_private:
        file.update({"is_private": 0, "public_until": until})
        file.save()
    elif file.public_until and until > file.public_until:
        file.public_until = until
        file.save()

    return {"file_url": file.file_url, "public_until": file.public_until}


def make_expired_files_private():
    if not frappe.get_meta("File").has_field("public_until"):
        return

    now = now_datetime()
    deadline = time.monotonic() + TIME_BUDGET
    # failed Files stay public and sort first, so the next batch starts past them
    failed = 0
    while names := get_expired_files(now, offset=failed):
        for name in names:
            if time.monotonic() >= deadline:
                return

            if not make_private(name, now):
                failed += 1


def get_s3_file(name):
    # a whitelisted caller can send a dict, which get_doc would read as filters, or ""
    file = frappe.get_doc("File", name) if name and isinstance(name, str) else None
    if not file or not file.get("s3_file_key"):
        frappe.throw(_("File not found"), frappe.DoesNotExistError)

    return file


def inline_disposition(file_name):
    if not file_name:
        return "inline"

    # header values are ASCII; RFC 6266's filename* carries the real name
    return (
        f'inline; filename="{strip_non_ascii(file_name)}"; '
        f"filename*=UTF-8''{quote(file_name, safe='')}"
    )


def parse_until(until):
    try:
        until = get_datetime(until)
    except (TypeError, ValueError):
        until = None

    if not isinstance(until, datetime.datetime):
        frappe.throw(_("Public until must be a date and time"))

    # a client may send UTC (`…Z`); the column holds system time
    if until.tzinfo:
        until = until.astimezone(ZoneInfo(get_system_timezone())).replace(tzinfo=None)

    if until <= now_datetime():
        frappe.throw(_("Public until must be in the future"))

    return until


def get_expired_files(now, offset):
    # Files outside S3 have no ACL to flip. The index on public_until keeps this off
    # the millions of undated Files.
    return frappe.db.sql_list(
        """
        SELECT name FROM `tabFile`
        WHERE public_until <= %(now)s AND is_private = 0 AND s3_file_key != ''
        ORDER BY public_until, name
        LIMIT %(limit)s OFFSET %(offset)s
        """,
        {"now": now, "limit": BATCH_SIZE, "offset": offset},
    )


def make_private(name, now):
    frappe.db.savepoint("make_file_private")
    try:
        file = frappe.get_doc("File", name)
        # skip a copy an earlier File took along, or a date extended since the query
        if not file.is_private and file.public_until and file.public_until <= now:
            file.is_private = 1
            # a backlog of millions of Files would fill tabVersion with flips
            file.save(ignore_version=True)
    except Exception:
        frappe.db.rollback(save_point="make_file_private")
        frappe.log_error(
            f"Could not make File {name} private",
            reference_doctype="File",
            reference_name=name,
        )
        return False

    # the object is private on S3 already; a later timeout must not roll the row back
    frappe.db.commit()
    return True
