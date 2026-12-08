"""A document's S3 Files, temporary links to them, and public Files that turn private at
`public_until`.

Re-exported from `controller`, which is the path clients and hooks use, so this module
imports `controller` inside its functions.
"""

import datetime
import time
from urllib.parse import quote
from zoneinfo import ZoneInfo

import frappe
from frappe import _
from frappe.utils import get_datetime, get_system_timezone, now_datetime

from frappe_s3_attachment.utils import strip_non_ascii

# stays under the long queue's 25-minute timeout, with room for the File in progress
TIME_BUDGET = 20 * 60
BATCH_SIZE = 500
ENABLE_JOB = "s3_make_expired_files_private"


@frappe.whitelist(methods=["GET", "POST"])
def get_temporary_url(file):
    from frappe_s3_attachment.controller import S3Operations, check_key_access

    file = get_s3_file(file)
    check_key_access(file.s3_file_key)

    s3 = S3Operations()
    url = s3.get_signed_file_url(
        file.s3_file_key, content_disposition=inline_disposition(file.file_name)
    )
    return {"url": url, "expires_in": s3.signed_url_expiry}


@frappe.whitelist(methods=["GET", "POST"])
def get_attachments(doctype, name):
    # a whitelisted caller can send a dict, which exists would read as filters; checking
    # the DocType first keeps the name out of a table name
    if not (
        isinstance(doctype, str)
        and isinstance(name, str)
        and frappe.db.exists("DocType", doctype)
        and frappe.db.exists(doctype, name)
    ):
        frappe.throw(_("Document not found"), frappe.DoesNotExistError)

    if not frappe.has_permission(doctype, "read", doc=name):
        frappe.throw(_("Not permitted"), frappe.PermissionError)

    # a reader of the document may see its Files, whatever the File permissions say
    files = frappe.get_all(
        "File",
        filters={
            "attached_to_doctype": doctype,
            "attached_to_name": name,
            "s3_file_key": ("is", "set"),
        },
        fields=[
            "name",
            "file_name",
            "file_type",
            "is_private",
            "file_url",
            "public_until",
            "s3_file_key",
        ],
        order_by="creation, name",
    )
    for file in files:
        # consumers open a private File through get_temporary_url
        if file.is_private:
            file.file_url = None

    return files


@frappe.whitelist(methods=["GET", "POST"])
def get_attachment_url(doctype, name, file=None, key=None):
    # get_attachments and get_temporary_url in one round trip, for a printer waiting
    # on the link. A File docname wins; the S3 key finds Files of older clients.
    if not (file and isinstance(file, str)) and not (key and isinstance(key, str)):
        frappe.throw(_("File not found"), frappe.DoesNotExistError)

    attachment = next(
        (
            attachment
            for attachment in get_attachments(doctype, name)
            if (attachment.name == file if file else attachment.s3_file_key == key)
        ),
        None,
    )
    if not attachment:
        frappe.throw(_("File not found"), frappe.DoesNotExistError)

    return get_temporary_url(attachment.name)


@frappe.whitelist(methods=["POST"])
def make_public_until(file, until):
    until = parse_until(until)
    file = get_s3_file(file)
    # checked here too, as the no-op paths don't save
    file.check_permission("write")

    if file.is_private:
        file.update({"is_private": 0, "public_until": until})
    else:
        # copies share the object, so the date in effect across them may cover the
        # request already
        in_effect = get_public_until(file.s3_file_key)
        if not in_effect or in_effect >= until:
            return {"file_url": file.file_url, "public_until": in_effect}

        file.public_until = until

    file.save()
    # an undated or later public copy can keep the object public longer than this File
    return {
        "file_url": file.file_url,
        "public_until": get_public_until(file.s3_file_key),
    }


def make_expired_files_private():
    from frappe_s3_attachment.controller import S3Operations

    # opt-in per site: site_config.json is not part of a database backup, so a test site
    # restored from prod, which may reach prod's bucket, flips no ACLs
    if not frappe.conf.get(ENABLE_JOB):
        return

    if not frappe.get_meta("File").has_field("public_until"):
        return

    now = now_datetime()
    deadline = time.monotonic() + TIME_BUDGET
    # a slow S3 costs the run seconds a File, not minutes
    s3 = S3Operations(
        connect_timeout=5, read_timeout=10, retries={"total_max_attempts": 2}
    )
    after = None
    while rows := get_expired_files(now, after):
        for _date, name in rows:
            if time.monotonic() >= deadline:
                return

            make_private(name, now, s3)

        # failed Files stay public; paging past them reads each File once a run
        after = rows[-1]


def has_copy_kept_public(file, now):
    copies = frappe.get_all(
        "File",
        filters={
            "s3_file_key": file.s3_file_key,
            "is_private": 0,
            "name": ("!=", file.name),
        },
        fields=["s3_file_key", "public_until"],
    )
    # the column's collation matches more keys than S3 does
    return any(
        copy.s3_file_key == file.s3_file_key
        and not (copy.public_until and copy.public_until <= now)
        for copy in copies
    )


def get_public_until(key):
    # the date in effect across the public copies, as the job sees it: the latest, or
    # none while one has none
    files = frappe.get_all(
        "File",
        filters={"s3_file_key": key, "is_private": 0},
        fields=["s3_file_key", "public_until"],
    )
    # the column's collation matches more keys than S3 does
    dates = [file.public_until for file in files if file.s3_file_key == key]
    return None if None in dates else max(dates, default=None)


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


def get_expired_files(now, after):
    # Files outside S3 have no ACL to flip. The index on public_until keeps this off
    # the millions of undated Files.
    date, name = after or (None, None)
    page = "AND public_until >= %(date)s AND (public_until > %(date)s OR name > %(name)s)"
    return frappe.db.sql(
        f"""
        SELECT public_until, name FROM `tabFile`
        WHERE public_until <= %(now)s AND is_private = 0 AND s3_file_key != ''
            {page if after else ""}
        ORDER BY public_until, name
        LIMIT %(limit)s
        """,
        {"now": now, "date": date, "name": name, "limit": BATCH_SIZE},
    )


def make_private(name, now, s3):
    try:
        file = frappe.get_doc("File", name)
        # skip a copy an earlier File took along, or a date extended since the query
        expired = not file.is_private and file.public_until and file.public_until <= now
        if expired and has_copy_kept_public(file, now):
            # the copies share the object, so a copy without a date, or with a later
            # one, keeps it public; logged to the file as the job meets it every run
            frappe.logger("frappe_s3_attachment").warning(
                f"File {name}: a public copy of {file.s3_file_key} has no date or a "
                "later one, so it stays public"
            )
        elif expired:
            file.is_private = 1
            file.flags.s3 = s3
            # a backlog of millions of Files would fill tabVersion with flips
            file.save(ignore_version=True)

        # the object is private on S3 already; a later timeout must not roll the row back
        frappe.db.commit()
    except Exception:
        # a deadlock ends the whole transaction, savepoints included
        frappe.db.rollback()
        message = f"Could not make File {name} private"
        try:
            frappe.log_error(message, reference_doctype="File", reference_name=name)
            # keeps the Error Log if a later File ends the run
            frappe.db.commit()
        except Exception:
            # the database may be what failed; the run goes on with the next File
            frappe.logger("frappe_s3_attachment").exception(message)
