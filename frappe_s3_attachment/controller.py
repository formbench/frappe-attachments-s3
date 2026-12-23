from __future__ import unicode_literals

import os
import re

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
import magic
from urllib.parse import urlparse, parse_qs, quote, unquote

import frappe
from frappe import _, bold
from frappe.utils import cint, get_site_path, now_datetime

# clients and hooks reach the endpoints and the job by this module's path
from frappe_s3_attachment.public_until import (  # noqa: F401
    get_attachment_url,
    get_attachments,
    get_public_until,
    get_temporary_url,
    make_expired_files_private,
    make_public_until,
)
from frappe_s3_attachment.utils import strip_special_chars, strip_non_ascii


class S3Operations(object):
    def __init__(self, **client_config):
        self.settings = frappe.get_doc("S3 File Attachment Settings")
        self.init_s3_client(**client_config)

    def init_s3_client(self, **client_config):
        """
        Initialise s3_client
        """
        params = frappe._dict(
            service_name="s3",
            config=Config(signature_version="s3v4", **client_config),
        )
        if self.settings.endpoint_url:
            params.endpoint_url = self.settings.endpoint_url

        if self.settings.aws_key and self.settings.aws_secret:
            params.aws_access_key_id = self.settings.aws_key
            params.aws_secret_access_key = self.settings.get_password("aws_secret")

        if self.settings.region_name:
            params.region_name = self.settings.region_name

        self.s3_client = boto3.client(**params)

    def key_generator(self, file_name, parent_doctype, parent_name):
        """
        Generate keys for s3 objects uploaded with file name attached.
        """
        hook_cmd = frappe.get_hooks().get("s3_key_generator")
        if hook_cmd:
            try:
                key = frappe.get_attr(hook_cmd[0])(
                    file_name=file_name,
                    parent_doctype=parent_doctype,
                    parent_name=parent_name,
                )
                if key:
                    return key.strip("/")
            except Exception:
                pass

        file_name = f"{frappe.generate_hash(length=8)}_{file_name}"

        try:
            path = frappe.db.get_value(
                parent_doctype,
                filters={"name": parent_name},
                fieldname=["s3_folder_path"],
            )
            if path:
                return os.path.join(path.strip("/"), file_name)

        except Exception:
            # `s3_folder_path` field is not exist in the parent doctype
            pass

        return os.path.join(
            self.settings.folder_name or "",
            now_datetime().strftime("%Y/%m/%d"),
            parent_doctype or "",
            file_name,
        )

    def upload_file(
        self, file_path, file_name, is_private, parent_doctype, parent_name
    ):
        """
        Uploads a new file to S3.
        Strips the file extension to set the content_type in metadata.
        """
        mime_type = magic.from_file(file_path, mime=True)
        key = self.key_generator(file_name, parent_doctype, parent_name)
        content_type = mime_type
        try:
            extra_args = {
                "ContentType": content_type,
                "Metadata": {
                    "ContentType": content_type,
                },
            }

            if is_private:
                extra_args["Metadata"]["file_name"] = file_name
            else:
                extra_args["ACL"] = "public-read"

            self.s3_client.upload_file(
                file_path, self.settings.bucket_name, key, extra_args
            )

        except boto3.exceptions.S3UploadFailedError:
            frappe.throw(frappe._("File Upload Failed. Please try again."))

        return key

    def delete_file(self, key):
        """Delete file from s3"""

        if not key or not self.settings.delete_file_from_cloud:
            return

        try:
            self.s3_client.delete_object(Bucket=self.settings.bucket_name, Key=key)
        except ClientError:
            frappe.throw(frappe._("Access denied: Could not delete file"))

    def read_file(self, key):
        """
        Function to read file from a s3 file.
        """
        return self.s3_client.get_object(Bucket=self.settings.bucket_name, Key=key)

    def get_file_url(self, key, file_name=None, is_private=True):
        if is_private:
            method_name = "frappe_s3_attachment.controller.generate_file"
            return """/api/method/{0}?key={1}&file_name={2}""".format(
                method_name, key, file_name
            )

        return os.path.join(
            self.s3_client.meta.endpoint_url, self.settings.bucket_name, key
        )

    def get_signed_file_url(self, key, file_name=None, content_disposition=None):
        """
        Return url.

        :param bucket: s3 bucket name
        :param key: s3 object key
        """
        params = {
            "Bucket": self.settings.bucket_name,
            "Key": key,
        }

        if content_disposition:
            params["ResponseContentDisposition"] = content_disposition
        elif file_name:
            params["ResponseContentDisposition"] = f"filename={file_name}"

        return self.s3_client.generate_presigned_url(
            "get_object",
            Params=params,
            ExpiresIn=self.signed_url_expiry,
        )

    @property
    def signed_url_expiry(self):
        return self.settings.get("signed_url_expiry_time") or 120

    def set_file_permission(self, key, private=True):
        """
        Set file permission.
        """
        try:
            self.s3_client.put_object_acl(
                Bucket=self.settings.bucket_name,
                Key=key,
                ACL="private" if private else "public-read",
            )
        except ClientError:
            frappe.throw(frappe._("Access denied: Could not change file permission"))


def upload_file_to_s3(doc, method=None):
    """
    check and upload files to s3.
    """
    # a copy of an existing object; validate has checked its key
    if doc.get("s3_file_key"):
        return

    # copied already uploaded File
    if is_s3_file_url(doc.file_url):
        return _link_file_to_s3(doc)

    """
    early return if doc is folder
    """
    if doc.is_folder:
         return

    _upload_file_to_s3(doc)


def _link_file_to_s3(file):
    """
    update `file_name` and `s3_file_key` by parsing `file_url`.
    """
    key = get_key_from_url(file.file_url)
    if not key:
        return

    # a key no File has would open its object to this File's owner
    if not get_files_with_key(key):
        frappe.throw(_("A File can only take the S3 key of an existing File"))

    check_key_access(key, file)
    values = {
        "s3_file_key": key,
        "public_until": None if cint(file.is_private) else get_public_until(key),
    }
    # only the private URL has a query
    query = parse_qs(urlparse(file.file_url).query)
    if "file_name" in query:
        values["file_name"] = query["file_name"][0]

    file.db_set(values)


def get_key_from_url(file_url):
    # the private URL names the key; the public one is the object's own
    url = urlparse(file_url)
    route = (url.scheme, url.netloc, url.path)
    if route == ("", "", "/api/method/frappe_s3_attachment.controller.generate_file"):
        return parse_qs(url.query).get("key", [None])[0]

    return get_key_from_public_url(file_url)


def get_key_from_public_url(file_url, s3=None):
    # runs for every https File; a client can look up credentials over the network
    if not frappe.db.get_single_value(
        "S3 File Attachment Settings", "enable_s3_file_attachment"
    ):
        return None

    prefix = (s3 or S3Operations()).get_file_url("", is_private=False)
    if file_url.startswith(prefix):
        return file_url[len(prefix):]


def is_uploaded_on_insert(file, settings=None):
    settings = settings or frappe.get_cached_doc("S3 File Attachment Settings")
    exclude_doctypes = frappe.local.conf.get("ignore_s3_upload_for_doctype") or [
        "Data Import"
    ]
    return settings.is_enabled() and file.attached_to_doctype not in exclude_doctypes


def _upload_file_to_s3(file, s3=None):
    if isinstance(file, str):
        file = frappe.get_doc("File", file)

    if not s3:
        s3 = S3Operations()

    if not is_uploaded_on_insert(file, s3.settings):
        return

    file_url = file.file_url.lstrip("/")
    if not file.is_private:
        file_url = f"public/{file_url}"

    safe_file_name  = strip_special_chars(file.file_name)
    file_name = strip_non_ascii(file.file_name)

    file_path = get_site_path(file_url)
    key = s3.upload_file(
        file_path,
        file_name,
        file.is_private,
        file.attached_to_doctype,
        file.attached_to_name,
    )

    file.update(
        {
            "file_url": s3.get_file_url(key, quote(safe_file_name), file.is_private),
            "content_hash": "",
            "s3_file_key": key,
        }
    )

    # validate lets only this upload change a File's key
    file.flags.s3_upload = True
    try:
        file.save()
    finally:
        file.flags.s3_upload = False
    os.remove(file_path)

    if not file.attached_to_doctype:
        return

    # parent_image_field = frappe.get_meta(file.attached_to_doctype).get("image_field")
    # if not parent_image_field:
    #     return

    # frappe.db.set_value(
    #     file.attached_to_doctype, file.attached_to_name, parent_image_field, file_url
    # )
    file.reload()


@frappe.whitelist()
def generate_file(key=None, file_name=None):
    """
    Function to stream file from s3.
    """

    if not key:
        frappe.local.response["body"] = "Key not found."
        return

    if not get_files_with_key(key):
        frappe.throw(_("File not found"), frappe.DoesNotExistError)

    check_key_access(key)

    s3_upload = S3Operations()
    frappe.local.response["location"] = s3_upload.get_signed_file_url(key, file_name)
    frappe.local.response["type"] = "redirect"


def check_key_access(key, file=None):
    # generate_file serves an object to anyone who can read a File with its key, so a
    # File may only take a key whose existing Files the user can read. Copies share the
    # object, so reading any one is enough, as core's find_file_by_url decides for local
    # files. A key no File has yet passes here; only the upload may give a File one.
    files = get_files_with_key(key)
    if files and not any(
        frappe.has_permission("File", "read", doc=name) for name in files
    ):
        frappe.throw(_("Not permitted"), frappe.PermissionError)

    # everyone can read a public File, so one would open a private object to all. Core's
    # attach_files_to_document makes a File with an http(s) URL public, so only the
    # generate_file URL keeps one private.
    is_public = file and not (
        file.is_private and (file.file_url or "").startswith("/api/method")
    )
    if is_public and get_files_with_key(key, {"is_private": 1}):
        frappe.throw(_("A public File cannot point to a private S3 object"))


def get_files_with_key(key, filters=None):
    # a whitelisted caller can send a list, which get_all would read as an operator filter
    if not key or not isinstance(key, str):
        return []

    # the column's collation ignores case, accents and trailing spaces, S3 keys don't;
    # comparing here rather than in SQL keeps the index usable
    files = frappe.get_all(
        "File",
        filters={**(filters or {}), "s3_file_key": key},
        fields=["name", "s3_file_key"],
    )
    return [file.name for file in files if file.s3_file_key == key]


def is_s3_file_url(file_url):
    """
    Match the s3 file regex match.
    """
    return re.match(
        r"^(https:|/api/method/frappe_s3_attachment.controller.generate_file)",
        file_url,
    )


@frappe.whitelist()
def migrate_existing_files():
    """
    Function to migrate the existing files to s3.
    """
    frappe.only_for("System Manager")

    files = frappe.get_all(
        "File",
        filters={
            "s3_file_key": ("is", "not set"),
            "file_url": ("like", "%/files/%"),
        },
        fields=("name", "file_name"),
        order_by="modified desc",
    )

    s3 = S3Operations()
    total = len(files)
    failed = 0
    for index, file in enumerate(files):
        frappe.publish_progress(
            index * 100 / total,
            title=_("Migrating local files to S3"),
            description=_("Migrating {} ({}/{})").format(file.file_name, index, total),
        )
        try:
            _upload_file_to_s3(file.name, s3)
        except Exception:
            failed += 1
            continue

    frappe.msgprint(
        msg=_("{} files out of {} migrated successfully.").format(
            bold(total - failed), bold(total)
        ),
        title="Migration completed",
        indicator="green",
    )


def delete_file_from_s3(doc, method):
    """Delete file from s3"""
    key = doc.get("s3_file_key")
    if not key:
        return

    # the object goes with its last File, public access with its last public File (a
    # private copy can link to a public object by its private URL)
    is_last = not any(name != doc.name for name in get_files_with_key(key))
    is_last_public = not cint(doc.is_private) and not any(
        name != doc.name for name in get_files_with_key(key, {"is_private": 0})
    )
    if not (is_last or is_last_public):
        return

    s3 = S3Operations()
    if is_last:
        s3.delete_file(key)
    # unless "Delete From Cloud" just took the object
    if is_last_public and not (is_last and s3.settings.delete_file_from_cloud):
        s3.set_file_permission(key, True)
