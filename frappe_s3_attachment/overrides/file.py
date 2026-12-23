from functools import partial

import frappe
from frappe.utils import cint, cstr
from frappe.core.doctype.file.file import File

from frappe_s3_attachment.controller import (
    S3Operations,
    check_key_access,
    get_files_with_key,
    get_key_from_url,
    is_s3_file_url,
    is_uploaded_on_insert,
)
from frappe_s3_attachment.public_until import get_public_until


class S3File(File):
    @property
    def uploaded_to_s3(self):
        return bool(self.get('s3_file_key') or is_s3_file_url(self.file_url or ""))

    def validate(self):
        # a REST client may send the checkbox as a string; core's checks and change
        # detection compare numbers
        self.is_private = cint(self.is_private)

        # the key names the object a File serves, so only this app's upload changes it
        # once the File exists. A REST client cannot set flags.
        before = self.get_doc_before_save()
        if (
            before
            and not self.flags.s3_upload
            and cstr(self.get("s3_file_key")) != cstr(before.get("s3_file_key"))
        ):
            frappe.throw(frappe._("The S3 key of a File cannot be changed"))

        # s3_file_key and file_url are read-only in the UI only; REST clients can set them
        if self.get("s3_file_key") and (
            self.has_value_changed("s3_file_key") or self.has_value_changed("file_url")
        ):
            # core strips markup after validate, which would store a key never checked
            if "<" in self.s3_file_key or ">" in self.s3_file_key:
                frappe.throw(frappe._("Invalid S3 key"))

            check_key_access(self.s3_file_key, self)

            # upload_file_to_s3 takes a new File with a key as a copy of that object; a
            # key no File has would open its object to the new File's owner
            if self.is_new():
                if not get_files_with_key(self.s3_file_key):
                    frappe.throw(
                        frappe._("A File can only take the S3 key of an existing File")
                    )

                if get_key_from_url(self.file_url or "") != self.s3_file_key:
                    frappe.throw(frappe._("The File URL must point to its S3 key"))

                self.public_until = get_public_until(self.s3_file_key)

        # the date only applies while the File is public; a form sends "" for none
        if self.is_private or not self.get("public_until"):
            self.public_until = None

        if not self.uploaded_to_s3:
            return super().validate()

        self.handle_is_private_changed()
        self.handle_public_until_changed()

    def validate_attachment_change(self):
        # core refuses a new file_url on a File of a submitted document with protected
        # attachments; the upload only moves the File to S3. A move to another document
        # still needs core's checks.
        before = self.get_doc_before_save()
        is_moved = before and any(
            cstr(self.get(fieldname)) != cstr(before.get(fieldname))
            for fieldname in ("attached_to_doctype", "attached_to_name", "attached_to_field")
        )
        if not self.flags.s3_upload or is_moved:
            super().validate_attachment_change()

    def save_file_on_filesystem(self):
        if not self.is_new() or not is_uploaded_on_insert(self):
            return super().save_file_on_filesystem()

        # core checks that the name is free before it writes, so Files inserted at the
        # same time (prepared reports of one minute) share a path, and the upload sends
        # and removes whatever is there by then. The local copy only lives until the
        # upload, which takes the name from file_name, so it gets a path of its own.
        file_name = self.file_name
        self.file_name = frappe.generate_hash(length=20)
        try:
            return super().save_file_on_filesystem()
        finally:
            self.file_name = file_name

    def generate_content_hash(self):
        if not self.uploaded_to_s3:
            return super().generate_content_hash()

    def validate_url(self):
        if not self.uploaded_to_s3:
            return super().validate_url()

    def set_is_private(self):
        if not self.uploaded_to_s3:
            return super().set_is_private()

        if not cint(self.is_private):
            self.is_private = cint(self.file_url.startswith("/api/method"))

    # v16 added `encodings`; v15 takes no arguments
    def get_content(self, *args, **kwargs):
        if not self.uploaded_to_s3:
            return super().get_content(*args, **kwargs)

        s3 = S3Operations()
        try:
            res_body = s3.read_file(self.s3_file_key).get("Body")
            if res_body:
                return res_body.read()

        except Exception as e:
            frappe.throw(f"Error while reading file from s3: {e}")

    def handle_is_private_changed(self):
        if not self.uploaded_to_s3:
            return super().handle_is_private_changed()

        if not self.get_doc_before_save() or not self.has_value_changed("is_private"):
            return

        # core runs it in the validate() this class skips; older v15 releases lack it
        if not self.is_private and hasattr(self, "enforce_public_file_restrictions"):
            self.enforce_public_file_restrictions()

        # whatever can refuse the change runs before S3 changes the ACL
        copies = self.get_copies_to_update()
        is_url_in_field = (
            self.attached_to_doctype
            and self.attached_to_name
            # a File can outlive its document, which leaves no field to update
            and frappe.db.exists(self.attached_to_doctype, self.attached_to_name)
            and self.fetch_attached_to_field(self.file_url)
            # core's checks: an Attach field in a child table is not on the document,
            # and the field may hold another file by now
            and frappe.get_meta(self.attached_to_doctype).has_field(
                self.attached_to_field
            )
            and frappe.db.get_value(
                self.attached_to_doctype, self.attached_to_name, self.attached_to_field
            )
            == self.file_url
        )

        # the expiry job brings one client for all its Files
        s3 = self.flags.s3 or S3Operations()
        try:
            s3.set_file_permission(self.s3_file_key, self.is_private)
        except Exception:
            # a timeout can come after S3 applied public-read
            if not self.is_private:
                try:
                    s3.set_file_permission(self.s3_file_key, True)
                except Exception:
                    # an Error Log would go with the rollback
                    frappe.logger("frappe_s3_attachment").exception(
                        f"File {self.name}: S3 object {self.s3_file_key} may be public"
                    )
            raise

        if not self.is_private:
            # a save or commit failing from here on keeps the row private; its rollback
            # must do the same for the object
            undo_on_rollback(partial(s3.set_file_permission, self.s3_file_key, True))

        self.file_url = s3.get_file_url(
            self.s3_file_key, self.file_name, self.is_private
        )
        update_existing_file_docs(self, copies)

        if not is_url_in_field:
            return

        frappe.db.set_value(
            self.attached_to_doctype,
            self.attached_to_name,
            self.attached_to_field,
            self.file_url,
        )

    def handle_public_until_changed(self):
        # a flip has updated the copies already
        if (
            not self.get_doc_before_save()
            or self.has_value_changed("is_private")
            or not self.has_value_changed("public_until")
        ):
            return

        copies = self.get_copies_to_update()
        if copies and self.public_until:
            # extend only: a public copy keeps its own date when it is later or none
            frappe.db.set_value(
                "File",
                {
                    "name": ("in", copies),
                    "is_private": 0,
                    "public_until": ("<", self.public_until),
                },
                "public_until",
                self.public_until,
                update_modified=False,
            )

    def get_copies_to_update(self):
        # copies share the object, so its ACL, their URLs and public_until change with
        # this File
        copies = [
            name for name in get_files_with_key(self.s3_file_key) if name != self.name
        ]
        if not all(frappe.has_permission("File", "write", doc=name) for name in copies):
            frappe.throw(frappe._("Not permitted"), frappe.PermissionError)

        return copies


def update_existing_file_docs(doc, copies):
    if not copies:
        return

    # Update is private and file url of all file docs that point to the same file
    # (a public copy keeps a later date or none; set first, before is_private changes)
    frappe.db.sql(
        """
        UPDATE `tabFile`
        SET
            public_until = IF(
                %(is_private)s = 0 AND is_private = 0
                    AND IFNULL(public_until >= %(public_until)s, 1),
                public_until,
                %(public_until)s
            ),
            file_url = %(file_url)s,
            is_private = %(is_private)s
        WHERE
            name in %(copies)s
    """,
        dict(
            file_url=doc.file_url,
            is_private=doc.is_private,
            public_until=doc.public_until,
            copies=copies,
        ),
    )


def undo_on_rollback(undo):
    # commit() empties after_rollback before its before_commit hooks run, so one of
    # them, or COMMIT, failing would lose the undo: re-queue it there, drop it on commit
    state = {"is_committed": False}

    def undo_unless_committed():
        if not state["is_committed"]:
            undo()

    frappe.db.after_rollback.add(undo_unless_committed)
    frappe.db.before_commit.add(
        partial(frappe.db.after_rollback.add, undo_unless_committed)
    )
    frappe.db.after_commit.add(partial(state.update, is_committed=True))
