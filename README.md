<a href="https://zerodha.tech"><img src="https://zerodha.tech/static/images/github-badge.svg" align="right" /></a>

## Frappe S3 Attachment

Frappe app to make file upload automatically upload and read from s3.

#### Features.

1. Upload both public and private files to s3.
2. Stream files from S3, when file is viewed everytime.
3. Lets you add S3 credentials
   (aws key, aws secret, bucket name, folder name) through ui and migrate existing
   files.
4. Deletes from s3 whenever a file is deleted in ui.
5. Files are uploaded categorically in the format.
   {s3_folder_path}/{year}/{month}/{day}/{doctype}/{file_hash}

#### Installation.

1. bench get-app https://github.com/formbench/frappe-attachments-s3.git
2. bench install-app frappe_s3_attachment

#### Configuration Setup.

1. Open single doctype "S3 File Attachment"
2. Enter (Bucket Name, AWS key, AWS secret, S3 bucket Region name, Folder Name)
   Folder Name- folder name is the default folder path in s3.
3. Migrate existing files lets all the existing files in private and public folders
   to be migrated to s3.
4. Delete From Cloud when selected deletes the file form s3 bucket whenever a file
   is deleted from ui. By default the Delete from cloud will be unchecked; the
   object then stays, and deleting the last public File of an object makes it private.

#### Temporary links and "Public until"

Private files never get a permanent link. To hand one out, either get a temporary
link or make the file public until a date.

- `GET|POST /api/method/frappe_s3_attachment.controller.get_temporary_url?file=<File name>`
  returns `{"url": …, "expires_in": <seconds>}`: a presigned S3 link that shows the
  file inline in the browser. It lives for "Signed URL expiry time" and follows core's
  rule for downloading a private file: Administrator, the file's owner, a user it is
  shared with, or anyone who can read the document it is attached to, with or without
  read access to File.
- `GET|POST /api/method/frappe_s3_attachment.controller.get_attachments?doctype=<DocType>&name=<name>`
  returns the document's S3 files, oldest first, to anyone who can read the document:
  `[{"name", "file_name", "file_type", "is_private", "file_url", "public_until",
  "s3_file_key"}]`, with `file_url` null for private files. Pass a file's `name` to
  `get_temporary_url` for a link.
- `GET|POST /api/method/frappe_s3_attachment.controller.get_attachment_url?doctype=<DocType>&name=<name>&file=<File name>`
  does both in one call: the temporary link to one of the document's S3 files, for
  anyone who can read the document. Instead of `file`, `key=<S3 key>` picks
  the file by its object.
- `POST /api/method/frappe_s3_attachment.controller.make_public_until` with `file` and
  `until` (`YYYY-MM-DD HH:MM:SS` in the system time zone, or ISO 8601 with an offset)
  makes a private file public until that time and returns
  `{"file_url": …, "public_until": …}`. It needs write access to the File, and the
  System Manager role where System Settings allow only them to upload public files.
  On a public file with a date it only extends the date in effect (below); a public
  file without one stays public with no end.

The File field "Public until" (S3 files only) holds the date. An hourly job makes
public files private once their date has passed, on sites whose `site_config.json`
sets `"s3_make_expired_files_private": 1`. The setting stays out of database backups,
so a site restored from a backup flips no ACLs until it is set there. The job only
touches Files with a date, and leaves an object public while any public copy of it
has no date or a later one. Making a file private clears the
date. Copies of a file share its S3 object, so they share the date in effect: the
latest of theirs, or none while one has none. A new copy takes it, and a new date
only ever extends an earlier date on another public copy.

#### Releasing

The default branch is `main`. Release from a clean checkout with
`pnpm release:minor` (features and fixes) or `pnpm release:major` (breaking changes).
It bumps `__version__`, commits and tags `vX.Y.Z` on `main` and pushes. The tag's
workflow runs the tests, then fast-forwards `production` to the tagged commit. Frappe Cloud's
prod bench tracks `production`; erp-staging tracks `main`.

#### License

MIT
