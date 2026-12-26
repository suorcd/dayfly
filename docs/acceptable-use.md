# Acceptable use and content removal

The public instance at <https://dayfly.suorcd.us> is a temporary paste and
file store. Use it only for lawful content. Do not upload malware,
phishing pages, private personal data, harassment, or content that
infringes copyright or other rights.

The operator can remove any paste and block access without notice. Every
public paste also expires on read after 1 to 3 days.

## Report content

Open an issue at <https://github.com/suorcd/dayfly/issues>. Include the
paste URL or ID and a short reason. Do not attach sensitive material or
post private data in the issue.

The issue tracker is the public contact for takedown requests and abuse
reports.

## Removal process

1. The operator checks the report and records the paste ID.
2. The operator deletes the paste with its paste token, the service owner
   key, or Garage administration. The delete removes the base object, its
   segments, and its word alias.
3. The operator states on the issue when the removal is complete. If the
   paste expires before the review, the read-time expiry removes access.

For a live emergency, the operator can also apply the bucket lifecycle
rule or stop the public instance. The public instance has no accounts and
no listing, so the paste URL is the only locator for a paste.
