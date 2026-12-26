# Public launch plan

Status: pre-launch checks complete. External posts and the demo video are
the remaining launch steps.

## Audience and message

Target two groups:

- Self-hosters who run Garage, MinIO, or another S3 endpoint.
- Users of LLM agents who need a temporary handoff for large outputs and
  files.

Use this description:

> Self-hosted paste and file store for LLM agents. One Rust binary,
> S3/Garage storage, no database, MCP over stdio or HTTP, and a curl API
> plus a human web UI.

## Pre-launch checklist

- [x] Public demo at <https://dayfly.suorcd.us> answers `GET /` with 200.
- [x] The service document reports `auth: "none"`, listing off, 100 MiB
      paste cap, and TTL bounds of 1 to 3 days.
- [x] A public smoke round trip succeeds: upload, read, reject delete
      without the paste token, delete with the token.
- [x] `robots.txt` and `.well-known/security.txt` answer 200. The security
      contact is the GitHub issue tracker and the expiry is 2027-10-31.
- [x] Removal and contact process is documented in
      [acceptable-use.md](acceptable-use.md).
- [x] The public footer links the contact and acceptable-use page.
- [ ] Operator check: confirm the Cloudflare edge rate limit and the
      2 GiB quota on Garage bucket `dayfile-public-files` in the admin
      API. The HTTP API does not show the bucket quota. The app rate limit
      is 60 requests per minute.
- [ ] Share the instance with the homelab and MCP network first and
      collect feedback and defects.
- [ ] Publish a Show HN post with a concrete agent handoff demonstration.
- [ ] Post to r/selfhosted, r/rust, r/mcp, and r/LocalLLaMA with tailored
      text.
- [ ] Post to Lobsters and Mastodon.
- [ ] Submit to MCP directories and registries.
- [ ] Submit to self-hosted software lists.
- [ ] Publish a technical post about the design: MCP, Garage S3, object
      layout, TTL, aliases, segments, and security choices.
- [ ] Record a short demo video.

## Launch copy

### Show HN draft

Title: `Show HN: Dayfly – self-hosted paste and file store for LLM agents`

Body: `Dayfly is one Rust binary that stores temporary text, files, and
large tool output in S3 or Garage. It serves MCP over stdio or HTTP, a
curl API, and a small web UI. Links expire on read after 1 to 3 days on
the public demo. The bucket stays private and has no database. Source:
https://github.com/suorcd/dayfly Demo: https://dayfly.suorcd.us`

### Directory submission note

Use the one-line description above. Link the public demo and the README
quickstart. State that it needs an S3-compatible endpoint and has no
database.

### Technical post outline

1. The handoff problem: large tool output and file transfer between
   agents and people.
2. One binary, two transports: MCP stdio and HTTP, plus the human UI.
3. Object layout: base objects, segments, aliases, and metadata.
4. Exact read-time TTL and the day-rounded lifecycle backstop.
5. Security choices: private bucket, paste tokens, origin checks, and
   the stdio trust boundary.
6. Operational lessons from the public instance.

### Demo video storyboard

1. An agent stores a large output through MCP and prints the URL.
2. A person opens the URL in the web UI and reads the paste.
3. The agent appends one more segment and the page shows the new text.
4. The person deletes the paste with its paste token.

## Metrics

Track uploads on the public instance, GitHub stars and traffic, GHCR pulls,
directory referrals, and issue quality. The public service document and
Prometheus metrics cover service health. Add a short note after each
launch channel with the response and follow-up defects.
