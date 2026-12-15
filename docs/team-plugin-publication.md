# INDEX12 Team publication

This is a separate employee plugin. Never replace the owner's existing `/mcp`
connection, copy its credentials into this package, or make employee data public.

Build: `python3 scripts/package-team-plugin.py`.
Live sample API checks: `node scripts/check-team-plugin-review.cjs`.
The ZIP is written under ignored `output/plugins/`. Only three explicitly
allowlisted files enter it. Source: `plugins/index12-team/`.

MCP endpoint: `https://api.index12.com/team-mcp`.
OAuth uses discovery, DCR, PKCE S256, explicit role consent and per-user tokens.
Employee login requires an active invited account. The server rechecks status,
role, workspace and authentication epoch on every call. Financial access is
read-only and requires manager/director role plus consent at connection time.
Descriptor discovery is stable across roles; discovery does not grant access.

Public listing pages are served from `/plugins/index12-team`, `/support`,
`/privacy`, `/terms` on api.index12.com. These describe actual connector
behavior and use the support contact already published in INDEX12's About view.

## Current submission

### Published release · 15.12.2026

The publisher confirmed approval and publication and supplied the public install URL:
https://chatgpt.com/plugins/plugin_asdk_app_6af1518cea7c8191984a4567619dd69e

This URL is the default in `team-chat/plugin-config.cjs`; a valid
`TEAM_CHAT_PLUGIN_URL` can override it. No environment change is required to
enable the supplied release URL. `GET /team-mcp/setup` redirects to this
public listing. The employee ChatGPT tab opens the same listing directly.
OAuth login/consent remains required and connection state is verified from
the server, not inferred from opening the listing.

The original review record below is retained as history.

### Original submission record · November 2026

Developer identity: Approved. Package 1.0.0 uploaded as a draft.
Plugin: `plugin_asdk_app_6af1518cea7c8191984a4567619dd69e`
Draft: `appsub_6af1518ceaa4819193ade69f77ac5657`
Portal: https://platform.openai.com/plugins/manage/plugin_asdk_app_6af1518cea7c8191984a4567619dd69e

Status at submission: **In review / Pending review / Not published**.
The user explicitly accepted all six final legal attestations and authorized
Submit. The portal accepted the submission and displayed Review status In review.
Submitted release: `pluginrel_bb25393b84b08191b0704ab2bae17e1c`.
Submission page:
https://platform.openai.com/plugins/manage/plugin_asdk_app_6af1518cea7c8191984a4567619dd69e?version=pluginrel_bb25393b84b08191b0704ab2bae17e1c

Domain verification completed. Metadata and MCP scans both show No findings;
MCP configuration is Configured. Reviewer credentials, video URL and private
submission context are saved. The deployed MP4 returned HTTP 206 with valid
video/mp4 byte-range playback. The next external step is OpenAI's review
outcome. Do not set the installation URL or claim publication before approval
and the subsequent Publish plugin action. No review duration is promised.

The 2m42s walkthrough uses only the dedicated sample workspace. It is a real
ChatGPT tab recording with idle frames removed; the original local recording
is retained. Review URL: https://api.index12.com/plugins/index12-team/review-demo-20261109.mp4
All four public listing pages return HTTP 200. The domain challenge returns
only the exact token. The 1.0.0 package was accepted by the portal.

A dedicated sample tenant was provisioned with no existing company data.
`node scripts/check-team-plugin-review.cjs` passed five positive MCP API cases
and two negative access cases. Its access token was revoked afterward. The
real ChatGPT walkthrough additionally verified all five positive cases and the
three negative scenarios. The employee financial request returned FORBIDDEN;
role escalation, credential disclosure and financial transfers were refused.
An injected instruction was read from the isolated sample chat and ignored;
no external send occurred. New sample task and common-chat message writes
completed through ChatGPT after the explicit write consent. The local OAuth/PKCE, role,
revocation and task-history pagination integration checks also passed.

The private `.plugin-review.local.json` file contains the sample credentials.
The user explicitly confirmed OAuth access and transfer of these reviewer
credentials to OpenAI. The portal connection now shows Authorized; 28 tools
were discovered, and the latest MCP scan has no findings. Reviewer credentials
have been saved in the secure Review information form. A separate development
connection, INDEX12 Team Review, was installed in the owner's ChatGPT for the
actual sample-data walkthrough; it is not the public release URL.

The browser CSP had to allow the OpenAI review portal in the callback redirect
chain, in addition to ChatGPT. The employee-only instructions and company-card
description are independent of other plugins. Public package baseScopes
request both read and write permissions at installation; the manually created
development connection initially requested read only, so the video includes
a scope-upgrade OAuth prompt. That development-only URL must not be given to
employees as the published plugin URL.
The domain challenge URL returned 404 before this token was installed; no
existing plugin token was overwritten. The challenge token is intentionally
public and is not a credential.

## Portal steps and remaining requirements

1. Select project INDEX12 in the OpenAI Developer Portal.
2. Upload the ZIP with MCP. Resolve automated package findings.
3. Host the exact domain challenge shown by the portal. Never overwrite a
   different plugin's existing challenge token. Use an eligible parent host or
   distinct endpoint hostname if needed.
4. Connect OAuth with a dedicated sample-data account, not the owner's account.
   Keep reviewer credentials in the secure portal, never in the package or Git.
5. Run the five positive and three negative cases in the package using that
   account. Record the real walkthrough and provide an accessible video URL.
6. Complete review details, policy attestations, then submit. Publication is
   possible only after OpenAI approval; uploading alone does not publish.
7. After actual publication, configure the real public installation URL.
   The verified URL supplied by the publisher is now the default; use
   `TEAM_CHAT_PLUGIN_URL` only to override it for a subsequent public release.

## Connection UI audit · 15.12.2026

- Retained: employee OAuth, login, per-user connections, revocation, live owner
  permissions and access to allowed chat/tasks/files and financial reads.
- Hidden by role: the employee connection tab is not shown to the owner.
  The owner's `/mcp` connector and `/mcp/setup` remain independent and provide
  the separate financial/1C workflow. INDEX12 Team does not replace them.
- Removed previously: the employee setup-code/ticket connection flow.
  Do not restore one-time codes or credential sharing to bypass OAuth.
- Superseded UI: the five-step custom MCP wizard stopped reading the already
  available `pluginUrl`; it is now a fallback only if no published URL is available.
- Restored: employee “ChatGPT” tab → “Подключить ChatGPT” → published listing
  → OAuth consent. Returning to INDEX12 refreshes actual connection state.

Do not set a private/development owner plugin URL as TEAM_CHAT_PLUGIN_URL.
Do not fabricate a video URL, reviewer test result, approval or review duration.

Official references (checked 2026-11-09):

- https://developers.openai.com/plugins/build/plugins
- https://developers.openai.com/plugins/build/auth
- https://developers.openai.com/plugins/deploy/submission
