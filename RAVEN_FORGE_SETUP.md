# Raven Forge Wix integration

Feed: https://nach-dev.github.io/tcg-event-scraper/site/data/raven-forge-events.json

Schema version 2. Google Calendar is the schedule of record. Upcoming 60 days, America/New_York. Star Wars excluded. Refresh every six hours via Update Events workflow.

Use events[] and filter event_date to the desired local week. Use calendar_event_id as the unique key. Display event_name, event_date_display, event_time_display (or All day), and event_description as plain text. Use button_url and button_label together; hide button when null. Open external links in a new tab. Never label a store locator as direct registration. registration_url is an individual event detail URL, not necessarily a registration form. match_status is calendar_link, matched_event, ambiguous or unmatched. Preserve existing Wix design. Check generated_at for freshness and schema_version before using the feed.

Source scans are best effort and may return zero candidates when a provider requires login or uses non-link controls. Inspect sources[] diagnostics and Actions logs. A calendar failure preserves the prior feed. Do not invent event URLs. Manual workflow dispatch is available in GitHub Actions. Live provider matching still requires verification after the first successful run.


### Multiple registration options
Each event now includes registration_options (array of {url,label,application_open}). Render these options before falling back to button_url/button_label. When multiple_events is reported, display each official event title as a separate link, without duplicating the calendar event. Only describe applications as open when application_open is true; null means unknown and false means not currently open. Keep links available for viewing details. Do not assume a successful match guarantees registration availability. Preserve the existing Wix design.
