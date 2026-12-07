# Druid datasource `telemetry-events-syncts`: column reference

Each column below lists its **source**, which is the field in the raw telemetry event it is ingested from, and **what it means**.

References: Sunbird Telemetry Specification (<https://telemetry.sunbird.org/learn/specification>) and the telemetry 3.0 schemas in `KB-iGOT/sunbird-data-pipeline` (branch `cbrelease-4.8.42`, `data-pipeline-flink/pipeline-preprocessor/src/main/resources/schemas/telemetry/3.0`).

---

## Time

| Column | Source | Meaning |
|---|---|---|
| `__time` | `@timestamp` | Druid's primary timestamp: when the telemetry server received the event batch (sync time, UTC). Added by the pipeline and equal to `syncts`. |
| `ets` | `ets` | Epoch time (ms) when the event happened on the client or service. |

## Event envelope

| Column | Source | Meaning |
|---|---|---|
| `eid` | `eid` | Event type, for example `IMPRESSION`, `INTERACT`, `START`, `END`, `SEARCH`, `FEEDBACK`, `ASSESS`. |
| `mid` | `mid` | Unique message ID of the event, used for de-duplication. |
| `actor_id` | `actor.id` | ID of who performed the event, usually the user ID (`anonymous` when logged out). |
| `actor_type` | `actor.type` | Type of actor, for example `User` or `System`. |
| `tags` | `tags` | Tags attached to the event by the producer (multi-value, order kept). |

## Context

| Column | Source | Meaning |
|---|---|---|
| `context_channel` | `context.channel` | Channel / root organisation ID that produced the event. |
| `context_pdata_id` | `context.pdata.id` | Producer: the app or service that sent the event. |
| `context_pdata_pid` | `context.pdata.pid` | Sub-component of the producer (module, player). |
| `context_pdata_ver` | `context.pdata.ver` | Build version of the producer. |
| `context_env` | `context.env` | Environment / module of the app where the event happened. |
| `context_sid` | `context.sid` | Session ID. |
| `context_did` | `context.did` | Device ID (unique per device or browser). |
| `context_cdata_type` | `context.cdata[*].type` | Types of the correlation data attached to the event (multi-value), for example `UtmSource`, `Course`, `Batch`. |
| `context_cdata_id` | `context.cdata[*].id` | Values of the correlation data (multi-value). |
| `context_rollup_l1` – `context_rollup_l4` | `context.rollup.l1` – `l4` | Context hierarchy, levels 1 to 4. |

## Object

| Column | Source | Meaning |
|---|---|---|
| `object_id` | `object.id` | ID of the item the event is about (content, course, user, and so on). |
| `object_type` | `object.type` | Type of that item, for example `Content`, `Course`, `User`. |
| `object_version` | `object.ver` | Version of the item. |
| `object_rollup_l1` – `object_rollup_l4` | `object.rollup.l1` – `l4` | Hierarchy of the item: `l1` is the root collection or course, `l2` the next level, and so on. |

## Event data: common

| Column | Source | Meaning |
|---|---|---|
| `edata_type` | `edata.type` | Sub-category of the event. START/END: `app`, `session`, `player`, and so on. IMPRESSION: `list`, `detail`, `view`, `search`, and so on. INTERACT: `TOUCH`, `CLICK`, `SCROLL`, and so on. SEARCH: search type. SUMMARY: summary type. |
| `edata_subtype` | `edata.subtype` | Further detail on the type. |
| `edata_mode` | `edata.mode` | Mode, for example player `play`/`preview`/`edit`. |
| `edata_pageid` | `edata.pageid` | Page or screen ID where the event happened. |
| `edata_uri` | `edata.uri` | Relative URL of the page (IMPRESSION). |
| `edata_id` | `edata.id` | ID of the UI element interacted with (INTERACT). |
| `edata_duration` | `edata.duration` | Duration in seconds: load time (START), time since START (END), time on the question (ASSESS). |

## Event data: INTERACT

| Column | Source | Meaning |
|---|---|---|
| `edata_target_id` | `edata.target.id` | ID of the target object of the interaction. |
| `edata_target_type` | `edata.target.type` | Type of the target object. |
| `edata_plugin_id` | `edata.plugin.id` | Plugin (player or editor) where the interaction happened. |
| `edata_plugin_ver` | `edata.plugin.ver` | Plugin version. |
| `edata_plugin_category` | `edata.plugin.category` | Plugin category. |
| `edata_extra_section` | `edata.extra.section` | **New.** Section of the page (widget, carousel or strip) the interaction came from. |
| `edata_extra_position` | `edata.extra.position` | **New.** Position of the clicked item within that section. |

## Event data: IMPRESSION

| Column | Source | Meaning |
|---|---|---|
| `edata_visits_objid` | `edata.visits[*].objid` | IDs of the items shown on the page (multi-value). |
| `edata_visits_objtype` | `edata.visits[*].objtype` | Types of those items. |
| `edata_visits_objver` | `edata.visits[*].objver` | Versions of those items. |
| `edata_visits_index` | `edata.visits[*].index` | Positions of those items on the page. |

## Event data: SEARCH

| Column | Source | Meaning |
|---|---|---|
| `edata_query` | `edata.query` | Search text entered. |
| `edata_size` | `edata.size` | Number of results returned. |
| `edata_topn_identifier` | `edata.topn[*].identifier` | IDs of the top results, in rank order (multi-value). |
| `edata_filters_contentType` | `edata.filters.contentType` | **New.** Content-type filter(s) applied to the search, for example `Course`, `Program`. |
| `edata_filters_status` | `edata.filters.status` | **New.** Status filter(s) applied to the search, for example `Live`. |

## Event data: END

| Column | Source | Meaning |
|---|---|---|
| `content_play_progress` | `edata.summary[*].progress` | Progress (percent consumed) reported by the player at the end of a session. |

## Event data: SUMMARY

| Column | Source | Meaning |
|---|---|---|
| `edata_starttime` | `edata.starttime` | Session start (epoch ms). |
| `edata_endtime` | `edata.endtime` | Session end (epoch ms). |
| `edata_timespent` | `edata.timespent` | Time spent in seconds, excluding idle time. |
| `edata_pageviews` | `edata.pageviews` | Number of page views in the session. |
| `edata_interactions` | `edata.interactions` | Number of interactions in the session. |

## Event data: AUDIT

| Column | Source | Meaning |
|---|---|---|
| `edata_props` | `edata.props[*]` | Names of the properties that changed. |
| `edata_state` | `edata.state` | New state of the object. |
| `edata_prevstate` | `edata.prevstate` | Previous state of the object. |