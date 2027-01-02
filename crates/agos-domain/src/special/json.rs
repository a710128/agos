//! Strict JSON encoding/decoding for canonical special blocks.

use super::*;
use std::collections::BTreeMap;

impl SpecialBlock {
    /// Encode this block as a strict JSON object value (without the outer type tag).
    pub fn to_json_value(&self) -> JsonValue {
        let mut map = BTreeMap::new();
        map.insert(
            "kind".to_owned(),
            JsonValue::String(self.kind.as_str().to_owned()),
        );
        map.insert("marker".to_owned(), JsonValue::String(self.marker.clone()));
        map.insert(
            "provenance".to_owned(),
            encode_provenance_json(&self.provenance),
        );
        map.insert(
            "format_version".to_owned(),
            JsonValue::Unsigned(u64::from(self.format_version)),
        );
        map.insert("payload".to_owned(), self.payload.to_json_value());
        JsonValue::Object(map)
    }

    /// Parse a strict special block from a JSON object value (without the outer type tag).
    pub fn from_json_value(value: &JsonValue) -> Result<Self, SpecialBlockError> {
        let object = strict_object(
            value,
            "special block",
            &["kind", "marker", "provenance", "format_version", "payload"],
            &[],
        )?;
        let kind_raw = object.string("kind")?;
        let kind = SpecialKind::parse(kind_raw)
            .ok_or_else(|| SpecialBlockError::new(format!("unknown special kind {kind_raw:?}")))?;
        let marker = object.string("marker")?.to_owned();
        let provenance = decode_provenance_json(object.required("provenance")?)?;
        let format_version = object.u16("format_version")?;
        let payload = parse_payload(kind, object.required("payload")?)?;
        let block = Self {
            kind,
            marker,
            provenance,
            format_version,
            payload,
        };
        block.validate()?;
        Ok(block)
    }
}

impl SpecialPayload {
    /// Encode payload as a deterministic JSON object value.
    pub fn to_json_value(&self) -> JsonValue {
        match self {
            Self::MemoryContext(payload) => json_object(vec![("body", json_string(&payload.body))]),
            Self::MemoryChange(payload) => {
                let mut entries = vec![
                    ("from_revision", json_u64(payload.from_revision)),
                    ("to_revision", json_u64(payload.to_revision)),
                    ("tier", json_string(payload.tier.as_str())),
                    (
                        "changes",
                        JsonValue::Array(payload.changes.iter().map(encode_change_entry).collect()),
                    ),
                    (
                        "pages",
                        JsonValue::Array(payload.pages.iter().map(encode_change_page).collect()),
                    ),
                ];
                if let Some(summary) = &payload.summary {
                    entries.push(("summary", json_string(summary)));
                }
                json_object(entries)
            }
            Self::ToolPermissions(payload) => json_object(vec![
                ("allowed", json_strings(&payload.allowed)),
                ("forbidden", json_strings(&payload.forbidden)),
                ("message", json_string(&payload.message)),
            ]),
            Self::ToolUnavailable(payload) => json_object(vec![
                ("status", json_string(payload.status.as_str())),
                ("message", json_string(&payload.message)),
                ("tools", json_strings(&payload.tools)),
            ]),
            Self::BackgroundTaskSnapshot(payload) => json_object(vec![
                (
                    "source_thread_id",
                    json_string(payload.source_thread_id.as_str()),
                ),
                (
                    "jobs",
                    JsonValue::Array(payload.jobs.iter().map(encode_background_job).collect()),
                ),
            ]),
            Self::UnfinishedToolCalls(payload) => json_object(vec![(
                "calls",
                JsonValue::Array(payload.calls.iter().map(encode_unfinished_call).collect()),
            )]),
            Self::ForkHint(payload) => {
                let mut entries = vec![(
                    "source_thread_id",
                    json_string(payload.source_thread_id.as_str()),
                )];
                if let Some(title) = &payload.title {
                    entries.push(("title", json_string(title)));
                }
                entries.push(("message", json_string(&payload.message)));
                json_object(entries)
            }
            Self::RestartNotice(payload) => json_object(vec![
                ("attempt", JsonValue::Unsigned(u64::from(payload.attempt))),
                ("message", json_string(&payload.message)),
            ]),
            Self::ErrorContext(payload) => json_object(vec![
                (
                    "agos_code",
                    payload
                        .agos_code
                        .as_deref()
                        .map(json_string)
                        .unwrap_or(JsonValue::Null),
                ),
                ("message", json_string(&payload.message)),
                ("retryable", JsonValue::Bool(payload.retryable)),
            ]),
            Self::Correction(payload) => {
                let mut task_ref = vec![
                    (
                        "root_turn_id",
                        json_string(payload.task_ref.root_turn_id.as_str()),
                    ),
                    (
                        "thread_id",
                        json_string(payload.task_ref.thread_id.as_str()),
                    ),
                ];
                if let Some(tag) = &payload.task_ref.task_tag {
                    task_ref.push(("task_tag", json_string(tag.as_str())));
                }
                json_object(vec![
                    ("previous_error", json_string(&payload.previous_error)),
                    ("task_ref", json_object(task_ref)),
                    (
                        "correction_attempt",
                        JsonValue::Unsigned(u64::from(payload.correction_attempt)),
                    ),
                ])
            }
            Self::TaskInstruction(payload) => json_object(vec![
                ("task_kind", json_string(payload.task_kind.as_str())),
                ("task_version", json_string(&payload.task_version)),
                ("body", json_string(&payload.body)),
            ]),
            Self::SubagentPrompt(payload) => {
                let mut entries = vec![
                    ("prompt", json_string(&payload.prompt)),
                    (
                        "parent_thread_id",
                        json_string(payload.parent_thread_id.as_str()),
                    ),
                ];
                if let Some(description) = &payload.description {
                    entries.push(("description", json_string(description)));
                }
                json_object(entries)
            }
            Self::JobNotification(payload) => {
                let mut entries = vec![
                    ("job_id", json_string(payload.job_id.as_str())),
                    ("call_id", json_string(payload.call_id.as_str())),
                    ("tool_name", json_string(&payload.tool_name)),
                    ("status", json_string(payload.status.as_str())),
                    ("notice", json_string(&payload.notice)),
                ];
                if let Some(output) = &payload.output {
                    entries.push(("output", json_string(output)));
                }
                if let Some(error) = &payload.error {
                    entries.push(("error", json_string(error)));
                }
                if let Some(timeout) = payload.timeout {
                    entries.push(("timeout", JsonValue::Bool(timeout)));
                }
                if let Some(truncated) = payload.truncated {
                    entries.push(("truncated", JsonValue::Bool(truncated)));
                }
                if let Some(child) = &payload.child_thread_id {
                    entries.push(("child_thread_id", json_string(child.as_str())));
                }
                if let Some(description) = &payload.description {
                    entries.push(("description", json_string(description)));
                }
                if let Some(restart_cancel) = payload.restart_cancel {
                    entries.push(("restart_cancel", JsonValue::Bool(restart_cancel)));
                }
                json_object(entries)
            }
            Self::SubagentNotification(payload) => {
                let mut entries = vec![(
                    "child_thread_id",
                    json_string(payload.child_thread_id.as_str()),
                )];
                if let Some(parent) = &payload.parent_thread_id {
                    entries.push(("parent_thread_id", json_string(parent.as_str())));
                }
                entries.push(("state", json_string(payload.state.as_str())));
                if let Some(description) = &payload.description {
                    entries.push(("description", json_string(description)));
                }
                entries.push(("body", json_string(&payload.body)));
                json_object(entries)
            }
            Self::Plugin(payload) => {
                let mut entries = vec![
                    ("plugin_id", json_string(&payload.plugin_id)),
                    ("plugin_kind", json_string(&payload.plugin_kind)),
                    ("body", json_string(&payload.body)),
                ];
                if let Some(data) = &payload.data {
                    entries.push(("data", data.clone()));
                }
                json_object(entries)
            }
        }
    }
}

fn encode_change_entry(entry: &MemoryChangeEntry) -> JsonValue {
    let mut entries = vec![
        ("op", json_string(entry.op.as_str())),
        ("ref", json_string(&entry.ref_id)),
        ("kind", json_string(&entry.kind)),
        ("page", json_string(&entry.page)),
        ("summary", json_string(&entry.summary)),
    ];
    if !entry.related.is_empty() {
        entries.push(("related", json_strings(&entry.related)));
    }
    json_object(entries)
}

fn encode_change_page(page: &MemoryChangePage) -> JsonValue {
    json_object(vec![
        ("page", json_string(&page.page)),
        ("kind", json_string(&page.kind)),
        ("summary", json_string(&page.summary)),
    ])
}

fn encode_background_job(job: &BackgroundTaskJob) -> JsonValue {
    let mut entries = vec![
        ("job_id", json_string(job.job_id.as_str())),
        ("call_id", json_string(job.call_id.as_str())),
        ("tool_name", json_string(&job.tool_name)),
    ];
    if let Some(job_type) = job.job_type {
        entries.push(("job_type", json_string(job_type_str(job_type))));
    }
    entries.push(("status", json_string(job_status_str(job.status))));
    if let Some(child) = &job.child_thread_id {
        entries.push(("child_thread_id", json_string(child.as_str())));
    }
    if let Some(description) = &job.description {
        entries.push(("description", json_string(description)));
    }
    json_object(entries)
}

fn encode_unfinished_call(call: &UnfinishedToolCall) -> JsonValue {
    json_object(vec![
        ("call_id", json_string(call.call_id.as_str())),
        ("tool_name", json_string(&call.tool_name)),
        ("reason", json_string(&call.reason)),
    ])
}

fn job_type_str(job_type: JobType) -> &'static str {
    match job_type {
        JobType::Shell => "shell",
        JobType::Subagent => "subagent",
    }
}

fn job_status_str(status: JobStatus) -> &'static str {
    match status {
        JobStatus::Running => "running",
        JobStatus::Completed => "completed",
        JobStatus::Error => "error",
        JobStatus::Cancelled => "cancelled",
    }
}

fn json_string(value: &str) -> JsonValue {
    JsonValue::String(value.to_owned())
}

fn json_strings(values: &[String]) -> JsonValue {
    JsonValue::Array(values.iter().map(|value| json_string(value)).collect())
}

fn json_u64(value: u64) -> JsonValue {
    if let Ok(value) = i64::try_from(value) {
        JsonValue::Integer(value)
    } else {
        JsonValue::Unsigned(value)
    }
}

fn json_object(entries: Vec<(&str, JsonValue)>) -> JsonValue {
    let mut map = BTreeMap::new();
    for (key, value) in entries {
        map.insert(key.to_owned(), value);
    }
    JsonValue::Object(map)
}

fn encode_provenance_json(provenance: &Provenance) -> JsonValue {
    match provenance {
        Provenance::User => json_object(vec![("kind", json_string("user"))]),
        Provenance::Client { client_id } => json_object(vec![
            ("kind", json_string("client")),
            ("client_id", json_string(client_id)),
        ]),
        Provenance::Model { driver, model } => json_object(vec![
            ("kind", json_string("model")),
            ("driver", json_string(driver)),
            ("model", json_string(model)),
        ]),
        Provenance::Tool { name } => json_object(vec![
            ("kind", json_string("tool")),
            ("name", json_string(name)),
        ]),
        Provenance::Memory => json_object(vec![("kind", json_string("memory"))]),
        Provenance::Timer { timer_id } => json_object(vec![
            ("kind", json_string("timer")),
            ("timer_id", json_string(timer_id)),
        ]),
        Provenance::Webhook { webhook_id } => json_object(vec![
            ("kind", json_string("webhook")),
            ("webhook_id", json_string(webhook_id)),
        ]),
        Provenance::Subthread { thread_id } => json_object(vec![
            ("kind", json_string("subthread")),
            ("thread_id", json_string(thread_id.as_str())),
        ]),
        Provenance::System => json_object(vec![("kind", json_string("system"))]),
        Provenance::Plugin { plugin_id } => json_object(vec![
            ("kind", json_string("plugin")),
            ("plugin_id", json_string(plugin_id)),
        ]),
    }
}

fn decode_provenance_json(value: &JsonValue) -> Result<Provenance, SpecialBlockError> {
    let object = expect_object(value, "provenance")?;
    let kind = object.str_field("kind")?;
    let allowed: &[&str] = match kind {
        "user" => &["kind"],
        "client" => &["kind", "client_id"],
        "model" => &["kind", "driver", "model"],
        "tool" => &["kind", "name"],
        "memory" => &["kind"],
        "timer" => &["kind", "timer_id"],
        "webhook" => &["kind", "webhook_id"],
        "subthread" => &["kind", "thread_id"],
        "system" => &["kind"],
        "plugin" => &["kind", "plugin_id"],
        other => {
            return Err(SpecialBlockError::new(format!(
                "invalid provenance kind {other:?}"
            )));
        }
    };
    ensure_exact_keys(&object, "provenance", allowed)?;
    Ok(match kind {
        "user" => Provenance::User,
        "client" => Provenance::Client {
            client_id: object.string("client_id")?.to_owned(),
        },
        "model" => Provenance::Model {
            driver: object.string("driver")?.to_owned(),
            model: object.string("model")?.to_owned(),
        },
        "tool" => Provenance::Tool {
            name: object.string("name")?.to_owned(),
        },
        "memory" => Provenance::Memory,
        "timer" => Provenance::Timer {
            timer_id: object.string("timer_id")?.to_owned(),
        },
        "webhook" => Provenance::Webhook {
            webhook_id: object.string("webhook_id")?.to_owned(),
        },
        "subthread" => Provenance::Subthread {
            thread_id: ThreadId::parse(object.string("thread_id")?)
                .map_err(|error| SpecialBlockError::new(format!("invalid thread_id: {error}")))?,
        },
        "system" => Provenance::System,
        "plugin" => Provenance::Plugin {
            plugin_id: object.string("plugin_id")?.to_owned(),
        },
        _ => unreachable!(),
    })
}

pub(super) fn validate_special_provenance(
    provenance: &Provenance,
) -> Result<(), SpecialBlockError> {
    match provenance {
        Provenance::Memory | Provenance::System => Ok(()),
        Provenance::Tool { name } if !name.is_empty() => Ok(()),
        Provenance::Subthread { .. } => Ok(()),
        Provenance::Plugin { plugin_id } => validate_plugin_id(plugin_id),
        Provenance::Tool { .. } => Err(SpecialBlockError::new(
            "special block tool provenance name must not be empty",
        )),
        _ => Err(SpecialBlockError::new(
            "special block provenance must be memory, system, tool, subthread, or plugin",
        )),
    }
}

pub(super) fn validate_special_source(
    source: &MessageSource,
    payload: &SpecialPayload,
    provenance: &Provenance,
) -> Result<(), SpecialBlockError> {
    let ok = match payload {
        SpecialPayload::MemoryContext(_) | SpecialPayload::MemoryChange(_) => {
            matches!(source, MessageSource::Memory) && matches!(provenance, Provenance::Memory)
        }
        SpecialPayload::Plugin(payload) => match (source, provenance) {
            (
                MessageSource::Plugin { plugin_id },
                Provenance::Plugin {
                    plugin_id: provenance_id,
                },
            ) => {
                plugin_id == &payload.plugin_id
                    && provenance_id == &payload.plugin_id
                    && PluginId::new(plugin_id.clone()).is_ok()
            }
            _ => false,
        },
        SpecialPayload::JobNotification(payload) => match (source, provenance) {
            (MessageSource::System, Provenance::System) => true,
            (MessageSource::Tool { name }, Provenance::Tool { name: pname }) => {
                !name.is_empty() && name == pname && (name == &payload.tool_name)
            }
            _ => false,
        },
        SpecialPayload::SubagentNotification(payload) => match (source, provenance) {
            (MessageSource::System, Provenance::System) => true,
            (MessageSource::Subthread { thread_id }, Provenance::System) => {
                thread_id == &payload.child_thread_id
            }
            _ => false,
        },
        _ => matches!(source, MessageSource::System) && matches!(provenance, Provenance::System),
    };
    if ok {
        Ok(())
    } else {
        Err(SpecialBlockError::new(
            "special block source/provenance does not match its kind",
        ))
    }
}

fn parse_payload(
    kind: SpecialKind,
    value: &JsonValue,
) -> Result<SpecialPayload, SpecialBlockError> {
    Ok(match kind {
        SpecialKind::MemoryContext => {
            let object = strict_object(value, "MemoryContext payload", &["body"], &[])?;
            SpecialPayload::MemoryContext(MemoryContextPayload {
                body: object.string("body")?.to_owned(),
            })
        }
        SpecialKind::MemoryChange => {
            let object = strict_object(
                value,
                "MemoryChange payload",
                &["from_revision", "to_revision", "tier", "changes", "pages"],
                &["summary"],
            )?;
            let tier_raw = object.string("tier")?;
            let tier = MemoryChangeTier::parse(tier_raw).ok_or_else(|| {
                SpecialBlockError::new(format!("invalid memory change tier {tier_raw:?}"))
            })?;
            let changes = object
                .array("changes")?
                .iter()
                .map(parse_change_entry)
                .collect::<Result<Vec<_>, _>>()?;
            let pages = object
                .array("pages")?
                .iter()
                .map(parse_change_page)
                .collect::<Result<Vec<_>, _>>()?;
            SpecialPayload::MemoryChange(MemoryChangeBlock {
                from_revision: object.u64("from_revision")?,
                to_revision: object.u64("to_revision")?,
                tier,
                changes,
                pages,
                summary: object.opt_string("summary")?,
            })
        }
        SpecialKind::ToolPermissions => {
            let object = strict_object(
                value,
                "ToolPermissions payload",
                &["allowed", "forbidden", "message"],
                &[],
            )?;
            SpecialPayload::ToolPermissions(ToolPermissionsPayload {
                allowed: parse_string_array(object.required("allowed")?, "allowed")?,
                forbidden: parse_string_array(object.required("forbidden")?, "forbidden")?,
                message: object.string("message")?.to_owned(),
            })
        }
        SpecialKind::ToolUnavailable => {
            let object = strict_object(
                value,
                "ToolUnavailable payload",
                &["status", "message", "tools"],
                &[],
            )?;
            let status_raw = object.string("status")?;
            let status = ToolUnavailableStatus::parse(status_raw).ok_or_else(|| {
                SpecialBlockError::new(format!("invalid tool unavailable status {status_raw:?}"))
            })?;
            SpecialPayload::ToolUnavailable(ToolUnavailablePayload {
                status,
                message: object.string("message")?.to_owned(),
                tools: parse_string_array(object.required("tools")?, "tools")?,
            })
        }
        SpecialKind::BackgroundTaskSnapshot => {
            let object = strict_object(
                value,
                "BackgroundTaskSnapshot payload",
                &["source_thread_id", "jobs"],
                &[],
            )?;
            SpecialPayload::BackgroundTaskSnapshot(BackgroundTaskSnapshotPayload {
                source_thread_id: parse_thread_id_value(object.required("source_thread_id")?)?,
                jobs: object
                    .array("jobs")?
                    .iter()
                    .map(parse_background_job)
                    .collect::<Result<Vec<_>, _>>()?,
            })
        }
        SpecialKind::UnfinishedToolCalls => {
            let object = strict_object(value, "UnfinishedToolCalls payload", &["calls"], &[])?;
            SpecialPayload::UnfinishedToolCalls(UnfinishedToolCallsPayload {
                calls: object
                    .array("calls")?
                    .iter()
                    .map(parse_unfinished_call)
                    .collect::<Result<Vec<_>, _>>()?,
            })
        }
        SpecialKind::ForkHint => {
            let object = strict_object(
                value,
                "ForkHint payload",
                &["source_thread_id", "message"],
                &["title"],
            )?;
            SpecialPayload::ForkHint(ForkHintPayload {
                source_thread_id: parse_thread_id_value(object.required("source_thread_id")?)?,
                title: object.opt_string("title")?,
                message: object.string("message")?.to_owned(),
            })
        }
        SpecialKind::RestartNotice => {
            let object =
                strict_object(value, "RestartNotice payload", &["attempt", "message"], &[])?;
            SpecialPayload::RestartNotice(RestartNoticePayload {
                attempt: object.u32("attempt")?,
                message: object.string("message")?.to_owned(),
            })
        }
        SpecialKind::ErrorContext => {
            let object = strict_object(
                value,
                "ErrorContext payload",
                &["agos_code", "message", "retryable"],
                &[],
            )?;
            let agos_code = match object.required("agos_code")? {
                JsonValue::Null => None,
                other => Some(parse_string_value(other, "agos_code")?.to_owned()),
            };
            SpecialPayload::ErrorContext(ErrorContextPayload {
                agos_code,
                message: object.string("message")?.to_owned(),
                retryable: object.bool("retryable")?,
            })
        }
        SpecialKind::Correction => {
            let object = strict_object(
                value,
                "Correction payload",
                &["previous_error", "task_ref", "correction_attempt"],
                &[],
            )?;
            let task_ref_obj = strict_object(
                object.required("task_ref")?,
                "Correction task_ref",
                &["root_turn_id", "thread_id"],
                &["task_tag"],
            )?;
            let task_tag = task_ref_obj.opt_string("task_tag")?.map(TaskTag::new);
            SpecialPayload::Correction(CorrectionPayload {
                previous_error: object.string("previous_error")?.to_owned(),
                task_ref: CorrectionTaskRef {
                    root_turn_id: TurnId::parse(task_ref_obj.string("root_turn_id")?).map_err(
                        |error| SpecialBlockError::new(format!("invalid root_turn_id: {error}")),
                    )?,
                    thread_id: parse_thread_id_value(task_ref_obj.required("thread_id")?)?,
                    task_tag,
                },
                correction_attempt: object.u32("correction_attempt")?,
            })
        }
        SpecialKind::TaskInstruction => {
            let object = strict_object(
                value,
                "TaskInstruction payload",
                &["task_kind", "task_version", "body"],
                &[],
            )?;
            let task_kind_raw = object.string("task_kind")?;
            let task_kind = TaskInstructionKind::parse(task_kind_raw).ok_or_else(|| {
                SpecialBlockError::new(format!("invalid task kind {task_kind_raw:?}"))
            })?;
            SpecialPayload::TaskInstruction(TaskInstructionPayload {
                task_kind,
                task_version: object.string("task_version")?.to_owned(),
                body: object.string("body")?.to_owned(),
            })
        }
        SpecialKind::SubagentPrompt => {
            let object = strict_object(
                value,
                "SubagentPrompt payload",
                &["prompt", "parent_thread_id"],
                &["description"],
            )?;
            SpecialPayload::SubagentPrompt(SubagentPromptPayload {
                prompt: object.string("prompt")?.to_owned(),
                parent_thread_id: parse_thread_id_value(object.required("parent_thread_id")?)?,
                description: object.opt_string("description")?,
            })
        }
        SpecialKind::JobNotification => {
            let object = strict_object(
                value,
                "JobNotification payload",
                &["job_id", "call_id", "tool_name", "status", "notice"],
                &[
                    "output",
                    "error",
                    "timeout",
                    "truncated",
                    "child_thread_id",
                    "description",
                    "restart_cancel",
                ],
            )?;
            let status_raw = object.string("status")?;
            let status = JobNotificationStatus::parse(status_raw).ok_or_else(|| {
                SpecialBlockError::new(format!("invalid job notification status {status_raw:?}"))
            })?;
            SpecialPayload::JobNotification(JobNotificationPayload {
                job_id: parse_call_id_value(object.required("job_id")?)?,
                call_id: parse_call_id_value(object.required("call_id")?)?,
                tool_name: object.string("tool_name")?.to_owned(),
                status,
                notice: object.string("notice")?.to_owned(),
                output: object.opt_string("output")?,
                error: object.opt_string("error")?,
                timeout: object.opt_bool("timeout")?,
                truncated: object.opt_bool("truncated")?,
                child_thread_id: object
                    .opt_string("child_thread_id")?
                    .map(|raw| {
                        ThreadId::parse(&raw).map_err(|error| {
                            SpecialBlockError::new(format!("invalid child_thread_id: {error}"))
                        })
                    })
                    .transpose()?,
                description: object.opt_string("description")?,
                restart_cancel: object.opt_bool("restart_cancel")?,
            })
        }
        SpecialKind::SubagentNotification => {
            let object = strict_object(
                value,
                "SubagentNotification payload",
                &["child_thread_id", "state", "body"],
                &["parent_thread_id", "description"],
            )?;
            let state_raw = object.string("state")?;
            let state = SubagentNotificationState::parse(state_raw).ok_or_else(|| {
                SpecialBlockError::new(format!("invalid subagent notification state {state_raw:?}"))
            })?;
            SpecialPayload::SubagentNotification(SubagentNotificationPayload {
                child_thread_id: parse_thread_id_value(object.required("child_thread_id")?)?,
                parent_thread_id: object
                    .opt_string("parent_thread_id")?
                    .map(|raw| {
                        ThreadId::parse(&raw).map_err(|error| {
                            SpecialBlockError::new(format!("invalid parent_thread_id: {error}"))
                        })
                    })
                    .transpose()?,
                state,
                description: object.opt_string("description")?,
                body: object.string("body")?.to_owned(),
            })
        }
        SpecialKind::Plugin => {
            let object = strict_object(
                value,
                "Plugin payload",
                &["plugin_id", "plugin_kind", "body"],
                &["data"],
            )?;
            let data = match object.map.get("data") {
                Some(JsonValue::Null) => {
                    return Err(SpecialBlockError::new("plugin block data must not be null"));
                }
                Some(data) => Some(data.clone()),
                None => None,
            };
            SpecialPayload::Plugin(PluginBlockPayload {
                plugin_id: object.string("plugin_id")?.to_owned(),
                plugin_kind: object.string("plugin_kind")?.to_owned(),
                body: object.string("body")?.to_owned(),
                data,
            })
        }
    })
}

fn parse_change_entry(value: &JsonValue) -> Result<MemoryChangeEntry, SpecialBlockError> {
    let object = strict_object(
        value,
        "MemoryChange entry",
        &["op", "ref", "kind", "page", "summary"],
        &["related"],
    )?;
    let op_raw = object.string("op")?;
    let op = MemoryChangeOp::parse(op_raw)
        .ok_or_else(|| SpecialBlockError::new(format!("invalid memory change op {op_raw:?}")))?;
    let related = match object.opt_value("related") {
        Some(value) => parse_string_array(value, "related")?,
        None => Vec::new(),
    };
    Ok(MemoryChangeEntry {
        op,
        ref_id: object.string("ref")?.to_owned(),
        kind: object.string("kind")?.to_owned(),
        page: object.string("page")?.to_owned(),
        summary: object.string("summary")?.to_owned(),
        related,
    })
}

fn parse_change_page(value: &JsonValue) -> Result<MemoryChangePage, SpecialBlockError> {
    let object = strict_object(
        value,
        "MemoryChange page",
        &["page", "kind", "summary"],
        &[],
    )?;
    Ok(MemoryChangePage {
        page: object.string("page")?.to_owned(),
        kind: object.string("kind")?.to_owned(),
        summary: object.string("summary")?.to_owned(),
    })
}

fn parse_background_job(value: &JsonValue) -> Result<BackgroundTaskJob, SpecialBlockError> {
    let object = strict_object(
        value,
        "BackgroundTaskSnapshot job",
        &["job_id", "call_id", "tool_name", "status"],
        &["job_type", "child_thread_id", "description"],
    )?;
    let status_raw = object.string("status")?;
    let status = match status_raw {
        "running" => JobStatus::Running,
        "completed" => JobStatus::Completed,
        "error" => JobStatus::Error,
        "cancelled" => JobStatus::Cancelled,
        other => {
            return Err(SpecialBlockError::new(format!(
                "invalid background task status {other:?}"
            )));
        }
    };
    let job_type = match object.opt_string("job_type")? {
        Some(raw) => Some(match raw.as_str() {
            "shell" => JobType::Shell,
            "subagent" => JobType::Subagent,
            other => {
                return Err(SpecialBlockError::new(format!(
                    "invalid background task job_type {other:?}"
                )));
            }
        }),
        None => None,
    };
    Ok(BackgroundTaskJob {
        job_id: parse_call_id_value(object.required("job_id")?)?,
        call_id: parse_call_id_value(object.required("call_id")?)?,
        tool_name: object.string("tool_name")?.to_owned(),
        job_type,
        status,
        child_thread_id: object
            .opt_string("child_thread_id")?
            .map(|raw| {
                ThreadId::parse(&raw).map_err(|error| {
                    SpecialBlockError::new(format!("invalid child_thread_id: {error}"))
                })
            })
            .transpose()?,
        description: object.opt_string("description")?,
    })
}

fn parse_unfinished_call(value: &JsonValue) -> Result<UnfinishedToolCall, SpecialBlockError> {
    let object = strict_object(
        value,
        "UnfinishedToolCalls call",
        &["call_id", "tool_name", "reason"],
        &[],
    )?;
    Ok(UnfinishedToolCall {
        call_id: parse_call_id_value(object.required("call_id")?)?,
        tool_name: object.string("tool_name")?.to_owned(),
        reason: object.string("reason")?.to_owned(),
    })
}

fn parse_thread_id_value(value: &JsonValue) -> Result<ThreadId, SpecialBlockError> {
    let raw = parse_string_value(value, "thread id")?;
    ThreadId::parse(raw)
        .map_err(|error| SpecialBlockError::new(format!("invalid thread id: {error}")))
}

fn parse_call_id_value(value: &JsonValue) -> Result<ToolCallId, SpecialBlockError> {
    let raw = parse_string_value(value, "call id")?;
    ToolCallId::parse(raw)
        .map_err(|error| SpecialBlockError::new(format!("invalid call id: {error}")))
}

fn parse_string_value<'a>(value: &'a JsonValue, name: &str) -> Result<&'a str, SpecialBlockError> {
    match value {
        JsonValue::String(value) => Ok(value),
        _ => Err(SpecialBlockError::new(format!(
            "field {name:?} must be a string"
        ))),
    }
}

fn parse_string_array(value: &JsonValue, name: &str) -> Result<Vec<String>, SpecialBlockError> {
    let JsonValue::Array(values) = value else {
        return Err(SpecialBlockError::new(format!(
            "field {name:?} must be an array"
        )));
    };
    values
        .iter()
        .map(|value| Ok(parse_string_value(value, name)?.to_owned()))
        .collect()
}

struct JsonObject<'a> {
    map: &'a BTreeMap<String, JsonValue>,
    name: &'static str,
}

impl<'a> JsonObject<'a> {
    fn required(&self, key: &str) -> Result<&'a JsonValue, SpecialBlockError> {
        self.map
            .get(key)
            .ok_or_else(|| SpecialBlockError::new(format!("{} missing field {key:?}", self.name)))
    }

    fn opt_value(&self, key: &str) -> Option<&'a JsonValue> {
        self.map
            .get(key)
            .filter(|value| !matches!(value, JsonValue::Null))
    }

    fn string(&self, key: &str) -> Result<&'a str, SpecialBlockError> {
        parse_string_value(self.required(key)?, key)
    }

    fn opt_string(&self, key: &str) -> Result<Option<String>, SpecialBlockError> {
        match self.opt_value(key) {
            Some(value) => Ok(Some(parse_string_value(value, key)?.to_owned())),
            None => Ok(None),
        }
    }

    fn bool(&self, key: &str) -> Result<bool, SpecialBlockError> {
        match self.required(key)? {
            JsonValue::Bool(value) => Ok(*value),
            _ => Err(SpecialBlockError::new(format!(
                "{} field {key:?} must be a boolean",
                self.name
            ))),
        }
    }

    fn opt_bool(&self, key: &str) -> Result<Option<bool>, SpecialBlockError> {
        match self.opt_value(key) {
            Some(JsonValue::Bool(value)) => Ok(Some(*value)),
            Some(_) => Err(SpecialBlockError::new(format!(
                "{} field {key:?} must be a boolean",
                self.name
            ))),
            None => Ok(None),
        }
    }

    fn u64(&self, key: &str) -> Result<u64, SpecialBlockError> {
        match self.required(key)? {
            JsonValue::Integer(value) if *value >= 0 => Ok(*value as u64),
            JsonValue::Unsigned(value) => Ok(*value),
            _ => Err(SpecialBlockError::new(format!(
                "{} field {key:?} must be an unsigned integer",
                self.name
            ))),
        }
    }

    fn u32(&self, key: &str) -> Result<u32, SpecialBlockError> {
        u32::try_from(self.u64(key)?)
            .map_err(|_| SpecialBlockError::new(format!("{} field {key:?} exceeds u32", self.name)))
    }

    fn u16(&self, key: &str) -> Result<u16, SpecialBlockError> {
        u16::try_from(self.u64(key)?)
            .map_err(|_| SpecialBlockError::new(format!("{} field {key:?} exceeds u16", self.name)))
    }

    fn array(&self, key: &str) -> Result<&'a [JsonValue], SpecialBlockError> {
        match self.required(key)? {
            JsonValue::Array(values) => Ok(values),
            _ => Err(SpecialBlockError::new(format!(
                "{} field {key:?} must be an array",
                self.name
            ))),
        }
    }

    fn str_field(&self, key: &str) -> Result<&'a str, SpecialBlockError> {
        self.string(key)
    }
}

fn expect_object<'a>(
    value: &'a JsonValue,
    name: &'static str,
) -> Result<JsonObject<'a>, SpecialBlockError> {
    match value {
        JsonValue::Object(map) => Ok(JsonObject { map, name }),
        _ => Err(SpecialBlockError::new(format!(
            "{name} must be a JSON object"
        ))),
    }
}

fn ensure_exact_keys(
    object: &JsonObject<'_>,
    name: &str,
    allowed: &[&str],
) -> Result<(), SpecialBlockError> {
    for key in object.map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(SpecialBlockError::new(format!(
                "{name} contains unknown field {key:?}"
            )));
        }
    }
    Ok(())
}

fn strict_object<'a>(
    value: &'a JsonValue,
    name: &'static str,
    required: &[&str],
    optional: &[&str],
) -> Result<JsonObject<'a>, SpecialBlockError> {
    let object = expect_object(value, name)?;
    let mut allowed: Vec<&str> = required.to_vec();
    allowed.extend_from_slice(optional);
    ensure_exact_keys(&object, name, &allowed)?;
    for key in required {
        if !object.map.contains_key(*key) {
            return Err(SpecialBlockError::new(format!(
                "{name} missing field {key:?}"
            )));
        }
    }
    Ok(object)
}
