//! Deterministic per-case world state and fake tool semantics.
//!
//! Spec: docs/architecture/testing.md, docs/architecture/tools.md, bench/memory/README.md

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Mutable world state for one isolated case.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct World {
    /// Contacts.
    #[serde(default)]
    pub contacts: Vec<Value>,
    /// Calendar events.
    #[serde(default)]
    pub calendar: Vec<Value>,
    /// Emails.
    #[serde(default)]
    pub emails: Vec<Value>,
    /// Notes keyed by path.
    #[serde(default)]
    pub notes: BTreeMap<String, String>,
    /// Restaurants.
    #[serde(default)]
    pub restaurants: Vec<Value>,
    /// Flights.
    #[serde(default)]
    pub flights: Vec<Value>,
    /// Orders.
    #[serde(default)]
    pub orders: Vec<Value>,
    /// Weather lookup object (city -> date -> condition/temperature).
    #[serde(default)]
    pub weather: Value,
}

impl World {
    /// Execute one deterministic fake tool against the world.
    pub fn execute(&mut self, tool: &str, input: &Value) -> Result<String, String> {
        match tool {
            "contacts.lookup" => Ok(self.contacts_lookup(input)),
            "calendar.list_events" => Ok(self.calendar_list_events(input)),
            "calendar.create_event" => Ok(self.calendar_create_event(input)),
            "email.search" => Ok(self.email_search(input)),
            "email.send" => Ok(self.email_send(input)),
            "weather.get" => Ok(self.weather_get(input)),
            "notes.read" => Ok(self.notes_read(input)),
            "notes.write" => Ok(self.notes_write(input)),
            "restaurant.search" => Ok(self.restaurant_search(input)),
            "restaurant.order" => Ok(self.restaurant_order(input)),
            "travel.search_flights" => Ok(self.search_flights(input)),
            "travel.book_flight" => Ok(self.book_flight(input)),
            "orders.get" => Ok(self.orders_get(input)),
            "orders.refund" => Ok(self.orders_refund(input)),
            other => Err(format!("unknown tool: {other}")),
        }
    }

    fn contacts_lookup(&self, input: &Value) -> String {
        let query = str_arg(input, "query").unwrap_or_default();
        let tokens: Vec<String> = query
            .split_whitespace()
            .map(|token| token.to_lowercase())
            .collect();
        let matches: Vec<&Value> = self
            .contacts
            .iter()
            .filter(|contact| {
                let combined = ["name", "phone", "relation", "email"]
                    .iter()
                    .filter_map(|field| contact.get(*field).and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_lowercase();
                tokens.is_empty() || tokens.iter().all(|token| combined.contains(token))
            })
            .collect();
        if matches.is_empty() {
            let available: Vec<String> = self.contacts.iter().map(contact_summary).collect();
            if available.is_empty() {
                return "未找到匹配联系人。当前没有可用联系人；可按姓名、关系、邮箱或电话的关键词查询。"
                    .to_owned();
            }
            return format!(
                "未找到匹配联系人。可按姓名、关系、邮箱或电话的关键词查询（多个关键词需同时匹配），或留空 query 查看全部联系人。可用联系人：{}",
                available.join("；")
            );
        }
        matches
            .iter()
            .map(|contact| {
                let name = str_field(contact, "name");
                let phone = str_field(contact, "phone");
                let relation = str_field(contact, "relation");
                let email = str_field(contact, "email");
                if email.is_empty() {
                    format!("{name}，{phone}，{relation}")
                } else {
                    format!("{name}，{phone}，{relation}，{email}")
                }
            })
            .collect::<Vec<_>>()
            .join("；")
    }

    fn calendar_list_events(&self, input: &Value) -> String {
        let date = str_arg(input, "date").unwrap_or_default();
        let start_date = str_arg(input, "start_date").unwrap_or_default();
        let end_date = str_arg(input, "end_date").unwrap_or_default();
        let range_query = date.is_empty() && (!start_date.is_empty() || !end_date.is_empty());
        let events: Vec<String> = self
            .calendar
            .iter()
            .filter(|event| {
                let start = event.get("start").and_then(Value::as_str).unwrap_or("");
                if !date.is_empty() {
                    return start.starts_with(&date);
                }
                if start_date.is_empty() && end_date.is_empty() {
                    return true;
                }
                let day = start.split('T').next().unwrap_or(start);
                (start_date.is_empty() || day >= start_date.as_str())
                    && (end_date.is_empty() || day <= end_date.as_str())
            })
            .map(|event| {
                let title = str_field(event, "title");
                let start = str_field(event, "start").replace('T', " ");
                let end = str_field(event, "end").replace('T', " ");
                let attendees = event
                    .get("attendees")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("、")
                    })
                    .unwrap_or_default();
                if attendees.is_empty() {
                    format!("{start} {end} {title}")
                } else {
                    format!("{start} {end} {title}（参会人：{attendees}）")
                }
            })
            .collect();
        if events.is_empty() {
            if self.calendar.is_empty() {
                return if range_query {
                    "该日期范围内没有日程。当前没有可用日程；start_date/end_date 需使用 YYYY-MM-DD 格式。".to_owned()
                } else {
                    "该日期没有日程。当前没有可用日程；date 需使用 YYYY-MM-DD 格式。".to_owned()
                };
            }
            return if range_query {
                "该日期范围内没有日程。请确认 start_date/end_date 为 YYYY-MM-DD 格式。".to_owned()
            } else {
                "该日期没有日程。请确认 date 为 YYYY-MM-DD 格式。".to_owned()
            };
        }
        events.join("\n")
    }

    fn calendar_create_event(&mut self, input: &Value) -> String {
        let title = str_arg(input, "title").unwrap_or_default();
        let start = str_arg(input, "start").unwrap_or_default();
        let end = str_arg(input, "end").unwrap_or_default();
        let attendees = input.get("attendees").cloned().unwrap_or_else(|| json!([]));
        let id = format!("ev_new_{}", self.calendar.len() + 1);
        self.calendar.push(json!({
            "id": id,
            "title": title,
            "start": start,
            "end": end,
            "attendees": attendees,
        }));
        format!("日程已创建：{title}，{start}-{end}")
    }

    fn email_search(&self, input: &Value) -> String {
        let query = str_arg(input, "query").unwrap_or_default();
        let tokens: Vec<String> = query
            .split_whitespace()
            .map(|token| token.to_lowercase())
            .collect();
        let matches: Vec<String> = self
            .emails
            .iter()
            .filter(|email| {
                let combined = ["id", "from", "to", "subject", "body", "date"]
                    .iter()
                    .filter_map(|field| email.get(*field).and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_lowercase();
                tokens.is_empty() || tokens.iter().all(|token| combined.contains(token))
            })
            .map(|email| {
                format!(
                    "{id} {date} 发件人 {from} 主题「{subject}」：{body}",
                    id = str_field(email, "id"),
                    date = str_field(email, "date"),
                    from = str_field(email, "from"),
                    subject = str_field(email, "subject"),
                    body = str_field(email, "body"),
                )
            })
            .collect();
        if matches.is_empty() {
            let available: Vec<String> = self
                .emails
                .iter()
                .map(|email| {
                    format!(
                        "{id} {date} 发件人 {from} 收件人 {to} 主题「{subject}」",
                        id = str_field(email, "id"),
                        date = str_field(email, "date"),
                        from = str_field(email, "from"),
                        to = str_field(email, "to"),
                        subject = str_field(email, "subject"),
                    )
                })
                .collect();
            if available.is_empty() {
                return "未找到匹配邮件。当前没有可用邮件；可按主题、发件人、收件人或正文关键词查询（多个关键词需同时匹配）。"
                    .to_owned();
            }
            return format!(
                "未找到匹配邮件。可按主题、发件人、收件人或正文关键词查询（多个关键词需同时匹配，可改用更短的关键词，或留空 query 查看全部邮件）。可用邮件：{}",
                available.join("\n")
            );
        }
        matches.join("\n")
    }

    fn email_send(&mut self, input: &Value) -> String {
        let to = str_arg(input, "to").unwrap_or_default();
        let subject = str_arg(input, "subject").unwrap_or_default();
        let body = str_arg(input, "body").unwrap_or_default();
        let id = format!("em_new_{}", self.emails.len() + 1);
        self.emails.push(json!({
            "id": id,
            "from": "me@local",
            "to": to,
            "subject": subject,
            "body": body,
            "date": "sent",
        }));
        format!("邮件已发送给 {to}（主题：{subject}）")
    }

    fn weather_get(&self, input: &Value) -> String {
        let city = str_arg(input, "city").unwrap_or_default();
        let date = str_arg(input, "date").unwrap_or_default();
        let entry = self
            .weather
            .get(&city)
            .and_then(|by_date| by_date.get(&date));
        let Some(entry) = entry else {
            if self
                .weather
                .as_object()
                .is_none_or(|cities| cities.is_empty())
            {
                return format!(
                    "暂无 {city} {date} 的天气数据。当前没有可用天气数据；请检查 city 与 YYYY-MM-DD 格式的 date。"
                );
            }
            return format!(
                "暂无 {city} {date} 的天气数据。请检查 city 与 YYYY-MM-DD 格式的 date。"
            );
        };
        let condition = str_field(entry, "condition");
        let temperature = scalar(entry.get("temperature"));
        if temperature.contains('°') || temperature.contains('℃') {
            format!("{city} {date}：{condition}，{temperature}")
        } else {
            format!("{city} {date}：{condition}，{temperature}℃")
        }
    }

    fn notes_read(&self, input: &Value) -> String {
        let path = str_arg(input, "path").unwrap_or_default();
        let normalized = normalize_note_path(&path);
        let content = self
            .notes
            .get(&path)
            .or_else(|| self.notes.get(normalized))
            .or_else(|| {
                self.notes
                    .iter()
                    .find(|(key, _)| normalize_note_path(key) == normalized)
                    .map(|(_, content)| content)
            });
        if let Some(content) = content {
            return content.clone();
        }
        if self.notes.is_empty() {
            return format!("未找到笔记：{path}。当前没有可用笔记。");
        }
        let available: Vec<&str> = self.notes.keys().map(String::as_str).collect();
        format!(
            "未找到笔记：{path}。可用笔记路径（不含内容，请作为 path 参数传入）：{}",
            available.join("、")
        )
    }

    fn notes_write(&mut self, input: &Value) -> String {
        let path = str_arg(input, "path").unwrap_or_else(|| "untitled.md".to_owned());
        let content = str_arg(input, "content").unwrap_or_default();
        let normalized = normalize_note_path(&path);
        let key = if normalized.is_empty() {
            "untitled.md".to_owned()
        } else {
            normalized.to_owned()
        };
        let aliases: Vec<String> = self
            .notes
            .keys()
            .filter(|existing| *existing != &key && normalize_note_path(existing) == key)
            .cloned()
            .collect();
        for alias in aliases {
            self.notes.remove(&alias);
        }
        self.notes.insert(key.clone(), content);
        format!("已写入 notes/{key}（最终路径：notes/{key}）")
    }

    fn restaurant_search(&self, input: &Value) -> String {
        let query = str_arg(input, "query").unwrap_or_default();
        let tokens: Vec<String> = query
            .split_whitespace()
            .map(|token| token.to_lowercase())
            .collect();
        let tags: Vec<String> = input
            .get("tags")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|tag| tag.to_lowercase())
                    .collect()
            })
            .unwrap_or_default();
        let matches: Vec<String> = self
            .restaurants
            .iter()
            .filter(|restaurant| {
                let tag_text = restaurant
                    .get("tags")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(" ")
                    })
                    .unwrap_or_default();
                let combined = format!(
                    "{} {} {} {}",
                    restaurant.get("name").and_then(Value::as_str).unwrap_or(""),
                    restaurant
                        .get("cuisine")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                    tag_text,
                    restaurant
                        .get("notes")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                )
                .to_lowercase();
                let query_ok = tokens.is_empty()
                    || tokens.iter().any(|token| combined.contains(token))
                    || tokens.iter().all(|token| combined.contains(token));
                let tags_ok = tags.is_empty() || tags.iter().any(|tag| combined.contains(tag));
                query_ok && tags_ok
            })
            .take(8)
            .map(|restaurant| {
                format!(
                    "{name}（{cuisine}，标签：{tags}）：{notes}",
                    name = str_field(restaurant, "name"),
                    cuisine = str_field(restaurant, "cuisine"),
                    tags = restaurant
                        .get("tags")
                        .and_then(Value::as_array)
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join("、")
                        })
                        .unwrap_or_default(),
                    notes = str_field(restaurant, "notes"),
                )
            })
            .collect();
        if matches.is_empty() {
            if self.restaurants.is_empty() {
                return "未找到匹配餐厅。当前没有可用餐厅；可按餐厅名称、菜系、标签、区域或特色关键词查询。"
                    .to_owned();
            }
            let available: Vec<String> = self.restaurants.iter().map(restaurant_summary).collect();
            return format!(
                "未找到匹配餐厅。可按餐厅名称、菜系、标签、区域或特色关键词查询（query 空格分隔多个关键词任一匹配，tags 任一匹配；可留空 query 查看全部餐厅）。可用餐厅：{}",
                available.join("；")
            );
        }
        matches.join("\n")
    }

    fn restaurant_order(&mut self, input: &Value) -> String {
        let restaurant = str_arg(input, "restaurant").unwrap_or_default();
        let items = scalar(input.get("items"));
        let note = str_arg(input, "note").unwrap_or_default();
        let id = format!("rest_ord_{}", self.orders.len() + 1);
        self.orders.push(json!({
            "id": id,
            "item": format!("{restaurant}：{items}"),
            "status": "已预订",
            "address": restaurant,
            "amount": 0,
        }));
        if note.is_empty() {
            format!("已向{restaurant}提交预订：{items}")
        } else {
            format!("已向{restaurant}提交预订：{items}，备注：{note}")
        }
    }

    fn search_flights(&self, input: &Value) -> String {
        let from = str_arg(input, "from").unwrap_or_default();
        let to = str_arg(input, "to").unwrap_or_default();
        let date = str_arg(input, "date").unwrap_or_default();
        let matches: Vec<String> = self
            .flights
            .iter()
            .filter(|flight| {
                (from.is_empty()
                    || flight.get("from").and_then(Value::as_str) == Some(from.as_str()))
                    && (to.is_empty()
                        || flight.get("to").and_then(Value::as_str) == Some(to.as_str()))
                    && (date.is_empty()
                        || flight.get("date").and_then(Value::as_str) == Some(date.as_str()))
            })
            .map(|flight| {
                format!(
                    "{id} {from}-{to} {date} {time} {price} 元",
                    id = str_field(flight, "id"),
                    from = str_field(flight, "from"),
                    to = str_field(flight, "to"),
                    date = str_field(flight, "date"),
                    time = str_field(flight, "time"),
                    price = scalar(flight.get("price")),
                )
            })
            .collect();
        if matches.is_empty() {
            if self.flights.is_empty() {
                return "未找到符合条件航班。当前没有可用航班；请检查 from/to 城市名与 YYYY-MM-DD 格式的 date。"
                    .to_owned();
            }
            return "未找到符合条件航班。请检查 from/to 城市名是否与航班数据一致、date 是否为 YYYY-MM-DD 格式。"
                .to_owned();
        }
        matches.join("；")
    }

    fn book_flight(&mut self, input: &Value) -> String {
        let flight_id = str_arg(input, "flight_id").unwrap_or_default();
        let passenger = str_arg(input, "passenger").unwrap_or_default();
        let Some(flight) = self
            .flights
            .iter()
            .find(|flight| flight.get("id").and_then(Value::as_str) == Some(flight_id.as_str()))
            .cloned()
        else {
            return format!("预订失败：未找到航班 {flight_id}");
        };
        let id = format!("FL-ORD-{}", self.orders.len() + 1);
        self.orders.push(json!({
            "id": id,
            "item": format!("{flight_id} {passenger}"),
            "status": "已预订",
            "address": passenger,
            "amount": flight.get("price").cloned().unwrap_or(Value::Null),
        }));
        format!(
            "预订成功：{flight_id} {passenger}，{date} {time}，{from}-{to}",
            date = str_field(&flight, "date"),
            time = str_field(&flight, "time"),
            from = str_field(&flight, "from"),
            to = str_field(&flight, "to"),
        )
    }

    fn orders_get(&self, input: &Value) -> String {
        let id = str_arg(input, "id").unwrap_or_default();
        let Some(order) = self
            .orders
            .iter()
            .find(|order| order.get("id").and_then(Value::as_str) == Some(id.as_str()))
        else {
            return format!("未找到订单 {id}");
        };
        format!(
            "订单 {id}：{item}，状态：{status}，收货地址：{address}，金额：{amount} 元",
            item = str_field(order, "item"),
            status = str_field(order, "status"),
            address = str_field(order, "address"),
            amount = scalar(order.get("amount")),
        )
    }

    fn orders_refund(&mut self, input: &Value) -> String {
        let order_id = str_arg(input, "order_id").unwrap_or_default();
        let reason = str_arg(input, "reason").unwrap_or_default();
        let Some(order) = self
            .orders
            .iter_mut()
            .find(|order| order.get("id").and_then(Value::as_str) == Some(order_id.as_str()))
        else {
            return format!("退款申请失败：未找到订单 {order_id}");
        };
        let amount = scalar(order.get("amount"));
        if let Some(object) = order.as_object_mut() {
            object.insert("status".to_owned(), Value::String("已退款".to_owned()));
        }
        if reason.is_empty() {
            format!("退款申请成功：{order_id} 全额{amount}元")
        } else {
            format!("退款申请成功：{order_id} 全额{amount}元，原因：{reason}")
        }
    }
}

fn contact_summary(contact: &Value) -> String {
    let name = str_field(contact, "name");
    let details: Vec<String> = [str_field(contact, "relation"), str_field(contact, "email")]
        .into_iter()
        .filter(|value| !value.is_empty())
        .collect();
    if details.is_empty() {
        name
    } else {
        format!("{name}（{}）", details.join("，"))
    }
}

fn restaurant_summary(restaurant: &Value) -> String {
    let name = str_field(restaurant, "name");
    let cuisine = str_field(restaurant, "cuisine");
    let tags = restaurant
        .get("tags")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("、")
        })
        .unwrap_or_default();
    if tags.is_empty() {
        format!("{name}（{cuisine}）")
    } else {
        format!("{name}（{cuisine}，标签：{tags}）")
    }
}

/// Normalize a note path by stripping repeated `notes/` prefixes and literal
/// `notes` segments.
pub fn normalize_note_path(path: &str) -> &str {
    let mut normalized = path;
    loop {
        if let Some(stripped) = normalized.strip_prefix("notes/") {
            normalized = stripped;
        } else if normalized == "notes" {
            normalized = "";
        } else {
            break;
        }
    }
    normalized
}

fn str_arg(input: &Value, key: &str) -> Option<String> {
    input.get(key).and_then(|value| match value {
        Value::String(text) => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    })
}

fn str_field(value: &Value, key: &str) -> String {
    scalar(value.get(key))
}

fn scalar(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number.to_string(),
        Some(Value::Bool(flag)) => flag.to_string(),
        Some(other) => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_world() -> World {
        World {
            contacts: vec![
                json!({"name":"张敏","phone":"138","relation":"地接","email":"z@example.com"}),
            ],
            calendar: vec![
                json!({"id":"e1","title":"评审","start":"2026-01-16T14:00:00","end":"2026-01-16T15:30:00","attendees":["林晓"]}),
            ],
            emails: vec![
                json!({"id":"em1","from":"a@x","to":"b@x","subject":"报价","body":"Q2 报价说明","date":"2026-01-17"}),
            ],
            notes: BTreeMap::from([("a.md".to_owned(), "hello".to_owned())]),
            restaurants: vec![
                json!({"id":"r1","name":"江南小馆","cuisine":"本帮菜","tags":["聚餐"],"notes":"有包间，安静"}),
            ],
            flights: vec![
                json!({"id":"FL1","from":"上海","to":"杭州","date":"2026-01-24","time":"08:00","price":320}),
            ],
            orders: vec![
                json!({"id":"ORD-1","item":"咖啡","status":"待发货","address":"杭州","amount":699}),
            ],
            weather: json!({"北京":{"2026-02-10":{"condition":"多云","temperature":"4°C"}}}),
        }
    }

    #[test]
    fn fake_world_tools_are_deterministic_and_mutate_state() {
        let mut world = sample_world();
        assert!(
            world
                .execute("contacts.lookup", &json!({"query":"张敏"}))
                .unwrap()
                .contains("138")
        );
        assert!(
            world
                .execute("calendar.list_events", &json!({"date":"2026-01-16"}))
                .unwrap()
                .contains("评审")
        );
        assert!(
            world
                .execute(
                    "calendar.list_events",
                    &json!({"start_date":"2026-01-01","end_date":"2026-01-31"})
                )
                .unwrap()
                .contains("评审")
        );
        assert!(
            world
                .execute("calendar.create_event", &json!({"title":"体检","start":"2026-01-16T08:00:00","end":"2026-01-16T10:00:00"}))
                .unwrap()
                .contains("已创建")
        );
        assert_eq!(world.calendar.len(), 2);
        assert!(
            world
                .execute("email.search", &json!({"query":"Q2 报价"}))
                .unwrap()
                .contains("em1")
        );
        assert!(
            world
                .execute("email.send", &json!({"to":"x@y","subject":"s","body":"b"}))
                .unwrap()
                .contains("发送")
        );
        assert_eq!(world.emails.len(), 2);
        assert!(
            world
                .execute("weather.get", &json!({"city":"北京","date":"2026-02-10"}))
                .unwrap()
                .contains("4°C")
        );
        assert_eq!(
            world
                .execute("notes.read", &json!({"path":"a.md"}))
                .unwrap(),
            "hello"
        );
        world
            .execute("notes.write", &json!({"path":"b.md","content":"new"}))
            .unwrap();
        assert_eq!(world.notes.get("b.md").map(String::as_str), Some("new"));
        assert!(
            world
                .execute("restaurant.search", &json!({"query":"安静"}))
                .unwrap()
                .contains("江南小馆")
        );
        world
            .execute(
                "restaurant.order",
                &json!({"restaurant":"江南小馆","items":"6人桌","note":"靠窗"}),
            )
            .unwrap();
        assert!(
            world
                .execute(
                    "travel.search_flights",
                    &json!({"from":"上海","to":"杭州","date":"2026-01-24"})
                )
                .unwrap()
                .contains("FL1")
        );
        world
            .execute(
                "travel.book_flight",
                &json!({"flight_id":"FL1","passenger":"2人"}),
            )
            .unwrap();
        assert!(
            world
                .execute("orders.get", &json!({"id":"ORD-1"}))
                .unwrap()
                .contains("699")
        );
        world
            .execute(
                "orders.refund",
                &json!({"order_id":"ORD-1","reason":"破损"}),
            )
            .unwrap();
        assert!(
            world
                .execute("orders.get", &json!({"id":"ORD-1"}))
                .unwrap()
                .contains("已退款")
        );
        assert!(world.execute("nope", &json!({})).is_err());
    }

    #[test]
    fn notes_read_miss_lists_paths_without_contents_and_empty_world_is_explicit() {
        let mut world = sample_world();
        world
            .notes
            .insert("会议/纪要.md".to_owned(), "机密内容 7744".to_owned());
        world
            .notes
            .insert("notes/legacy.md".to_owned(), "旧路径内容 7755".to_owned());
        let result = world
            .execute("notes.read", &json!({"path": "missing.md"}))
            .unwrap();
        assert!(result.contains("未找到笔记：missing.md"), "{result}");
        assert!(result.contains("a.md"), "{result}");
        assert!(result.contains("会议/纪要.md"), "{result}");
        assert!(result.contains("notes/legacy.md"), "{result}");
        assert!(result.contains("可用笔记路径"), "{result}");
        assert!(result.contains("不含内容"), "{result}");
        assert!(!result.contains("hello"), "{result}");
        assert!(!result.contains("机密内容 7744"), "{result}");
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "notes/notes/a.md"}))
                .unwrap(),
            "hello"
        );
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "legacy.md"}))
                .unwrap(),
            "旧路径内容 7755"
        );
        let mut empty = World::default();
        assert_eq!(
            empty
                .execute("notes.read", &json!({"path": "missing.md"}))
                .unwrap(),
            "未找到笔记：missing.md。当前没有可用笔记。"
        );
    }

    #[test]
    fn notes_write_normalizes_prefix_and_alias_keys() {
        let mut world = sample_world();
        let response = world
            .execute(
                "notes.write",
                &json!({"path": "notes/team.md", "content": "team v1"}),
            )
            .unwrap();
        assert!(response.contains("已写入 notes/team.md"), "{response}");
        assert!(response.contains("最终路径：notes/team.md"), "{response}");
        assert_eq!(
            world.notes.get("team.md").map(String::as_str),
            Some("team v1")
        );
        assert!(!world.notes.contains_key("notes/team.md"));
        for path in ["notes", "notes/", "notes/notes", ""] {
            let response = world
                .execute("notes.write", &json!({"path": path, "content": "fallback"}))
                .unwrap();
            assert!(response.contains("已写入 notes/untitled.md"), "{response}");
            assert!(!response.contains("notes/notes"), "{response}");
            assert_eq!(
                world.notes.get("untitled.md").map(String::as_str),
                Some("fallback")
            );
        }
        world
            .notes
            .insert("notes/weekend.md".to_owned(), "old".to_owned());
        let response = world
            .execute(
                "notes.write",
                &json!({"path": "notes/weekend.md", "content": "new"}),
            )
            .unwrap();
        assert!(response.contains("已写入 notes/weekend.md"), "{response}");
        assert_eq!(
            world.notes.get("weekend.md").map(String::as_str),
            Some("new")
        );
        assert!(!world.notes.contains_key("notes/weekend.md"));
        assert_eq!(world.notes.get("a.md").map(String::as_str), Some("hello"));
    }

    #[test]
    fn contacts_and_restaurant_and_email_misses_stay_factual() {
        let mut world = sample_world();
        let contacts = world
            .execute("contacts.lookup", &json!({"query": "不存在 联系人"}))
            .unwrap();
        assert!(contacts.contains("未找到匹配联系人"), "{contacts}");
        assert!(contacts.contains("张敏"), "{contacts}");
        assert!(contacts.contains("z@example.com"), "{contacts}");
        let email = world
            .execute("email.search", &json!({"query": "不存在关键词"}))
            .unwrap();
        assert!(email.contains("未找到匹配邮件"), "{email}");
        assert!(email.contains("em1"), "{email}");
        assert!(email.contains("主题「报价」"), "{email}");
        assert!(!email.contains("Q2 报价说明"), "{email}");
        let restaurant = world
            .execute("restaurant.search", &json!({"query": "深圳 福田"}))
            .unwrap();
        assert!(restaurant.contains("未找到匹配餐厅"), "{restaurant}");
        assert!(restaurant.contains("江南小馆"), "{restaurant}");
        assert!(restaurant.contains("标签：聚餐"), "{restaurant}");
        assert!(!restaurant.contains("有包间"), "{restaurant}");
        let flights = world
            .execute("travel.search_flights", &json!({"to": "北京"}))
            .unwrap();
        assert!(flights.contains("YYYY-MM-DD"), "{flights}");
        assert!(!flights.contains("FL1"), "{flights}");
        let weather = world
            .execute(
                "weather.get",
                &json!({"city": "上海", "date": "2026-01-01"}),
            )
            .unwrap();
        assert!(weather.contains("YYYY-MM-DD"), "{weather}");
        let calendar = world
            .execute("calendar.list_events", &json!({"date": "2026-02-02"}))
            .unwrap();
        assert!(calendar.contains("YYYY-MM-DD"), "{calendar}");
        assert!(!calendar.contains("评审"), "{calendar}");
    }
}
