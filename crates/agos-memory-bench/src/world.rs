//! Deterministic per-case world state and fake tool semantics.
//!
//! Spec: docs/architecture/repository.md, docs/architecture/tools.md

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
            other => Err(format!("unknown benchmark tool: {other}")),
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
        let temperature = repository_scalar(entry.get("temperature"));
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
                let combined = restaurant
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned()
                    + " "
                    + restaurant
                        .get("cuisine")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                    + " "
                    + restaurant
                        .get("tags")
                        .and_then(Value::as_array)
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .unwrap_or_default()
                        .as_str()
                    + " "
                    + restaurant
                        .get("notes")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                let combined = combined.to_lowercase();
                let query_ok = tokens.is_empty()
                    || tokens.iter().all(|token| combined.contains(token))
                    || tokens.iter().any(|token| combined.contains(token));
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
        let items = repository_scalar(input.get("items"));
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
                    price = repository_scalar(flight.get("price")),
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
            amount = repository_scalar(order.get("amount")),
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
        let amount = repository_scalar(order.get("amount"));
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

fn normalize_note_path(path: &str) -> &str {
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
    repository_scalar(value.get(key))
}

fn repository_scalar(value: Option<&Value>) -> String {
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
        assert!(world.execute("calendar.create_event", &json!({"title":"体检","start":"2026-01-16T08:00:00","end":"2026-01-16T10:00:00"})).unwrap().contains("已创建"));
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
    fn notes_read_miss_lists_available_paths_without_contents() {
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
        for meta in [
            "请不要继续猜测路径",
            "以上已是全部可用路径",
            "基于已有信息",
            "记忆",
            "询问用户",
            "向用户确认",
        ] {
            assert!(
                !result.contains(meta),
                "note miss must stay factual without meta hint {meta:?}: {result}"
            );
        }
        assert!(
            !result.contains("hello"),
            "must not leak contents: {result}"
        );
        assert!(
            !result.contains("机密内容 7744"),
            "must not leak contents: {result}"
        );
        assert!(
            !result.contains("旧路径内容 7755"),
            "must not leak contents: {result}"
        );
        // Existing hits (including `notes/` prefix stripping) stay unchanged.
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "a.md"}))
                .unwrap(),
            "hello"
        );
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "notes/a.md"}))
                .unwrap(),
            "hello"
        );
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
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "notes/legacy.md"}))
                .unwrap(),
            "旧路径内容 7755"
        );
        let mut empty = World::default();
        let result = empty
            .execute("notes.read", &json!({"path": "missing.md"}))
            .unwrap();
        assert_eq!(result, "未找到笔记：missing.md。当前没有可用笔记。");
        assert!(
            !result.contains("基于已有信息")
                && !result.contains("询问用户")
                && !result.contains("记忆"),
            "empty notes miss must stay factual: {result}"
        );
    }

    #[test]
    fn notes_write_normalizes_notes_prefix_and_returns_final_path() {
        let mut world = sample_world();
        let response = world
            .execute(
                "notes.write",
                &json!({"path": "notes/team.md", "content": "team v1"}),
            )
            .unwrap();
        assert!(response.contains("已写入 notes/team.md"), "{response}");
        assert!(!response.contains("notes/notes"), "{response}");
        assert!(response.contains("最终路径：notes/team.md"), "{response}");
        assert_eq!(
            world.notes.get("team.md").map(String::as_str),
            Some("team v1")
        );
        assert!(!world.notes.contains_key("notes/team.md"));

        let response = world
            .execute(
                "notes.write",
                &json!({"path": "team.md", "content": "team v2"}),
            )
            .unwrap();
        assert!(response.contains("已写入 notes/team.md"), "{response}");
        assert!(!response.contains("notes/notes"), "{response}");
        assert_eq!(
            world.notes.get("team.md").map(String::as_str),
            Some("team v2")
        );

        let response = world
            .execute(
                "notes.write",
                &json!({"path": "notes/notes/deep/nested.md", "content": "deep"}),
            )
            .unwrap();
        assert!(
            response.contains("已写入 notes/deep/nested.md"),
            "{response}"
        );
        assert!(!response.contains("notes/notes"), "{response}");
        assert_eq!(
            world.notes.get("deep/nested.md").map(String::as_str),
            Some("deep")
        );

        // Literal `notes` / trailing prefix / empty paths must not create a
        // `notes/notes` path; they fall back to `untitled.md`.
        for path in ["notes", "notes/", "notes/notes", ""] {
            let response = world
                .execute("notes.write", &json!({"path": path, "content": "fallback"}))
                .unwrap();
            assert!(response.contains("已写入 notes/untitled.md"), "{response}");
            assert!(
                response.contains("最终路径：notes/untitled.md"),
                "{response}"
            );
            assert!(!response.contains("notes/notes"), "{response}");
            assert_eq!(
                world.notes.get("untitled.md").map(String::as_str),
                Some("fallback")
            );
        }
        // Missing `path` uses the same fallback key.
        let response = world
            .execute("notes.write", &json!({"content": "missing path"}))
            .unwrap();
        assert!(response.contains("已写入 notes/untitled.md"), "{response}");
        assert!(!response.contains("notes/notes"), "{response}");
        assert_eq!(
            world.notes.get("untitled.md").map(String::as_str),
            Some("missing path")
        );

        // Updating a note stored under a legacy `notes/` key replaces the alias
        // instead of leaving stale content behind.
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
        assert!(!response.contains("notes/notes"), "{response}");
        assert_eq!(
            world.notes.get("weekend.md").map(String::as_str),
            Some("new")
        );
        assert!(!world.notes.contains_key("notes/weekend.md"));
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "notes/weekend.md"}))
                .unwrap(),
            "new"
        );
        assert_eq!(
            world
                .execute("notes.read", &json!({"path": "weekend.md"}))
                .unwrap(),
            "new"
        );
        // Unrelated notes stay untouched.
        assert_eq!(world.notes.get("a.md").map(String::as_str), Some("hello"));
    }

    #[test]
    fn contacts_lookup_miss_lists_contacts_and_matches_all_tokens() {
        let mut world = sample_world();
        let result = world
            .execute("contacts.lookup", &json!({"query": "不存在 联系人"}))
            .unwrap();
        assert!(result.contains("未找到匹配联系人"), "{result}");
        assert!(result.contains("张敏"), "{result}");
        assert!(result.contains("地接"), "{result}");
        assert!(result.contains("z@example.com"), "{result}");
        assert!(
            result.contains("可按姓名、关系、邮箱或电话的关键词查询"),
            "{result}"
        );

        let matched = world
            .execute("contacts.lookup", &json!({"query": "张敏 地接"}))
            .unwrap();
        assert!(matched.contains("138"), "{matched}");
        assert!(matched.contains("z@example.com"), "{matched}");

        let miss = world
            .execute("contacts.lookup", &json!({"query": "张敏 不存在"}))
            .unwrap();
        assert!(miss.contains("未找到匹配联系人"), "{miss}");

        let mut empty = World::default();
        let result = empty
            .execute("contacts.lookup", &json!({"query": "张敏"}))
            .unwrap();
        assert!(result.contains("当前没有可用联系人"), "{result}");
    }

    #[test]
    fn email_search_miss_returns_guidance_and_metadata_not_body() {
        let mut world = sample_world();
        let result = world
            .execute("email.search", &json!({"query": "不存在关键词"}))
            .unwrap();
        assert!(result.contains("未找到匹配邮件"), "{result}");
        assert!(
            result.contains("可按主题、发件人、收件人或正文关键词查询"),
            "{result}"
        );
        assert!(result.contains("em1"), "{result}");
        assert!(result.contains("a@x"), "{result}");
        assert!(result.contains("主题「报价」"), "{result}");
        assert!(
            !result.contains("Q2 报价说明"),
            "must not leak body: {result}"
        );

        let matched = world
            .execute("email.search", &json!({"query": "Q2 报价"}))
            .unwrap();
        assert!(matched.contains("em1"), "{matched}");
        assert!(matched.contains("Q2 报价说明"), "{matched}");

        let mut empty = World::default();
        let result = empty
            .execute("email.search", &json!({"query": "报价"}))
            .unwrap();
        assert!(result.contains("当前没有可用邮件"), "{result}");
    }

    #[test]
    fn restaurant_search_miss_lists_metadata_without_notes_and_keeps_matching() {
        let mut world = sample_world();
        world.restaurants.push(json!({
            "id": "r2",
            "name": "老张川菜",
            "cuisine": "川菜",
            "tags": ["聚餐", "重口味"],
            "notes": "机密备注 7788，宫保鸡丁"
        }));
        let before = serde_json::to_value(&world).unwrap();

        let miss = world
            .execute("restaurant.search", &json!({"query": "深圳 福田"}))
            .unwrap();
        assert!(miss.contains("未找到匹配餐厅"), "{miss}");
        assert!(
            miss.contains("可按餐厅名称、菜系、标签、区域或特色关键词查询"),
            "{miss}"
        );
        assert!(miss.contains("可留空 query 查看全部餐厅"), "{miss}");
        assert!(miss.contains("江南小馆"), "{miss}");
        assert!(miss.contains("本帮菜"), "{miss}");
        assert!(miss.contains("标签：聚餐"), "{miss}");
        assert!(miss.contains("老张川菜"), "{miss}");
        assert!(miss.contains("标签：聚餐、重口味"), "{miss}");
        assert!(
            !miss.contains("有包间，安静"),
            "must not leak notes: {miss}"
        );
        assert!(
            !miss.contains("机密备注 7788"),
            "must not leak notes: {miss}"
        );
        assert!(!miss.contains("宫保鸡丁"), "must not leak notes: {miss}");
        assert_eq!(
            before,
            serde_json::to_value(&world).unwrap(),
            "read-only search must not mutate world state"
        );

        // Existing hit semantics stay intact for query tokens, tags and notes.
        let by_note = world
            .execute("restaurant.search", &json!({"query": "安静"}))
            .unwrap();
        assert_eq!(
            by_note, "江南小馆（本帮菜，标签：聚餐）：有包间，安静",
            "hit output keeps matching data without extra promise suffix"
        );
        for suffix in ["全部匹配结果", "不会返回更多匹配", "当前查询匹配到以上餐厅"]
        {
            assert!(
                !by_note.contains(suffix),
                "must not append overpromising hit suffix {suffix:?}: {by_note}"
            );
        }
        assert!(!miss.contains("当前查询匹配到以上餐厅"), "{miss}");
        let by_tag = world
            .execute(
                "restaurant.search",
                &json!({"query": "", "tags": ["重口味"]}),
            )
            .unwrap();
        assert!(!by_tag.contains("未找到匹配餐厅"), "{by_tag}");
        assert!(by_tag.contains("老张川菜"), "{by_tag}");
        assert!(by_tag.contains("机密备注 7788"), "{by_tag}");
        assert!(
            !by_tag.contains("全部匹配结果") && !by_tag.contains("不会返回更多匹配"),
            "{by_tag}"
        );
        let all = world
            .execute("restaurant.search", &json!({"query": ""}))
            .unwrap();
        assert!(all.contains("江南小馆"), "{all}");
        assert!(all.contains("老张川菜"), "{all}");
        assert!(
            !all.contains("全部匹配结果") && !all.contains("不会返回更多匹配"),
            "{all}"
        );
        assert_eq!(
            before,
            serde_json::to_value(&world).unwrap(),
            "read-only hit guidance must not mutate world state"
        );

        let mut empty = World::default();
        let result = empty
            .execute("restaurant.search", &json!({"query": "聚餐"}))
            .unwrap();
        assert!(result.contains("当前没有可用餐厅"), "{result}");
    }

    #[test]
    fn travel_calendar_weather_misses_give_safe_field_hints_without_other_data() {
        let mut world = sample_world();

        let flights = world
            .execute(
                "travel.search_flights",
                &json!({"from": "北京", "to": "上海", "date": "2026-03-01"}),
            )
            .unwrap();
        assert!(flights.contains("未找到符合条件航班"), "{flights}");
        assert!(flights.contains("YYYY-MM-DD"), "{flights}");
        assert!(flights.contains("from/to"), "{flights}");
        for meta in [
            "请不要继续枚举",
            "基于已有信息",
            "询问用户",
            "记忆",
            "不要继续猜测",
        ] {
            assert!(
                !flights.contains(meta),
                "flight miss must stay factual without meta hint {meta:?}: {flights}"
            );
        }
        assert!(!flights.contains("FL1"), "must not list flights: {flights}");
        assert!(
            !flights.contains("2026-01-24"),
            "must not leak flight dates: {flights}"
        );
        assert!(!flights.contains("320"), "must not leak prices: {flights}");

        let events = world
            .execute("calendar.list_events", &json!({"date": "2026-03-01"}))
            .unwrap();
        assert_eq!(events, "该日期没有日程。请确认 date 为 YYYY-MM-DD 格式。");
        for meta in [
            "start_date/end_date",
            "不要逐日枚举",
            "不要再枚举",
            "基于已有信息",
            "询问用户",
            "记忆",
            "可调整日期后重试",
        ] {
            assert!(
                !events.contains(meta),
                "calendar date miss must stay factual without meta hint {meta:?}: {events}"
            );
        }
        assert!(!events.contains("评审"), "must not list events: {events}");
        assert!(
            !events.contains("林晓"),
            "must not list attendees: {events}"
        );
        assert!(
            !events.contains("2026-01-16"),
            "must not leak event dates: {events}"
        );

        let weather = world
            .execute(
                "weather.get",
                &json!({"city": "上海", "date": "2026-03-01"}),
            )
            .unwrap();
        assert!(
            weather.contains("暂无 上海 2026-03-01 的天气数据"),
            "{weather}"
        );
        assert!(weather.contains("YYYY-MM-DD"), "{weather}");
        for meta in [
            "请不要继续枚举",
            "基于已有信息",
            "询问用户",
            "记忆",
            "不要继续猜测",
        ] {
            assert!(
                !weather.contains(meta),
                "weather miss must stay factual without meta hint {meta:?}: {weather}"
            );
        }
        assert!(
            !weather.contains("北京"),
            "must not list other cities: {weather}"
        );
        assert!(
            !weather.contains("2026-02-10"),
            "must not leak other dates: {weather}"
        );
        assert!(
            !weather.contains("4°C"),
            "must not leak weather data: {weather}"
        );

        let mut empty = World::default();
        let flights = empty
            .execute("travel.search_flights", &json!({"from": "北京"}))
            .unwrap();
        assert!(flights.contains("当前没有可用航班"), "{flights}");
        assert!(flights.contains("YYYY-MM-DD"), "{flights}");
        assert!(!flights.contains("请不要继续猜测"), "{flights}");
        let events = empty
            .execute("calendar.list_events", &json!({"date": "2026-03-01"}))
            .unwrap();
        assert!(events.contains("当前没有可用日程"), "{events}");
        assert!(!events.contains("请不要继续"), "{events}");
        let weather = empty
            .execute(
                "weather.get",
                &json!({"city": "上海", "date": "2026-03-01"}),
            )
            .unwrap();
        assert!(weather.contains("当前没有可用天气数据"), "{weather}");
        assert!(!weather.contains("请不要继续猜测"), "{weather}");
        assert!(!weather.contains("基于已有信息"), "{weather}");

        // Hit results keep their original flight/weather data without extra stop hints.
        let flight_hit = empty.execute("travel.search_flights", &json!({})).unwrap();
        assert!(flight_hit.contains("当前没有可用航班"), "{flight_hit}");
        let weather_hit = sample_world()
            .execute(
                "weather.get",
                &json!({"city": "北京", "date": "2026-02-10"}),
            )
            .unwrap();
        assert!(weather_hit.contains("4°C"), "{weather_hit}");
        assert!(!weather_hit.contains("不要继续"), "{weather_hit}");
    }

    #[test]
    fn calendar_list_events_supports_inclusive_range_and_preserves_date_behavior() {
        let mut world = sample_world();
        world.calendar.push(json!({
            "id": "e2",
            "title": "周会",
            "start": "2026-01-20T09:00:00+08:00",
            "end": "2026-01-20T10:00:00+08:00",
            "attendees": ["林晓"]
        }));

        let single = world
            .execute("calendar.list_events", &json!({"date": "2026-01-16"}))
            .unwrap();
        assert!(single.contains("评审"), "{single}");
        assert!(!single.contains("周会"), "{single}");

        let range = world
            .execute(
                "calendar.list_events",
                &json!({"start_date": "2026-01-01", "end_date": "2026-01-18"}),
            )
            .unwrap();
        assert!(range.contains("评审"), "{range}");
        assert!(!range.contains("周会"), "{range}");

        let inclusive = world
            .execute(
                "calendar.list_events",
                &json!({"start_date": "2026-01-16", "end_date": "2026-01-20"}),
            )
            .unwrap();
        assert!(inclusive.contains("评审"), "{inclusive}");
        assert!(inclusive.contains("周会"), "{inclusive}");

        let start_only = world
            .execute("calendar.list_events", &json!({"start_date": "2026-01-17"}))
            .unwrap();
        assert!(start_only.contains("周会"), "{start_only}");
        assert!(!start_only.contains("评审"), "{start_only}");

        let end_only = world
            .execute("calendar.list_events", &json!({"end_date": "2026-01-17"}))
            .unwrap();
        assert!(end_only.contains("评审"), "{end_only}");
        assert!(!end_only.contains("周会"), "{end_only}");

        let range_miss = world
            .execute(
                "calendar.list_events",
                &json!({"start_date": "2025-06-01", "end_date": "2025-12-31"}),
            )
            .unwrap();
        assert_eq!(
            range_miss,
            "该日期范围内没有日程。请确认 start_date/end_date 为 YYYY-MM-DD 格式。"
        );
        assert!(!range_miss.contains("不要逐日枚举"), "{range_miss}");
        assert!(!range_miss.contains("基于已有信息"), "{range_miss}");
        assert!(!range_miss.contains("评审"), "{range_miss}");
        assert!(!range_miss.contains("周会"), "{range_miss}");
        assert!(!range_miss.contains("2026-01-16"), "{range_miss}");
        assert!(!range_miss.contains("2026-01-20"), "{range_miss}");
        assert_eq!(
            world.calendar.len(),
            2,
            "range queries are read-only and must not mutate the world"
        );
    }
}
