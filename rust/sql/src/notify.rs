// Copyright (c) 2026 OceanBase.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


//! Transactional LISTEN/NOTIFY. Subscriptions are local to a database and
//! weakly reference the receiving session. No socket IO runs under the lock.
use query::Notification;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};

pub(crate) enum Operation {
    Listen(String),
    Unlisten(Option<String>),
    Notify(Notification),
}

pub struct Delivery {
    pub pid: i32,
    pub channel: String,
    pub payload: String,
}

type Inbox = Mutex<Vec<Delivery>>;

#[derive(Default)]
pub(crate) struct Mailbox(Arc<Inbox>);

impl Mailbox {
    pub fn drain(&self) -> Vec<Delivery> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

#[derive(Default)]
pub(crate) struct Channels(Mutex<HashMap<(String, String), Vec<Weak<Inbox>>>>);

impl Channels {
    pub fn commit(&self, database: &str, pid: i32, mailbox: &Mailbox, operations: Vec<Operation>) {
        let mut all = self.0.lock().unwrap();
        let listener = Arc::downgrade(&mailbox.0);
        let mut sent = HashSet::new();
        let mut deliveries = Vec::new();
        for op in operations {
            match op {
                Operation::Listen(channel) => {
                    let members = all.entry((database.to_owned(), channel)).or_default();
                    if !members.iter().any(|m| m.ptr_eq(&listener)) {
                        members.push(listener.clone());
                    }
                }
                Operation::Unlisten(channel) => {
                    for ((db, name), members) in all.iter_mut() {
                        if db == database && channel.as_ref().is_none_or(|c| c == name) {
                            members.retain(|m| !m.ptr_eq(&listener));
                        }
                    }
                }
                Operation::Notify(message) => {
                    if sent.insert(message.clone()) {
                        deliveries.push(message);
                    }
                }
            }
        }
        all.retain(|_, members| {
            members.retain(|m| m.strong_count() > 0);
            !members.is_empty()
        });
        for msg in deliveries {
            if let Some(members) = all.get(&(database.to_owned(), msg.channel.clone())) {
                for inbox in members.iter().filter_map(Weak::upgrade) {
                    inbox.lock().unwrap().push(Delivery {
                        pid,
                        channel: msg.channel.clone(),
                        payload: msg.payload.clone(),
                    });
                }
            }
        }
    }
}

pub(crate) fn message(node: &parser::Node) -> error::Result<Option<Notification>> {
    let Some(payload) = node.notification_payload() else { return Ok(None) };
    let msg = Notification {
        channel: std::str::from_utf8(node.as_text())?.to_owned(),
        payload: std::str::from_utf8(payload)?.to_owned(),
    };
    if !msg.valid() {
        return Err(sql_error::Diagnostic::error(sql_error::SqlState::INVALID_PARAMETER_VALUE,
            "invalid notification channel or payload").into());
    }
    Ok(Some(msg))
}

pub(crate) fn operation(node: &parser::Node) -> error::Result<(&'static str, Operation)> {
    let name = std::str::from_utf8(node.as_text())?.to_owned();
    match node.kind() {
        parser::NodeKind::PgListen => Ok(("LISTEN", Operation::Listen(name))),
        parser::NodeKind::PgUnlisten => Ok(("UNLISTEN", Operation::Unlisten((!name.is_empty()).then_some(name)))),
        parser::NodeKind::PgNotify => Ok(("NOTIFY", Operation::Notify(message(node)?.ok_or_else(sql_error::syntax)?))),
        _ => Err(sql_error::syntax()),
    }
}
