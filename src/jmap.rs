use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, RequestBuilder, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, HeaderValue},
    redirect::Policy,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    config::{Config, https_url},
    store::Checkpoint,
};

const CORE: &str = "urn:ietf:params:jmap:core";
const MAIL: &str = "urn:ietf:params:jmap:mail";
const QUERY_PAGE_SIZE: usize = 256;
const MAX_SNAPSHOT_RESTARTS: usize = 2;
// Some servers omit the requested total. Bound that compatibility path.
const MAX_IDS_WITHOUT_TOTAL: usize = 1_000_000;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SetupError(pub String);

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SelectionError(pub String);

#[derive(Debug, thiserror::Error)]
#[error("{method} returned {kind}")]
struct MethodError {
    method: String,
    kind: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Session {
    api_url: String,
    state: String,
    accounts: BTreeMap<String, Account>,
    #[serde(default)]
    capabilities: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Account {
    name: String,
    account_capabilities: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Responses {
    method_responses: Vec<(String, Value, String)>,
    session_state: String,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Mailbox {
    id: String,
    name: String,
    parent_id: Option<String>,
    role: Option<String>,
}

impl Mailbox {
    fn matches(&self, path: &str, name: &str, parent: Option<&str>) -> bool {
        if path == "Inbox" {
            self.role.as_deref() == Some("inbox")
        } else {
            self.parent_id.as_deref() == parent && self.name == name
        }
    }
}

#[derive(Deserialize)]
struct Mailboxes {
    list: Vec<Mailbox>,
}

pub struct Source {
    api: Url,
    session_state: String,
    pub account: String,
    pub mailbox: String,
}

pub struct Jmap {
    http: Client,
    auth: HeaderValue,
}

impl Jmap {
    pub fn new(auth: HeaderValue) -> Result<Self> {
        Ok(Self {
            http: Client::builder()
                .https_only(true)
                .redirect(Policy::custom(|attempt| {
                    let target = attempt.url();
                    if target.username().is_empty()
                        && target.password().is_none()
                        && attempt
                            .previous()
                            .last()
                            .is_some_and(|url| url.origin() == target.origin())
                    {
                        Policy::default().redirect(attempt)
                    } else {
                        attempt.stop()
                    }
                }))
                .timeout(Duration::from_secs(30))
                .build()?,
            auth,
        })
    }

    async fn request<T: DeserializeOwned>(&self, request: RequestBuilder) -> Result<T> {
        let response = request
            .header(ACCEPT, "application/json")
            .header(AUTHORIZATION, self.auth.clone())
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let status = response.status();
        if status.is_redirection() {
            return Err(SetupError(format!(
                "JMAP redirect (HTTP {status}): configure the provider's direct HTTPS Session URL in jmap_session_url and check its advertised apiUrl"
            )).into());
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            return Err(SetupError(format!(
                "JMAP authorization failed (HTTP {status}), check token_file and mail access"
            ))
            .into());
        }
        response
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(|e| e.without_url().into())
    }

    pub async fn resolve(&self, config: &Config) -> Result<Source> {
        let request = self.http.get(&config.jmap_session_url);
        let session: Session = self.request(request).await.context("read JMAP Session")?;
        let mut accounts = session
            .accounts
            .into_iter()
            .filter(|(_, a)| a.name == config.account && a.account_capabilities.contains_key(MAIL));
        let Some((account, _)) = accounts.next() else {
            return Err(SelectionError("no mail-capable account matching account".into()).into());
        };
        if accounts.next().is_some() {
            return Err(SelectionError("ambiguous mail account name".into()).into());
        }
        let mut source = Source {
            api: https_url(&session.api_url).context("invalid session apiUrl")?,
            session_state: session.state,
            account,
            mailbox: String::new(),
        };
        let boxes = match self.get_mailboxes(&source, None).await {
            Ok(response) => response.list,
            Err(e)
                if e.downcast_ref::<MethodError>()
                    .is_some_and(|m| m.kind == "requestTooLarge") =>
            {
                self.mailboxes_in_batches(&source, &config.folder, session.capabilities.get(CORE))
                    .await?
            }
            Err(e) => return Err(e),
        };
        source.mailbox = resolve_folder(&boxes, &config.folder)?.to_owned();
        Ok(source)
    }

    async fn get_mailboxes(&self, source: &Source, ids: Option<&[String]>) -> Result<Mailboxes> {
        let args = json!({
            "accountId": source.account,
            "ids": ids,
            "properties": ["id", "name", "parentId", "role"],
        });
        self.call(source, "Mailbox/get", args).await
    }

    async fn mailboxes_in_batches(
        &self,
        source: &Source,
        path: &str,
        core: Option<&Value>,
    ) -> Result<Vec<Mailbox>> {
        let limit = match core.and_then(|c| c.get("maxObjectsInGet")) {
            Some(value) => value
                .as_u64()
                .filter(|n| *n > 0)
                .context("invalid JMAP maxObjectsInGet")?
                .min(QUERY_PAGE_SIZE as u64) as usize,
            None => 1,
        };
        // Mailbox/get state also changes on unread counts. Compare the path's structural fields.
        let first = self.query_folder(source, path, limit).await?;
        let second = self.query_folder(source, path, limit).await?;
        ensure!(first == second, "mailbox path changed during discovery");
        Ok(second)
    }

    async fn query_folder(
        &self,
        source: &Source,
        path: &str,
        limit: usize,
    ) -> Result<Vec<Mailbox>> {
        let mut boxes: Vec<Mailbox> = Vec::new();
        for name in path.split('/') {
            let parent = boxes.last().map(|m| m.id.clone());
            let filter = if path == "Inbox" {
                json!({"role": "inbox"})
            } else {
                json!({"parentId": parent, "name": name})
            };
            let query = json!({"accountId": source.account, "filter": filter});
            let (mut ids, _) = self.snapshot(source, "Mailbox/query", query).await?;
            ids.sort_unstable();
            ensure!(
                !ids.windows(2).any(|pair| pair[0] == pair[1]),
                "duplicate Mailbox/query ID"
            );
            let before = boxes.len();
            for batch in ids.chunks(limit) {
                let mut list = self.get_mailboxes(source, Some(batch)).await?.list;
                list.sort_unstable_by(|a, b| a.id.cmp(&b.id));
                ensure!(
                    list.iter().map(|m| &m.id).eq(batch),
                    "Mailbox/get batch did not match the requested IDs"
                );
                // The name filter is a substring search. Only exact matches belong to this path.
                boxes.extend(
                    list.into_iter()
                        .filter(|m| m.matches(path, name, parent.as_deref())),
                );
            }
            if boxes.len() - before != 1 {
                break;
            }
        }
        Ok(boxes)
    }

    async fn call<T: DeserializeOwned>(
        &self,
        source: &Source,
        method: &str,
        args: Value,
    ) -> Result<T> {
        let request = self.http.post(source.api.clone()).json(&json!({
            "using":[CORE, MAIL], "methodCalls":[[method, args, "w"]]
        }));
        let mut response: Responses = self
            .request(request)
            .await
            .with_context(|| format!("call {method}"))?;
        ensure!(
            response.session_state == source.session_state,
            "JMAP session changed, rediscovery required"
        );
        ensure!(
            response.method_responses.len() == 1,
            "wrong response count for {method}"
        );
        let (name, value, tag) = response
            .method_responses
            .pop()
            .context("missing response")?;
        ensure!(tag == "w", "wrong JMAP response tag for {method}");
        if name == "error" {
            let kind = value["type"]
                .as_str()
                .context("JMAP method error missing type")?;
            return Err(MethodError {
                method: method.into(),
                kind: kind.into(),
            }
            .into());
        }
        ensure!(
            name == method && value["accountId"].as_str() == Some(&source.account),
            "wrong method or account in response to {method}"
        );
        serde_json::from_value(value).with_context(|| format!("invalid {method} response"))
    }

    pub async fn changes(
        &self,
        source: &Source,
        old: Option<&Checkpoint>,
    ) -> Result<(Vec<String>, Checkpoint)> {
        // Stored query states are valid only with the original filter and sort.
        let query = json!({
            "accountId": source.account,
            "filter": {"inMailbox": source.mailbox},
            "sort": [{"property": "receivedAt", "isAscending": true}],
            "collapseThreads": false,
        });
        if let Some(old) = old.filter(|c| c.deltas) {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Delta {
                old_query_state: String,
                new_query_state: String,
                added: Vec<Added>,
            }
            #[derive(Deserialize)]
            struct Added {
                id: String,
            }
            let mut args = query.clone();
            args["sinceQueryState"] = json!(old.state);
            args["maxChanges"] = json!(512);
            match self.call::<Delta>(source, "Email/queryChanges", args).await {
                Ok(delta) if delta.old_query_state == old.state => {
                    return Ok((
                        delta.added.into_iter().map(|a| a.id).collect(),
                        Checkpoint {
                            state: delta.new_query_state,
                            deltas: true,
                        },
                    ));
                }
                Ok(_) => eprintln!(
                    "Email/queryChanges returned a different oldQueryState, comparing a fresh mailbox snapshot"
                ),
                Err(e)
                    if e.downcast_ref::<MethodError>().is_some_and(|m| {
                        matches!(
                            m.kind.as_str(),
                            "cannotCalculateChanges"
                                | "tooManyChanges"
                                | "unknownMethod"
                                | "forbidden"
                                | "accountNotSupportedByMethod"
                                | "unsupportedSort"
                                | "unsupportedFilter"
                        )
                    }) =>
                {
                    eprintln!("{e}; comparing a fresh mailbox snapshot");
                }
                Err(e) => return Err(e),
            }
        }
        self.snapshot(source, "Email/query", query).await
    }

    async fn snapshot(
        &self,
        source: &Source,
        method: &str,
        mut query: Value,
    ) -> Result<(Vec<String>, Checkpoint)> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Page {
            position: usize,
            ids: Vec<String>,
            query_state: String,
            can_calculate_changes: bool,
            total: Option<usize>,
        }
        query["limit"] = json!(QUERY_PAGE_SIZE);
        query["calculateTotal"] = json!(true);
        let mut ids = Vec::new();
        let mut first_state = None;
        let mut restarts = 0;
        loop {
            query["position"] = json!(ids.len());
            let page: Page = self.call(source, method, query.clone()).await?;
            if first_state.as_ref().is_some_and(|s| *s != page.query_state) {
                ensure!(
                    restarts < MAX_SNAPSHOT_RESTARTS,
                    "{method} changed during pagination on every snapshot attempt"
                );
                restarts += 1;
                ids.clear();
                first_state = None;
                continue;
            }
            ensure!(page.position == ids.len(), "invalid {method} page position");
            ensure!(
                page.ids.len() <= QUERY_PAGE_SIZE,
                "{method} exceeded requested page size"
            );
            let empty = page.ids.is_empty();
            ids.extend(page.ids);
            if let Some(total) = page.total {
                ensure!(
                    ids.len() <= total && (!empty || ids.len() == total),
                    "invalid {method} total"
                );
            } else {
                ensure!(
                    ids.len() <= MAX_IDS_WITHOUT_TOTAL,
                    "{method} omitted the requested total for over {MAX_IDS_WITHOUT_TOTAL} IDs"
                );
            }
            if empty || page.total == Some(ids.len()) {
                return Ok((
                    ids,
                    Checkpoint {
                        state: page.query_state,
                        deltas: page.can_calculate_changes,
                    },
                ));
            }
            first_state = Some(page.query_state);
        }
    }
}

fn resolve_folder<'a>(boxes: &'a [Mailbox], path: &str) -> Result<&'a str> {
    let mut parent = None;
    for name in path.split('/') {
        let mut matches = boxes.iter().filter(|b| b.matches(path, name, parent));
        let Some(mailbox) = matches.next() else {
            return Err(SelectionError(format!("folder not found: {path}")).into());
        };
        if matches.next().is_some() {
            return Err(SelectionError(format!("ambiguous folder: {path}")).into());
        }
        parent = Some(mailbox.id.as_str());
    }
    match parent {
        Some(id) => Ok(id),
        None => bail!("empty folder"),
    }
}
