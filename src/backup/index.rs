//! The entries in the bucket: backups, sets of all cells, and the results of checks.
use super::*;

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct File {
    pub(super) sha256: String,
    pub(super) size: u64,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Index {
    pub(super) format: u32,
    pub(super) created: String,
    pub(super) grauri: String,
    /// Oldest first, as the engine joins them.
    pub(super) files: Vec<File>,
    /// Points per collection.
    pub(super) collections: BTreeMap<String, u64>,
    // Backups of older versions do not have the following.
    /// Unix time in ms of the contents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moment: Option<u64>,
    /// Number of the log that continues from here, and how long it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) log: Option<(String, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) contents: Option<Contents>,
    /// The backup before this one, if the copied logs lead from there to here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follows: Option<String>,
    /// The set that it was made for, and the place of this installation in the list of cells.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) set: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) cell: Option<usize>,
}

/// One backup of each cell, all of the same moment. The set exists once this is stored.
#[derive(Serialize, Deserialize)]
pub(super) struct Set {
    pub(super) format: u32,
    /// Unix time in ms, by the clock of the front.
    pub(super) moment: u64,
    pub(super) front: String,
    pub(super) grauri: String,
    /// By the place in the list of cells.
    pub(super) backups: Vec<String>,
}

/// How much a backup or an installation holds.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub enum Holds {
    Nothing,
    /// Collections without points.
    Collections,
    Points,
}

/// What became of the moment that a cell has kept for a set.
pub(super) enum Part {
    /// It is stored once the front has asked for it: only then all cells have kept theirs.
    Kept(Sender<()>),
    Storing,
    Done(Result<String>),
}

impl Index {
    pub(super) fn holds(&self) -> Holds {
        match self.collections.values().max() {
            None => Holds::Nothing,
            Some(0) => Holds::Collections,
            Some(_) => Holds::Points,
        }
    }

    /// The place in the logs at which the backup was made.
    pub fn place(&self) -> Option<Place> {
        let (log, at) = self.log.as_ref()?;
        Some((u64::from_str_radix(log, 16).ok()?, *at))
    }
}

/// The last check of a backup.
#[derive(Serialize, Deserialize, Clone)]
pub(super) struct Outcome {
    pub(super) time: i64,
    /// `proven`, `not comparable` or `damaged`
    pub(super) result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) problem: Option<String>,
}

pub(super) fn key(f: &File) -> String {
    format!("files/{}", f.sha256)
}

pub(super) fn name_of(time: i64) -> String {
    chrono::DateTime::from_timestamp(time, 0).unwrap_or_default().format("%Y%m%dT%H%M%SZ").to_string()
}

pub(super) fn time_of(name: &str) -> Option<i64> {
    let t = chrono::NaiveDateTime::parse_from_str(name, "%Y%m%dT%H%M%SZ").ok()?;
    Some(t.and_utc().timestamp())
}

/// The set that a restore asks for. It is restored whole and has only one moment.
pub(super) fn wanted_set(ask: &Value) -> ApiResult<Option<&str>> {
    let bad = |m: &str| Err(ApiError::BadRequest(m.into()));
    if ask["set"].is_null() {
        return Ok(None);
    }
    if ["backup", "time", "collection", "as"].iter().any(|k| !ask[*k].is_null()) {
        return bad("a set is restored whole: leave out `backup`, `time`, `collection` and `as`");
    }
    match ask["set"].as_str().filter(|s| time_of(s).is_some()) {
        Some(set) => Ok(Some(set)),
        None => bad("`set` must be the name of a set, like 20260131T100000Z"),
    }
}

/// The backup and the time that a restore asks for.
pub(super) fn wanted(ask: &Value) -> ApiResult<(Option<&str>, Option<u64>)> {
    let bad = |m: &str| ApiError::BadRequest(m.into());
    let time = match &ask["time"] {
        Value::Null => None,
        t => {
            let t = t.as_str().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok());
            let t = t.ok_or_else(|| bad("`time` must be a time with its zone, like 2026-01-31T10:00:00Z"))?;
            Some(u64::try_from(t.timestamp_millis()).map_err(|_| bad("`time` is too long ago"))?)
        }
    };
    match (ask["backup"].as_str(), time) {
        (Some(n), _) => Ok((Some(n), time)),
        (None, Some(_)) if ask["backup"].is_null() => Ok((None, time)),
        _ => Err(bad("`backup` must be a name or `latest`")),
    }
}

impl Backup {
    pub(super) async fn names_in(&self, folder: &str) -> Result<Vec<String>> {
        let all = self.s3.list(folder).await?;
        let name = |k: &str| Some(k.strip_prefix(folder)?.strip_suffix(".json")?.to_string());
        let mut names: Vec<String> = all.iter().filter_map(|o| name(&o.key)).collect();
        names.retain(|n| time_of(n).is_some());
        names.sort();
        Ok(names)
    }

    pub(super) async fn outcome(&self, name: &str) -> Result<Option<Outcome>> {
        let raw = self.read(&format!("checks/{name}.json")).await?;
        Ok(serde_json::from_slice(&raw).ok())
    }

    /// All backups with their sizes and what their last checks found.
    pub fn list(&self) -> ApiResult<Value> {
        let work = async {
            let (mut out, mut ends) = (Vec::new(), HashMap::new());
            let checks = self.names_in("checks/").await?;
            let sets = self.names_in("sets/").await?;
            let parts = self.parts().await?;
            for n in self.names().await? {
                let i = self.index(&n).await?;
                let size: u64 = i.files.iter().map(|f| f.size).sum();
                let check = if checks.contains(&n) { self.outcome(&n).await? } else { None };
                let mut one =
                    json!({"name": n, "size": size, "grauri": i.grauri, "collections": i.collections});
                one["check"] = match check {
                    Some(c) => {
                        json!({"time": time_text(c.time as u64 * 1000), "result": c.result, "problem": c.problem})
                    }
                    None => Value::Null,
                };
                if let (Some(moment), Some(place)) = (i.moment, i.place()) {
                    let until = self.reach(&parts, place, &mut ends).await?;
                    one["moment"] = json!(time_text(moment));
                    // Every time between the two can be restored.
                    one["until"] = json!(time_text(until.max(moment)));
                }
                if let Some(set) = i.set.filter(|s| sets.contains(s)) {
                    one["set"] = json!(set);
                }
                out.push(one);
            }
            Ok(Value::Array(out))
        };
        self.runtime.block_on(work).map_err(ApiError::Outside)
    }

    /// The newest backup of a moment that is not later than `time`.
    pub(super) async fn before(&self, names: &[String], time: u64) -> std::result::Result<String, Bad> {
        for n in names.iter().rev() {
            // Backups without a moment have the time at which they were finished in the name.
            let known = self.index(n).await?.moment;
            if known.or(time_of(n).map(|t| t as u64 * 1000)).is_some_and(|m| m <= time) {
                return Ok(n.clone());
            }
        }
        Err(Bad::Refused(format!("there is no backup from before {}", time_text(time))))
    }

    /// The newest backup that holds a collection, if there is one.
    pub(super) async fn real(&self, names: &[String]) -> Result<Option<String>> {
        for n in names.iter().rev() {
            if self.index(n).await?.holds() > Holds::Nothing {
                return Ok(Some(n.clone()));
            }
        }
        Ok(None)
    }

    /// The most that one of the backups holds.
    pub(super) async fn most(&self) -> Result<Holds> {
        let mut most = Holds::Nothing;
        for n in self.names().await?.iter().rev() {
            let holds = self.index(n).await?.holds();
            if holds > most {
                most = holds;
            }
            if most == Holds::Points {
                break;
            }
        }
        Ok(most)
    }

    /// The backup for a restore, if there is one.
    pub(super) async fn choose(
        &self,
        name: Option<&str>,
        time: Option<u64>,
    ) -> std::result::Result<Option<(InUse<'_>, String, Index)>, Bad> {
        let names = self.names().await?;
        let name = match name {
            // An installation without data may have made newer ones, which hold nothing.
            Some("latest") => self.real(&names).await?.or_else(|| names.last().cloned()),
            Some(name) => names.iter().find(|n| *n == name).cloned(),
            None => Some(self.before(&names, time.unwrap_or(0)).await?),
        };
        let Some(name) = name else { return Ok(None) };
        let hold = self.hold(&name);
        let index = self.index(&name).await?;
        if time.is_some_and(|t| index.moment.is_some_and(|m| m > t)) {
            return Err(Bad::Refused("this backup is newer than that time".into()));
        }
        Ok(Some((hold, name, index)))
    }

    /// The backup of this installation that belongs to a set. In the front, the set has to be complete.
    pub(super) async fn choose_from(
        &self,
        set: &str,
        front: bool,
    ) -> std::result::Result<(InUse<'_>, String, Index), Bad> {
        let mut found = Vec::new();
        for name in self.names().await? {
            let index = self.index(&name).await?;
            if index.set.as_deref() == Some(set) {
                found.push((self.hold(&name), name, index));
            }
        }
        let refused = |why: &str| Err(Bad::Refused(format!("{why}. Nothing was restored")));
        if found.len() > 1 {
            return refused(&format!("this installation has several backups for the set {set}"));
        }
        let Some(one) = found.pop() else {
            return refused(&format!("this installation has no complete backup for the set {set}"));
        };
        // Only the front knows whether every cell has stored its part.
        if front || one.2.cell == Some(0) {
            let raw = match self.read(&format!("sets/{set}.json")).await {
                Err(e) if gone(&e) => {
                    return refused(&format!("there is no set {set}: a cell did not store its part"));
                }
                raw => raw?,
            };
            let whole: Set = serde_json::from_slice(&raw).map_err(|e| format!("the set {set}: {e}"))?;
            if whole.format != 1 {
                return refused(&format!("the set {set} was made by a newer version"));
            }
            if whole.backups.first() != Some(&one.1) {
                return refused(&format!("the backup {} does not belong to the set {set}", one.1));
            }
        }
        Ok(one)
    }

    /// When the newest backup of this installation was made, and the newest one that counts.
    pub(super) async fn newest(&self, front: bool) -> Result<(i64, i64)> {
        let time = |names: Vec<String>| names.last().and_then(|n| time_of(n)).unwrap_or(1);
        let own = time(self.names().await?);
        Ok((own, if front { time(self.names_in("sets/").await?) } else { own }))
    }

    /// What earlier leaders and runs have checked.
    pub(super) async fn last_checks(&self) -> Result<()> {
        let (mut checked, mut proven) = (1, 0);
        for n in self.names_in("checks/").await?.iter().rev().take(10) {
            if let Some(o) = self.outcome(n).await? {
                checked = checked.max(o.time);
                proven = if o.result == "proven" { proven.max(o.time) } else { proven };
            }
        }
        self.checked.fetch_max(checked, Ordering::Relaxed);
        self.proven.fetch_max(proven, Ordering::Relaxed);
        Ok(())
    }
}
