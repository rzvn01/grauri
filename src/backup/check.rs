//! Checking a backup by restoring it, and restoring it for real.
use super::*;

/// What is there if a set could not be made.
pub(super) fn only_here(own: &Value) -> String {
    format!(". The backup {} has only the data of this server", own["name"].as_str().unwrap_or_default())
}

impl Backup {
    /// Restores a backup into a directory of its own and compares it with what was recorded.
    /// The running data is neither changed nor locked.
    pub fn check(&self, db: &Db, ask: &Value) -> ApiResult<Value> {
        let _one = self.checking.try_lock().ok_or_else(|| ApiError::Conflict("a check is running".into()))?;
        let name = ask["backup"].as_str().unwrap_or("latest");
        let names = self.runtime.block_on(self.names()).map_err(ApiError::Outside)?;
        // The same one as for a restore.
        let real = match name {
            "latest" => self.runtime.block_on(self.real(&names)).map_err(ApiError::Outside)?,
            _ => None,
        };
        let name = match name {
            "latest" => real.as_ref().or(names.last()),
            _ => names.iter().find(|n| *n == name),
        };
        let name = name.ok_or_else(|| ApiError::NotFound("no such backup".into()))?;
        let _hold = self.hold(name);
        let start = Instant::now();
        // In a thread of its own, because it takes a lower priority.
        let found = std::thread::scope(|s| s.spawn(|| self.examine(db, name)).join());
        let found = found.unwrap_or_else(|_| Err(Bad::Other("the check failed, see the server log".into())));
        let (result, problem) = match found {
            Ok(true) => ("proven", None),
            Ok(false) => ("not comparable", None),
            Err(Bad::Damaged(e)) => ("damaged", Some(e)),
            Err(Bad::Refused(e) | Bad::Other(e)) => {
                self.check_failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("check of backup {name} was not finished: {e}");
                return Err(ApiError::Outside(format!("the check was not finished: {e}")));
            }
        };
        let time = chrono::Utc::now().timestamp();
        let outcome = Outcome { time, result: result.into(), problem };
        if db.still_leads() {
            let body = serde_json::to_vec(&outcome).map_err(|e| ApiError::Outside(e.to_string()))?;
            let key = format!("checks/{name}.json");
            let put = self.s3.put(&key, body);
            self.runtime.block_on(put).map_err(ApiError::Outside)?;
        }
        self.checked.fetch_max(time, Ordering::Relaxed);
        if let Some(e) = outcome.problem {
            self.check_failures.fetch_add(1, Ordering::Relaxed);
            // The data is still here, so a new backup is the remedy.
            self.wanted.store(true, Ordering::SeqCst);
            eprintln!("backup {name} CANNOT BE RESTORED COMPLETELY: {e}");
            return Err(ApiError::Outside(format!("backup {name} is damaged: {e}")));
        }
        if result == "proven" {
            self.proven.fetch_max(time, Ordering::Relaxed);
            println!("backup {name} was restored for a check in {:.1?}: complete", start.elapsed());
        } else {
            println!("backup {name}: all files are intact, but it was made without the values to compare");
        }
        Ok(json!({"backup": name, "result": result}))
    }

    /// True if the contents are what was recorded, false if nothing was recorded.
    pub(super) fn examine(&self, db: &Db, name: &str) -> std::result::Result<bool, Bad> {
        // SAFETY: changes only the priority of this thread.
        unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 10) };
        let dir = db.scratch("check").map_err(|e| format!("{e:?}"))?;
        let mut care = Care { what: "check", db, dir: dir.path(), bytes: 0, asked: Instant::now() };
        let (index, files) = self.runtime.block_on(async {
            let index = self.index(name).await?;
            care.room(index.files.iter().map(|f| f.size).sum())?;
            let files = self.download(&index, &dir, &mut |n| care.step(n)).await?;
            Ok::<_, Bad>((index, files))
        })?;
        let found = contents_of(dir.path(), &files, &mut |n| care.step(n))?;
        drop(dir);
        if let Some(e) = index.contents.as_ref().and_then(|want| difference(want, &found)) {
            return Err(Bad::Damaged(e));
        }
        if let Some(place) = index.place() {
            let mut ignore = |_| Ok(());
            let logs = async {
                self.changes(&index, None, &mut ignore).await?;
                self.complete(name, place).await
            };
            self.runtime.block_on(logs).map_err(|e| match e {
                Bad::Damaged(e) => Bad::Damaged(format!("only the changes after it are affected: {e}")),
                e => e,
            })?;
        }
        Ok(index.contents.is_some())
    }

    /// The segments of a backup, oldest first.
    pub(super) async fn download(
        &self,
        index: &Index,
        dir: &Scratch,
        step: Step<'_>,
    ) -> std::result::Result<Vec<String>, Bad> {
        let mut files = Vec::new();
        for (n, f) in index.files.iter().enumerate() {
            let file = format!("seg-{n:010}");
            self.fetch(f, Some(&dir.path().join(&file)), step).await?;
            files.push(file);
        }
        Ok(files)
    }

    /// The collections that a restore would bring back. Reads the logs but not the segments, and
    /// refuses the same times as `restore`.
    pub fn preview(&self, ask: &Value) -> ApiResult<Value> {
        let (name, time) = wanted(ask)?;
        let work = async {
            let Some((_hold, name, index)) = self.choose(name, time).await? else { return Ok(None) };
            let mut names: BTreeSet<String> = index.collections.keys().cloned().collect();
            if time.is_some() {
                let mut each = |ops: Vec<Op>| {
                    follow_names(&mut names, &ops);
                    Ok(())
                };
                self.changes(&index, time, &mut each).await?;
            }
            Ok::<_, Bad>(Some((name, names)))
        };
        let found = self.runtime.block_on(work)?;
        let (name, names) = found.ok_or_else(|| ApiError::NotFound("no such backup".into()))?;
        let mut plan = json!({"backup": name, "collections": names});
        if let Some(t) = time {
            plan["time"] = json!(time_text(t));
        }
        Ok(plan)
    }

    /// Restores one collection or everything into the running database.
    pub fn restore(&self, db: &Db, ask: &Value) -> ApiResult<Value> {
        let bad = |m: &str| ApiError::BadRequest(m.into());
        let set = wanted_set(ask)?;
        let (name, time) = if set.is_some() { (None, None) } else { wanted(ask)? };
        let only = ask["collection"].as_str();
        let to = ask["as"].as_str();
        if to.is_some() && only.is_none() {
            return Err(bad("`as` needs `collection`"));
        }
        let replace = ask["replace"].as_bool().unwrap_or(false);
        // Users and API keys come back only on request, see `Db::takes_accounts`.
        let accounts = match &ask["accounts"] {
            Value::Null => false,
            Value::Bool(b) => *b,
            _ => return Err(bad("`accounts` must be true or false")),
        };
        if accounts && only.is_some() {
            return Err(bad("`accounts` is for a restore of everything, without `collection`"));
        }
        if accounts {
            db.takes_accounts()?;
        }
        // Two at a time could replace each other's collections.
        let _one =
            self.restoring.try_lock().ok_or_else(|| ApiError::Conflict("a restore is running".into()))?;
        let dir = db.scratch("restore")?;
        let mut hold = None;
        let mut care = Care { what: "restore", db, dir: dir.path(), bytes: 0, asked: Instant::now() };
        let work = async {
            let chosen = match set {
                Some(set) => Some(self.choose_from(set, cells_of(db).is_some()).await?),
                None => self.choose(name, time).await?,
            };
            let Some((held, name, index)) = chosen else { return Ok(None) };
            hold = Some(held);
            if time.is_none() && only.is_some_and(|c| !index.collections.contains_key(c)) {
                return Ok(None);
            }
            care.room(index.files.iter().map(|f| f.size).sum())?;
            // The logs come first: without them, the large files are not needed.
            let mut later =
                Later { dir: dir.path(), files: Vec::new(), delta: Delta::new(), size: 0, count: 0 };
            if time.is_some() {
                self.changes(&index, time, &mut |ops| later.add(ops)).await?;
                if !later.delta.is_empty() {
                    later.save()?;
                }
            }
            let mut files = self.download(&index, &dir, &mut |n| care.step(n)).await?;
            files.append(&mut later.files);
            Ok::<_, Bad>(Some((name, files, index)))
        };
        let found = self.runtime.block_on(work)?;
        let (name, files, index) =
            found.ok_or_else(|| ApiError::NotFound("no such backup, or it has no such collection".into()))?;
        let before = db.begun();
        let result = db.restore(dir.path(), &files, only, to, replace, accounts);
        let left = match &result {
            Ok(r) => only.is_none() && !accounts && r.users + r.keys > 0,
            Err(_) => false,
        };
        let part = match &result {
            Ok(_) if only.is_none() => left && db.takes_accounts().is_ok(),
            Ok(_) => index.collections.keys().any(|c| !db.has(c)),
            Err(_) => db.begun() != before,
        };
        // A backup on time would now be the latest, without what is not back yet.
        let mut pause = String::new();
        if part {
            let until = chrono::Utc::now().timestamp() + self.plan.every.as_secs() as i64;
            self.partial.store(until, Ordering::Relaxed);
            pause = format!("no backup is made on time before {}", time_text(until as u64 * 1000));
            println!("backup: only a part was restored, so {pause}");
        } else if only.is_none() && result.is_ok() {
            self.partial.store(0, Ordering::Relaxed);
        }
        let restored = result?;
        let (users, keys, restored) = (restored.users, restored.keys, restored.collections);
        if let (Some(c), true) = (only, restored.is_empty()) {
            return Err(ApiError::NotFound(format!("there was no collection {c} at that time")));
        }
        let mut done = json!({"backup": name, "collections": restored});
        let mut notes = Vec::new();
        if index.holds() == Holds::Nothing && restored.is_empty() {
            notes.push("this backup is empty: it holds no collections".to_string());
        }
        if left {
            notes.push(format!("its accounts were not restored (users: {users}, API keys: {keys})"));
        }
        if part {
            notes.push(format!("only a part is back, so {pause}"));
        }
        if !notes.is_empty() {
            done["note"] = json!(notes.join("; "));
        }
        if accounts {
            done["accounts"] = json!({"users": users, "keys": keys});
        }
        let mut at = String::new();
        if let Some(t) = time {
            done["time"] = json!(time_text(t));
            at = format!(" and the logs up to {}", time_text(t));
        }
        if let Some(set) = set {
            done["set"] = json!(set);
            at = format!(" of the set {set}");
        }
        let people = if accounts { ", with its users and API keys" } else { "" };
        println!("restored {restored:?} from backup {name}{at}{people}");
        Ok(done)
    }
}
