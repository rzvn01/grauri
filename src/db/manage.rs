//! Creating, changing and deleting collections, their vectors, aliases and payload indexes.
use super::*;

impl Db {
    /// Creates a collection, in all cells that get a part of it.
    pub fn create(&self, name: &str, config: Value) -> ApiResult<()> {
        check_name(name)?;
        check_depth(&[&config])?;
        check_payload_settings(&config)?;
        let (Some(parts), Some(cells)) = (parts_wanted(&config), self.cells.get()) else {
            return self.store_new(name, json!({"config": config}));
        };
        let taken = || self.collections.read().contains_key(name) || self.aliases.read().contains_key(name);
        if taken() {
            return Err(ApiError::Conflict(format!("Wrong input: Collection `{name}` already exists!")));
        }
        if parts > parts::MOST as u64 {
            return Err(bad(format!("`shard_number` may be at most {}, not {parts}", parts::MOST)));
        }
        // Mistakes in the settings are found before anything is made.
        parse_config(&config, true)?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let placed = Placed::new(id, cells.choose(parts as usize));
        let _on = self.hold.read();
        cells.making.lock().insert(placed.id.clone());
        let parts_made =
            self.tell_cells(&placed, far::CREATE, |_, q| (config.clone(), parts as usize).put(q));
        let entry =
            || self.store_new(name, json!({"config": config, "placed": placed.json(&placed.cells())}));
        // If nobody knows whether the entry is stored, the parts may be needed. `tend_cells` decides
        // that later.
        let (made, needless) = match parts_made {
            Err(e) => (Err(e), true),
            Ok(()) => match entry() {
                Err(e) => {
                    let unsure = is_unsure(&e);
                    (Err(e), !unsure)
                }
                Ok(()) => (Ok(()), false),
            },
        };
        if needless {
            let _ = self.tell_cells(&placed, far::DELETE, |_, _| {});
        }
        cells.making.lock().remove(&placed.id);
        made
    }

    /// Makes a part of a collection of another cell. It may be there already.
    pub(crate) fn create_part(&self, name: &str, config: Value, share: usize) -> ApiResult<()> {
        if !name.starts_with(HIDDEN) || share == 0 {
            return Err(bad("this is not the name of a part"));
        }
        if self.hidden(name).is_ok() {
            return Ok(());
        }
        self.store_new(name, json!({"config": config, "share": share}))
    }

    pub(super) fn store_new(&self, name: &str, mut meta: Value) -> ApiResult<()> {
        let mut last = self.admin.lock();
        if self.collections.read().contains_key(name) || self.aliases.read().contains_key(name) {
            return Err(ApiError::Conflict(format!("Wrong input: Collection `{name}` already exists!")));
        }
        meta["number"] = json!(*last + 1);
        meta["schema"] = json!({});
        meta["small"] = json!(true);
        let c = Collection::new(&meta, &self.cache)?;
        let _kept = self.write(vec![Op::Put(format!("{META}{name}").into(), c.meta())])?;
        *last += 1;
        self.collections.write().insert(name.to_string(), Arc::new(c));
        Ok(())
    }

    /// Stores new settings, unless they cannot be carried out. The index is built again if they
    /// concern it.
    pub fn change_settings(&self, name: &str, new: &Value) -> ApiResult<()> {
        check_payload_settings(new)?;
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        if let Some(placed) = &c.placed {
            self.tell_cells(placed, far::SETTINGS, |_, q| new.put(q))?;
        }
        self.change_settings_of(&c, name, new, false, &|| Ok(()))
    }

    /// `whole`: these are all settings, not only some that change.
    pub(crate) fn change_settings_of(
        &self,
        c: &Arc<Collection>,
        name: &str,
        new: &Value,
        whole: bool,
        still: Still,
    ) -> ApiResult<()> {
        let turn = self.turn();
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let old = c.config.read().clone();
        let mut config = if whole { new.clone() } else { old.clone() };
        let some = new.as_object().filter(|_| !whole);
        for (k, v) in some.into_iter().flatten().filter(|(k, v)| !v.is_null() && *k != "vectors") {
            change_setting(&mut config, k, v);
        }
        let single = config["vectors"].get("size").is_some_and(|s| !s.is_object());
        let named = new["vectors"].as_object().filter(|_| !whole);
        for (vector, new) in named.into_iter().flatten() {
            let one = if single && vector.is_empty() {
                Some(&mut config["vectors"])
            } else {
                config["vectors"].get_mut(vector).filter(|_| !single)
            };
            let one = one.ok_or_else(|| {
                bad(format!("Wrong input: Vector params for {vector} are not specified in config"))
            })?;
            for k in ["hnsw_config", "quantization_config", "on_disk"] {
                if !new[k].is_null() {
                    change_setting(one, k, &new[k]);
                }
            }
        }
        check_depth(&[&config])?;
        // Whoever sets `on_disk` gets what it means now.
        let set = |v: &Value| v["on_disk"] == json!(true);
        let was = c.small.load(Ordering::Relaxed);
        let small = was || new["vectors"].as_object().is_some_and(|o| o.values().any(set));
        let (dense, _) = parse_config(&config, small)?;
        let cache = payload_cache(&config, &self.cache);
        let costs = c.parts.iter().map(|p| p.read().index_cost(&dense, cache.is_none()));
        let (more, meanwhile) = costs.fold((0, 0), |sum, x| (sum.0 + x.0, sum.1 + x.1));
        let _claim = self.claim(turn, more, meanwhile)?;
        // Searches go on meanwhile. Changes wait for the lock above.
        let ready: Result<Vec<_>, _> = c.parts.iter().map(|p| p.read().prepare_index(&dense)).collect();
        let ready = ready.map_err(ApiError::Outside)?;
        *c.config.write() = config;
        c.small.store(small, Ordering::Relaxed);
        let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        let _kept = written.inspect_err(|_| {
            *c.config.write() = old;
            c.small.store(was, Ordering::Relaxed);
        })?;
        let mut all = c.write();
        for (inner, ready) in all.iter_mut().zip(ready) {
            inner.change_index(&dense, ready);
            // The payloads that exist follow in the background.
            inner.keep_payloads(cache.clone());
        }
        // Before anybody else can ask.
        c.expected.store(all.iter().map(|p| p.expected()).sum(), Ordering::SeqCst);
        Ok(())
    }

    pub(super) fn names_in(&self, config: &Value, small: bool) -> ApiResult<Names> {
        let (mut dense, sparse) = parse_config(config, small)?;
        dense.values_mut().for_each(|p| p.cache = self.cache.to_path_buf());
        Ok((dense, sparse))
    }

    /// Existing points have no vector under the new name.
    pub fn add_vector(&self, name: &str, vector: &str, spec: &Value) -> ApiResult<u64> {
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        let new = !c.held().settings().has_vector_name(vector);
        if let Some(placed) = c.placed.as_ref().filter(|_| new) {
            // Vectors of an earlier name must not come back, if a cell has missed its end.
            self.tell_cells(placed, far::REMOVE_VECTOR, |_, q| put_text(vector, q))?;
            self.tell_cells(placed, far::ADD_VECTOR, |_, q| {
                put_text(vector, q);
                spec.put(q);
            })?;
        }
        self.add_vector_to(&c, name, vector, spec, &|| Ok(()))
    }

    /// The same only in this cell.
    pub(crate) fn add_vector_to(
        &self,
        c: &Arc<Collection>,
        name: &str,
        vector: &str,
        spec: &Value,
        still: Still,
    ) -> ApiResult<u64> {
        let odd = |c: char| c.is_control() || "<>:\"/\\|?*".contains(c);
        if vector.len() > 200 || vector.contains(odd) || [".", ".."].contains(&vector) {
            return Err(bad(format!("invalid vector name `{vector}`")));
        }
        let (kind, given) = match (&spec["dense"], &spec["sparse"]) {
            (Value::Object(d), Value::Null) => ("vectors", d),
            (Value::Null, Value::Object(s)) => ("sparse_vectors", s),
            _ => return Err(bad("either `dense` or `sparse` is required")),
        };
        let keys = ["size", "distance", "datatype", "multivector_config", "modifier"];
        let given: Map<String, Value> =
            given.clone().into_iter().filter(|(k, v)| keys.contains(&k.as_str()) && !v.is_null()).collect();
        self.change_vectors(c, name, still, |config, versions| {
            if config["vectors"].get("size").is_some_and(|s| !s.is_object()) {
                config["vectors"] = json!({"": config["vectors"]});
            }
            for k in ["vectors", "sparse_vectors"] {
                let Some(have) = config[k].get(vector) else { continue };
                if k == kind && keys.iter().all(|x| have[*x] == *given.get(*x).unwrap_or(&Value::Null)) {
                    return Ok(false);
                }
                return Err(bad(format!(
                    "Wrong input: Vector `{vector}` already exists with a different configuration"
                )));
            }
            if !config[kind].is_object() {
                config[kind] = json!({});
            }
            config[kind][vector] = Value::Object(given);
            *versions.entry(vector.to_string()).or_default() += 1;
            Ok(true)
        })
    }

    /// Removes the vectors with this name from all points, in all cells.
    pub fn remove_vector(&self, name: &str, vector: &str) -> ApiResult<u64> {
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        // Here first: whoever finds only a part of it removed goes on, see `align`.
        let done = self.remove_vector_from(&c, name, vector, &|| Ok(()))?;
        if let Some(placed) = &c.placed {
            self.tell_cells(placed, far::REMOVE_VECTOR, |_, q| put_text(vector, q))?;
        }
        Ok(done)
    }

    /// The same only in this cell.
    pub(crate) fn remove_vector_from(
        &self,
        c: &Arc<Collection>,
        name: &str,
        vector: &str,
        still: Still,
    ) -> ApiResult<u64> {
        self.change_vectors(c, name, still, |config, _| {
            if vector.is_empty() && config["vectors"].get("size").is_some_and(|s| !s.is_object()) {
                config["vectors"] = json!({});
                return Ok(true);
            }
            let mut lists = ["vectors", "sparse_vectors"].into_iter();
            Ok(lists.any(|k| config[k].as_object_mut().is_some_and(|o| o.remove(vector).is_some())))
        })
    }

    /// `edit` returns false if nothing changes.
    pub(super) fn change_vectors(
        &self,
        c: &Arc<Collection>,
        name: &str,
        still: Still,
        edit: impl FnOnce(&mut Value, &mut BTreeMap<String, u64>) -> ApiResult<bool>,
    ) -> ApiResult<u64> {
        let turn = self.turn();
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let old = (c.config.read().clone(), c.versions.read().clone());
        let (mut config, mut versions) = old.clone();
        if edit(&mut config, &mut versions)? {
            check_depth(&[&config])?;
            let (dense, sparse) = self.names_in(&config, c.small.load(Ordering::Relaxed))?;
            let more = c.parts.iter().map(|p| p.read().names_cost(&dense, &sparse)).sum();
            let _claim = self.claim(turn, more, more)?;
            *c.config.write() = config;
            *c.versions.write() = versions;
            let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
            let _kept = written.inspect_err(|_| (*c.config.write(), *c.versions.write()) = old)?;
            c.write().iter_mut().for_each(|inner| inner.change_names(&dense, &sparse));
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    /// Deletes a collection, with its parts in other cells. False if there is none.
    pub fn delete(&self, name: &str) -> ApiResult<bool> {
        if name.starts_with(HIDDEN) {
            return Ok(false);
        }
        let placed = self.find(name).ok().and_then(|c| c.placed.clone());
        let _on = placed.as_ref().map(|_| self.hold.read());
        let done = self.delete_here(name)?;
        if let Some(placed) = placed.filter(|_| done) {
            self.delete_parts(name, &placed);
        }
        Ok(done)
    }

    /// For parts that nobody finds any more. What cannot be removed now is removed later.
    pub(super) fn delete_parts(&self, name: &str, placed: &Placed) {
        if let Err(e) = self.tell_cells(placed, far::DELETE, |_, _| {}) {
            eprintln!("parts of `{name}` that nobody needs are still there: {e:?}");
        }
    }

    /// The same only in this cell. The name can also be one of a part.
    pub(crate) fn delete_here(&self, name: &str) -> ApiResult<bool> {
        let _admin = self.admin.lock();
        let Some(c) = self.collections.read().get(name).cloned() else {
            return Ok(false);
        };
        // Whoever asks for a part holds up all changes with a higher number meanwhile.
        let quiet = match c.share {
            0 => c.gate.quiet(),
            _ => match c.gate.enter_within(SHORTLY) {
                Some(entry) => entry.quiet(),
                None => return Err(ApiError::Outside(far::OCCUPIED.into())),
            },
        };
        let mut aliases = self.aliases.read().clone();
        for old in aliases.iter().filter(|(_, to)| *to == name).map(|(a, _)| a.as_str()).chain([name]) {
            if !old.starts_with(HIDDEN) {
                crate::snapshot::detach(self, old)?;
            }
        }
        aliases.retain(|_, to| to != name);
        let mut ops = c.deletions();
        ops.push(Op::Delete(format!("{META}{name}").into()));
        ops.push(Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap()));
        let _kept = self.write(ops)?;
        quiet.close();
        *self.aliases.write() = aliases;
        self.collections.write().remove(name);
        memory::freed();
        Ok(true)
    }

    /// Creates, renames and deletes other names of collections, all of them or none.
    pub fn change_aliases(&self, actions: &Value) -> ApiResult<()> {
        let _admin = self.admin.lock();
        let mut aliases = self.aliases.read().clone();
        for a in actions.as_array().ok_or_else(|| bad("`actions` must be a list"))? {
            let text =
                |v: &Value| v.as_str().map(String::from).ok_or_else(|| bad("alias action is incomplete"));
            let missing = |n: &str| ApiError::NotFound(format!("Not found: Alias {n} does not exists!"));
            if let Some(x) = a.get("create_alias") {
                let (to, name) = (text(&x["collection_name"])?, text(&x["alias_name"])?);
                let all = self.collections.read();
                if !all.contains_key(&to) || to.starts_with(HIDDEN) {
                    return Err(ApiError::NotFound(format!("Not found: Collection `{to}` doesn't exist!")));
                }
                if all.contains_key(&name) {
                    return Err(ApiError::Conflict(format!(
                        "Wrong input: Collection `{name}` already exists!"
                    )));
                }
                check_name(&name)?;
                aliases.insert(name, to);
            } else if let Some(x) = a.get("delete_alias") {
                let name = text(&x["alias_name"])?;
                aliases.remove(&name).ok_or_else(|| missing(&name))?;
            } else if let Some(x) = a.get("rename_alias") {
                let old = text(&x["old_alias_name"])?;
                let to = aliases.remove(&old).ok_or_else(|| missing(&old))?;
                let new = text(&x["new_alias_name"])?;
                check_name(&new)?;
                aliases.insert(new, to);
            } else {
                return Err(bad("unknown alias action"));
            }
        }
        let _kept = self.write(vec![Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap())])?;
        crash_point("aliases-before-visible");
        *self.aliases.write() = aliases;
        Ok(())
    }

    /// `spec` is None to remove the entry.
    pub fn set_schema(&self, name: &str, field: &str, spec: Option<&Value>) -> ApiResult<u64> {
        check_path(field)?;
        check_depth(&spec.into_iter().collect::<Vec<_>>())?;
        spec.map(Field::new).transpose()?;
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        if let Some(placed) = &c.placed {
            self.tell_cells(placed, far::SCHEMA, |_, q| {
                put_text(field, q);
                spec.cloned().put(q);
            })?;
        }
        self.set_schema_of(&c, name, field, spec, &|| Ok(()))
    }

    /// Makes or removes the index of a payload field, only in this cell.
    pub(crate) fn set_schema_of(
        &self,
        c: &Arc<Collection>,
        name: &str,
        field: &str,
        spec: Option<&Value>,
        still: Still,
    ) -> ApiResult<u64> {
        let turn = if spec.is_some() { self.turn() } else { None };
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let more = if spec.is_some() { c.held().slots() * 64 } else { 0 };
        let _claim = self.claim(turn, more, more)?;
        // Searches go on while the index is built. Changes wait for the lock above.
        let build = |part: &RwLock<Inner>| -> ApiResult<_> {
            let Some(new) = spec.map(Field::new).transpose()? else { return Ok(None) };
            let index = part.read().build_index(field, new);
            Ok(Some(index.map_err(|e| ApiError::Outside(format!("the index cannot be built: {e}")))?))
        };
        let new = c.parts.iter().map(build).collect::<ApiResult<_>>()?;
        let old = c.put_schema(field, new);
        let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        if let Err(e) = written {
            c.put_schema(field, old);
            return Err(e);
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }
}
