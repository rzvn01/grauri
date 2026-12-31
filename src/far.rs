//! Parts of a collection in other cells. A cell is a complete Grauri. A part is an ordinary
//! collection there with a name that no client can use, so storing it, taking it over and backing
//! it up work as always. The first cell is the front: clients talk to it, and it knows all
//! collections.
//!
//! `Far` is the side that asks, for one part and one request. `answer` is the other side.
mod answer;
mod cells;
mod encode;
mod part;
mod placed;

pub use answer::{answer, slowly, Told};
use answer::{not_here, pause};
use cells::Way;
pub use cells::{strict, waits, Cells, Strict};
use encode::put_search;
pub use part::Far;
use placed::OCCUPIED_FOR;
pub use placed::{move_time, set_move_time, Moving, Placed, Shown, HIDDEN, OCCUPIED};

use crate::collection::{as_stored, prepare, Inner, Later, SearchParams};
use crate::db::{Collection, Db, Update};
use crate::engine::Error;
use crate::explain::Sent;
use crate::filter::Filter;
use crate::formula::Expr;
use crate::limits;
use crate::parts::{Blend, Counts, Facets, Given, Order, Part, Scope, Search, State, Tally, What};
use crate::query::Shape;
use crate::relay::{Connector, NEWEST, RETRY};
use crate::rights;
use crate::types::{ApiError, ApiResult, Fault, Point, PointId, Vector};
use crate::wire::{put_all, put_text, Wire};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

/// Of the messages. A cell answers only the version that it knows.
const VERSION: u8 = 1;

thread_local! {
    static STRICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static WAITS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Which leader of the front sent a change (its time of leading, and its number in a group), and how
/// often it has lost sight of one before. A cell
/// refuses changes with a lower number than it has seen. So nothing arrives late, once its sender
/// has given it up and something newer was stored.
pub type Term = (u64, u64, u64);

/// The answer to a change with a lower number.
pub const OUTDATED: &str = "the front has sent something newer meanwhile";

const STATE: u8 = 1;
pub const COUNT: u8 = 2;
const FIND: u8 = 3;
const SCAN: u8 = 4;
const SAMPLE: u8 = 5;
const ORDERED: u8 = 6;
const COUNTS: u8 = 7;
const BEST: u8 = 8;
const TALLY: u8 = 9;
const FORMULA: u8 = 10;
const VECTORS: u8 = 11;
const VALUES: u8 = 12;
const POINTS: u8 = 13;
const FACET: u8 = 14;
const FAILED: u8 = 15;
const LIST: u8 = 16;
/// The next points after an id, as they are stored. For a move.
pub const COPY: u8 = 20;
/// Stores such points as they are. This is a change.
pub const FILL: u8 = 21;
/// Of a backup of all cells: keep this moment, and whether it is stored.
const MARK: u8 = 30;
const MARKED: u8 = 31;
/// The next points of a part as they are stored, for a snapshot.
const ROWS: u8 = 40;
/// Once an answer to that has so many bytes, the rest comes with the next one. Smaller answers are
/// not refused because of large ones at the same time.
const PAGE: usize = 2 << 20;
/// The most points in such an answer if they are read from files. Changes of the part wait for it.
const FROM_FILES: usize = 200;
/// The same as `CHANGE`, for points of a snapshot: their vectors are as they are stored.
pub const STORED: u8 = 41;
/// From here on, something changes.
pub const CHANGE: u8 = 64;
pub const CREATE: u8 = 65;
pub const DELETE: u8 = 66;
pub const SCHEMA: u8 = 67;
pub const SETTINGS: u8 = 68;
pub const ADD_VECTOR: u8 = 69;
pub const REMOVE_VECTOR: u8 = 70;
/// All settings as they are given, instead of some of them.
pub const REPLACE: u8 = 71;

fn changes(what: u8) -> bool {
    what >= CHANGE || matches!(what, FILL | STORED)
}

/// So many bytes of points are copied at a time. Larger questions and answers count as memory of
/// all requests together.
const COPIED: usize = 900 << 10;

// ---------- the side that asks ----------

// ---------- the side that answers ----------
