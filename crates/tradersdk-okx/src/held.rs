//! The margin modes of the open positions, as the order connection tells them.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;

use crate::wire::PositionRow;

pub(crate) const CHANNEL: &str = "positions";

/// What the positions channel has said on the current connection.
///
/// OKX sends the whole list after the subscription and every few seconds, and
/// a position by itself when it changes. Such a change comes about 50 ms after
/// the fill.
#[derive(Clone, Default)]
pub(crate) struct Held {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    /// `None` until the whole list has arrived.
    open: Option<Vec<Entry>>,
    /// The pages of a list that goes on in the next message.
    pages: Vec<Entry>,
}

#[derive(Clone)]
struct Entry {
    instrument: String,
    /// `net`, `long` or `short`.
    slot: String,
    mode: MarginMode,
    /// `None` for a position that was closed.
    side: Option<PositionSide>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Push {
    event_type: String,
    #[serde(default)]
    cur_page: u32,
    #[serde(default)]
    last_page: bool,
    data: Vec<PositionRow>,
}

/// The message that asks for the positions in perpetuals.
pub(crate) fn subscribe() -> Value {
    json!({"op": "subscribe", "args": [{"channel": CHANNEL, "instType": "SWAP"}]})
}

impl Held {
    /// Know nothing until the next whole list.
    pub fn forget(&self) {
        *self.lock() = State::default();
    }

    /// Take a message of the channel. One that cannot be read may hide a
    /// change, so nothing is known after it.
    pub fn update(&self, text: &str) {
        let push = serde_json::from_str::<Push>(text).ok();
        let read = push.and_then(|push| {
            let rows = push.data.iter().map(Entry::read);
            Some((rows.collect::<Option<Vec<_>>>()?, push))
        });
        let mut state = self.lock();
        match read {
            Some((rows, push)) => state.apply(rows, &push),
            None => *state = State::default(),
        }
    }

    /// The margin mode of the open positions on this side. `None` when there is
    /// none, when both modes are open, and when the list is not known.
    pub fn mode(&self, instrument: &str, side: PositionSide) -> Option<MarginMode> {
        let state = self.lock();
        let mut modes = state
            .open
            .iter()
            .flatten()
            .filter(|entry| entry.instrument == instrument && entry.side == Some(side))
            .map(|entry| entry.mode);
        let mode = modes.next()?;
        modes.all(|other| other == mode).then_some(mode)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn apply(&mut self, rows: Vec<Entry>, push: &Push) {
        if push.event_type == "snapshot" {
            if push.cur_page <= 1 {
                self.pages.clear();
            }
            self.pages.extend(rows);
            if push.last_page {
                self.open = Some(std::mem::take(&mut self.pages));
            }
            return;
        }
        for row in rows {
            // A change between two pages is newer than the first of them.
            if !self.pages.is_empty() {
                put(&mut self.pages, row.clone());
            }
            if let Some(open) = &mut self.open {
                put(open, row);
            }
        }
    }
}

fn put(list: &mut Vec<Entry>, row: Entry) {
    list.retain(|entry| !entry.is_same_position(&row));
    if row.side.is_some() {
        list.push(row);
    }
}

impl Entry {
    fn read(row: &PositionRow) -> Option<Self> {
        Some(Self {
            instrument: row.inst_id.clone(),
            slot: row.pos_side.clone(),
            mode: row.margin_mode()?,
            side: row.side().ok()?,
        })
    }

    fn is_same_position(&self, other: &Self) -> bool {
        (&self.instrument, &self.slot, self.mode) == (&other.instrument, &other.slot, other.mode)
    }
}
