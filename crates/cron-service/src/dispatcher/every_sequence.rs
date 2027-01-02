//! Tries every order in which two servers, a caller and the store can act on one
//! schedule, and checks the promises about attempts after every step.
//!
//! The simulation runs whole servers and picks what happens at random, so it can
//! miss an unlucky order of steps. This test leaves none out, for one schedule with
//! a few attempts. Servers crash in it, and a write can fail, be stored without an
//! answer, or arrive after its server has given up on it.
//!
//! Every change of the schedule is made by the real functions of `domain`, see
//! [`Search::after`]. The steps around them, such as calling the target after a
//! claim, are written down here a second time, in [`Step`]. Whoever changes these
//! steps in `attempts` has to change them here as well.
//!
//! The servers have the same time here, and one that waits for its target keeps its
//! time limit. A compare-and-swap succeeds only if nothing was written since the
//! schedule was read. A server whose copy is out of date can therefore do nothing
//! but read it again, so here it always has the newest one.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};

use super::*;
use crate::domain::{
    Claim, ClaimId, EventId, FirstRun, Progress, Recurrence, Schedule, State, Timestamp, Timing,
    Transition,
};
use crate::test_support::{seconds, test_schedule};

/// Time passes in steps of this many seconds.
const TICK: i64 = 20;
const CLAIM_TICKS: u8 = 2;
const DELIVERY_TICKS: u8 = 1;
const RETRY_TICKS: u8 = 1;
const MAX_AGE_TICKS: u8 = 3;

/// How far the runs of a recurring schedule are apart.
const PERIOD: Duration = Duration::from_secs(60);

/// A schedule as it is stored at some moment, by its position in
/// [`Search::schedules`].
type Stored = u16;

/// How an attempt went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Answer {
    Accepted,
    Failed,
    Rejected,
}

/// What a server does next. These are the steps of `Attempts::try_make`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Step {
    /// Claims the schedule if it is due.
    Claim,
    /// Reads the schedule again, because its claim `next` got no answer.
    CheckClaim { found: Stored, next: Stored },
    /// Calls the target. If the claim took too long, it puts back what it `found`,
    /// unless that has become `None` because of a later write.
    Start {
        found: Option<Stored>,
        claimed: Stored,
    },
    /// The attempt is in progress.
    Wait { claimed: Stored, until: u8 },
    /// Stores how the attempt went that ended `at` this time.
    StoreEnd {
        claimed: Stored,
        answer: Answer,
        at: u8,
    },
}

/// What a caller can ask for. Each happens at most once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Call {
    Cancel,
    FewerRetries,
    NewTimes,
    NewTimesAgain,
}

/// Something that changes a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Change {
    /// `was_paused` says whether the server had paused the endpoint.
    Claim {
        number: u8,
        was_paused: bool,
    },
    End {
        claimed: Stored,
        answer: Answer,
    },
    PutBack {
        found: Stored,
    },
    Call(Call),
}

/// Everything that matters for what can happen next, and what has to be known to
/// check the promises.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct World {
    now: u8,
    stored: Stored,
    servers: [Step; 2],
    /// A write that has not arrived. It succeeds unless another one comes first.
    late: Option<Stored>,
    /// Which calls the caller has made, as bits.
    calls: u8,
    /// How often the target was called, with two bits for each event.
    attempts: u64,
    /// Which events the target has accepted, as bits.
    accepted: u32,
    /// Until when an attempt can go on whose server has crashed.
    abandoned_until: u8,
}

impl World {
    /// Every schedule that somebody still refers to.
    fn schedules(&self) -> impl Iterator<Item = Stored> {
        let of_servers = self.servers.into_iter().flat_map(|server| match server {
            Step::Claim => [None, None],
            Step::CheckClaim { found, next } => [Some(found), Some(next)],
            Step::Start { found, claimed } => [found, Some(claimed)],
            Step::Wait { claimed, .. } | Step::StoreEnd { claimed, .. } => [Some(claimed), None],
        });
        let of_store = [Some(self.stored), self.late];
        of_store.into_iter().chain(of_servers).flatten()
    }
}

/// How a write can go if nothing was written since the schedule was read. A failed
/// one changes nothing, and the server can do the same again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Write {
    Done,
    DoneWithoutAnswer,
    Late,
}

/// All worlds that can follow from a first one.
struct Search {
    calls: &'static [Call],
    /// The caller makes its calls until then.
    last_call: u8,
    /// Every schedule can have ended by then.
    end: u8,
    schedules: Vec<Schedule>,
    numbers: HashMap<String, Stored>,
    changes: HashMap<(Stored, Change, u8), Option<Stored>>,
    events: Vec<EventId>,
    /// The events that each schedule names, as bits.
    events_of: Vec<u32>,
    worlds: Vec<World>,
    known: HashMap<World, u32>,
    /// From which world each one was reached first.
    origins: Vec<u32>,
    /// The steps that servers take when nothing goes wrong, from and to.
    faultless: Vec<(u32, u32)>,
}

fn at(tick: u8) -> Timestamp {
    seconds(i64::from(tick) * TICK)
}

fn ticks(count: u8) -> Duration {
    Duration::from_secs(u64::from(count) * TICK as u64)
}

/// The event of the run at `time`, whichever run is the present one.
fn event_at(schedule: &Schedule, time: Timestamp) -> EventId {
    let mut schedule = schedule.clone();
    schedule.progress.run.as_mut().unwrap().time = time;
    schedule.event_id()
}

fn claim_id(number: u8) -> ClaimId {
    format!("claim {number}").into()
}

/// Replaces the times of a schedule, as an update does. The earlier ones are a few
/// milliseconds away from the new ones, so that no two runs have the same time.
fn with_new_times(schedule: &Schedule, now: Timestamp, earlier: u64) -> Schedule {
    let mut request = schedule.request.clone();
    let first = match &mut request.timing {
        Timing::Once(_) => FirstRun {
            fire_at: now.plus(ticks(1)),
            delay: Duration::ZERO,
            time: None,
        },
        Timing::Recurring(recurrence) => {
            let start = now.minus(Duration::from_millis(earlier));
            recurrence.start = Some(start);
            recurrence.end = Some(start.plus(PERIOD));
            recurrence.first_run(start, &request.zone, 0.0).unwrap()
        }
    };
    schedule.with_timing(request, &first, now)
}

/// Is due after one tick, and can be attempted twice.
fn once() -> Schedule {
    let mut schedule = test_schedule("s");
    schedule.request.retry.max_retries = 1;
    schedule.request.retry.max_age_seconds = u32::from(MAX_AGE_TICKS) * TICK as u32;
    schedule.first_fire_at = at(1);
    schedule.progress = Progress::waiting_until(at(1));
    schedule
}

/// Has two runs, which are three ticks apart. Each can be attempted twice.
fn recurring() -> Schedule {
    let mut schedule = once();
    schedule.request.timing = Timing::Recurring(Recurrence {
        rule: "rate(1 minute)".to_owned().try_into().unwrap(),
        start: None,
        end: None,
        window_minutes: 0,
    });
    Schedule {
        timing_since: seconds(0),
        ..with_new_times(&schedule, at(1), 2)
    }
}

impl Search {
    /// Goes through every world that can follow from `schedule` until `end`.
    fn run(schedule: Schedule, calls: &'static [Call], last_call: u8, end: u8) -> Self {
        let mut search = Self {
            calls,
            last_call,
            end,
            schedules: Vec::new(),
            numbers: HashMap::new(),
            changes: HashMap::new(),
            events: Vec::new(),
            events_of: Vec::new(),
            worlds: Vec::new(),
            known: HashMap::new(),
            origins: Vec::new(),
            faultless: Vec::new(),
        };
        let first = World {
            now: 0,
            stored: search.number_of(schedule),
            servers: [Step::Claim; 2],
            late: None,
            calls: 0,
            attempts: 0,
            accepted: 0,
            abandoned_until: 0,
        };
        search.reach(0, first, true);
        let mut index = 0;
        while index < search.worlds.len() {
            search.follow(index as u32);
            index += 1;
        }
        search
    }

    fn number_of(&mut self, schedule: Schedule) -> Stored {
        let next = Stored::try_from(self.schedules.len()).unwrap();
        match self.numbers.entry(format!("{schedule:?}")) {
            Entry::Occupied(known) => return *known.get(),
            Entry::Vacant(new) => new.insert(next),
        };
        let mut events = 1 << self.event(schedule.event_id());
        let progress = &schedule.progress;
        let replaced = progress.replaced.as_ref().map(|replaced| replaced.time);
        let last = progress.run.as_ref().and_then(|run| run.last.as_ref());
        for time in replaced.into_iter().chain(last.map(|last| last.time)) {
            events |= 1 << self.event(event_at(&schedule, time));
        }
        self.events_of.push(events);
        self.schedules.push(schedule);
        next
    }

    fn event(&mut self, id: EventId) -> usize {
        let known = self.events.iter().position(|event| *event == id);
        known.unwrap_or_else(|| {
            self.events.push(id);
            assert!(self.events.len() <= 32, "a world has no room for more");
            self.events.len() - 1
        })
    }

    fn event_of(&mut self, stored: Stored) -> usize {
        let id = self.schedule(stored).event_id();
        self.event(id)
    }

    /// The schedule after a change at `now`, or `None` if the rules do not allow it.
    /// All that is tested here comes from the functions that this calls.
    fn after(&mut self, stored: Stored, change: Change, now: u8) -> Option<Stored> {
        if let Some(known) = self.changes.get(&(stored, change, now)) {
            return *known;
        }
        let schedule = &self.schedules[usize::from(stored)];
        let progress = |progress| Schedule {
            progress,
            ..schedule.clone()
        };
        let changed = match change {
            Change::Claim { number, was_paused } => {
                let claim = Transition::Claim(Claim {
                    until: at(now + CLAIM_TICKS),
                    claim_id: claim_id(number),
                    was_paused,
                });
                schedule.apply(claim, at(now)).ok().map(progress)
            }
            Change::End { claimed, answer } => {
                let claimed = &self.schedules[usize::from(claimed)];
                let State::Delivering { claim_id, .. } = &claimed.progress.state else {
                    panic!("only a claimed schedule is attempted");
                };
                let error = "an error".to_owned();
                let outcome = match answer {
                    Answer::Accepted => Transition::Accept,
                    Answer::Rejected => Transition::Reject { error },
                    Answer::Failed => Transition::Fail {
                        error,
                        retry_at: at(now + RETRY_TICKS),
                    },
                };
                schedule
                    .end_attempt(claim_id, outcome, at(now))
                    .map(progress)
            }
            Change::PutBack { found } => {
                let found = &self.schedules[usize::from(found)];
                Some(progress(found.progress.clone()))
            }
            Change::Call(Call::Cancel) => schedule
                .apply(Transition::Cancel, at(now))
                .ok()
                .map(progress),
            Change::Call(call) => schedule.check_update().ok().map(|()| match call {
                Call::NewTimes => with_new_times(schedule, at(now), 1),
                Call::NewTimesAgain => with_new_times(schedule, at(now), 0),
                Call::Cancel => panic!("is no update"),
                Call::FewerRetries => {
                    let mut request = schedule.request.clone();
                    request.retry.max_retries = 0;
                    schedule.with_request(request).unwrap()
                }
            }),
        };
        let number = changed.map(|changed| self.number_of(changed));
        self.changes.insert((stored, change, now), number);
        number
    }

    fn schedule(&self, stored: Stored) -> &Schedule {
        &self.schedules[usize::from(stored)]
    }

    /// A number for a claim that no schedule in this world has.
    fn unused_claim(&self, world: &World) -> u8 {
        let is_used = |number: &u8| {
            let claim = claim_id(*number);
            world.schedules().any(|stored| {
                let progress = &self.schedule(stored).progress;
                let replaced = progress.replaced.as_ref();
                matches!(&progress.state, State::Delivering { claim_id, .. } if *claim_id == claim)
                    || replaced.is_some_and(|replaced| replaced.claim_id == claim)
            })
        };
        (0..).find(|number| !is_used(number)).unwrap()
    }

    /// Notes that `world` follows from the one at `origin`.
    fn reach(&mut self, origin: u32, mut world: World, is_faultless: bool) {
        // Worlds count as one if they differ only in what no longer matters, or in
        // which server is which.
        if world.abandoned_until <= world.now {
            world.abandoned_until = 0;
        }
        let events_of = |stored| self.events_of[usize::from(stored)];
        let events = world
            .schedules()
            .fold(0, |all, stored| all | events_of(stored));
        world.accepted &= events;
        for event in 0..self.events.len() {
            if events & (1 << event) == 0 {
                world.attempts &= !(0b11 << (2 * event));
            }
        }
        world.servers.sort_unstable();
        let next = self.worlds.len() as u32;
        let number = *self.known.entry(world).or_insert(next);
        if number == next {
            self.worlds.push(world);
            self.origins.push(origin);
        }
        if is_faultless {
            self.faultless.push((origin, number));
        }
    }

    /// Everything that can happen next in the world at `index`.
    fn follow(&mut self, index: u32) {
        let world = self.worlds[index as usize];
        let at_limit =
            |step: &Step| matches!(step, Step::Wait { until, .. } if *until == world.now);
        if world.now < self.end && !world.servers.iter().any(at_limit) {
            let now = world.now + 1;
            self.reach(index, World { now, ..world }, true);
        }
        if let Some(late) = world.late {
            let is_writer = |step: &Step| self.end_of(*step, world.stored) == Some(late);
            let writer = world.servers.iter().position(is_writer);
            let arrived = self.store(index, world, writer, late);
            self.reach(index, arrived, false);
        }
        if world.now <= self.last_call {
            for (bit, call) in self.calls.iter().enumerate() {
                self.call(index, world, 1 << bit, *call);
            }
        }
        for server in 0..world.servers.len() {
            self.act(index, world, server);
            self.crash(index, world, server);
        }
    }

    /// The caller reads and changes the schedule. If somebody writes in between, it
    /// does so again, which is the same as doing it later.
    fn call(&mut self, index: u32, world: World, bit: u8, call: Call) {
        if world.calls & bit != 0 {
            return;
        }
        let Some(next) = self.after(world.stored, Change::Call(call), world.now) else {
            return;
        };
        let mut after = self.store(index, world, None, next);
        after.calls |= bit;
        if matches!(call, Call::NewTimes | Call::NewTimesAgain) {
            // A one-time event keeps its ID, and gets all of its attempts again.
            after.attempts &= !(0b11 << (2 * self.event_of(next)));
        }
        self.reach(index, after, false);
    }

    fn crash(&mut self, index: u32, world: World, server: usize) {
        let mut after = world;
        if let Step::Wait { until, .. } = world.servers[server] {
            // The target may not notice that nobody waits for it any more.
            after.abandoned_until = after.abandoned_until.max(until);
        }
        after.servers[server] = Step::Claim;
        self.reach(index, after, false);
    }

    /// Every way in which a server can go on without a crash.
    fn act(&mut self, index: u32, world: World, server: usize) {
        let mut after = world;
        match world.servers[server] {
            Step::Claim => {
                let found = world.stored;
                // The due index lists it from then on. It can also list what has
                // changed since, so a server can try at any time.
                let due_at = self.schedule(found).progress.due_at();
                let is_due = due_at.is_some_and(|due_at| due_at <= at(world.now));
                let number = self.unused_claim(&world);
                // A pause only makes a difference if the run that was found is over.
                let claims: BTreeSet<_> = [false, true]
                    .into_iter()
                    .filter_map(|was_paused| {
                        let claim = Change::Claim { number, was_paused };
                        self.after(found, claim, world.now)
                    })
                    .collect();
                for next in claims {
                    self.check_claim(index, found, next);
                    self.write(index, world, server, next, is_due, |write| match write {
                        Write::Done => Step::Start {
                            found: Some(found),
                            claimed: next,
                        },
                        Write::DoneWithoutAnswer | Write::Late => Step::CheckClaim { found, next },
                    });
                }
            }
            Step::CheckClaim { found, next } => {
                after.servers[server] = if self.has_progress_of(world.stored, next) {
                    Step::Start {
                        found: Some(found),
                        claimed: world.stored,
                    }
                } else {
                    Step::Claim
                };
                self.reach(index, after, true);
            }
            Step::Start { found, claimed } => self.start(index, world, server, found, claimed),
            Step::Wait { claimed, .. } => {
                for answer in [Answer::Accepted, Answer::Failed, Answer::Rejected] {
                    after.accepted = world.accepted;
                    if answer == Answer::Accepted {
                        after.accepted |= 1 << self.event_of(claimed);
                    }
                    let end = Step::StoreEnd {
                        claimed,
                        answer,
                        at: world.now,
                    };
                    after.servers[server] = if self.end_of(end, world.stored).is_some() {
                        end
                    } else {
                        self.check_dropped_end(index, world.now, claimed, world.stored);
                        Step::Claim
                    };
                    self.reach(index, after, true);
                }
            }
            step @ Step::StoreEnd { .. } => {
                let next = self.end_of(step, world.stored).unwrap();
                self.check_end(index, step, next);
                // Without an answer it tries again, and finds that it is done.
                self.write(index, world, server, next, true, |write| match write {
                    Write::Done | Write::DoneWithoutAnswer => Step::Claim,
                    Write::Late => step,
                });
            }
        }
    }

    /// Calls the target, unless the claim is for no attempt or was too slow.
    fn start(
        &mut self,
        index: u32,
        world: World,
        server: usize,
        found: Option<Stored>,
        claimed: Stored,
    ) {
        let mut after = world;
        after.servers[server] = Step::Claim;
        let State::Delivering { claimed_until, .. } = self.schedule(claimed).progress.state else {
            return self.reach(index, after, true);
        };
        let until = world.now + DELIVERY_TICKS;
        if at(until) > claimed_until {
            // The attempt should not count, since there was none.
            self.reach(index, after, true);
            if let Some(found) = found {
                let next = self.after(claimed, Change::PutBack { found }, world.now);
                self.write(index, world, server, next.unwrap(), true, |_| Step::Claim);
            }
            return;
        }
        after.servers[server] = Step::Wait { claimed, until };
        let event = 2 * self.event_of(claimed);
        after.attempts += 1 << event;
        let attempts = (after.attempts >> event & 0b11) as u32;
        self.check_attempt(index, &after, server, claimed, attempts);
        self.reach(index, after, true);
    }

    /// What a server that is about to store the end of its attempt makes of `stored`.
    /// `None` if that end no longer matters, or if this is not its next step.
    fn end_of(&mut self, step: Step, stored: Stored) -> Option<Stored> {
        let Step::StoreEnd {
            claimed,
            answer,
            at,
        } = step
        else {
            return None;
        };
        self.after(stored, Change::End { claimed, answer }, at)
    }

    fn has_progress_of(&self, stored: Stored, other: Stored) -> bool {
        self.schedule(stored).progress == self.schedule(other).progress
    }

    /// Writes `next` in every way that this can go. `then` says what the server does
    /// after that. `is_certain` is whether the server gets to this step for sure.
    fn write(
        &mut self,
        index: u32,
        world: World,
        server: usize,
        next: Stored,
        is_certain: bool,
        then: impl Fn(Write) -> Step,
    ) {
        for write in [Write::Done, Write::DoneWithoutAnswer, Write::Late] {
            let mut after = world;
            if write != Write::Late {
                after = self.store(index, world, Some(server), next);
            } else if world.late.is_none() {
                after.late = Some(next);
            } else {
                continue;
            }
            after.servers[server] = then(write);
            self.reach(index, after, is_certain && write == Write::Done);
        }
    }

    /// The world after the store has taken `next` from `writer`, or from the caller.
    fn store(&mut self, index: u32, world: World, writer: Option<usize>, next: Stored) -> World {
        self.check_write(index, &world, next);
        let mut after = World {
            stored: next,
            late: None,
            ..world
        };
        for (number, server) in after.servers.iter_mut().enumerate() {
            match *server {
                // Its claim was not stored, and never will be.
                Step::CheckClaim { next: claim, .. } if !self.has_progress_of(next, claim) => {
                    *server = Step::Claim;
                }
                Step::Start { claimed, .. } => {
                    *server = Step::Start {
                        found: None,
                        claimed,
                    };
                }
                Step::StoreEnd { claimed, .. } if self.end_of(*server, next).is_none() => {
                    if writer != Some(number) {
                        self.check_dropped_end(index, world.now, claimed, next);
                    }
                    *server = Step::Claim;
                }
                _ => {}
            }
        }
        after
    }

    /// Fails with every world on the way to the one at `index`.
    fn fail(&self, index: u32, problem: &str) -> ! {
        let mut path = vec![index];
        while let Some(last) = path.last().filter(|last| **last != 0) {
            path.push(self.origins[*last as usize]);
        }
        let mut before = None;
        for index in path.iter().rev() {
            let world = &self.worlds[*index as usize];
            println!("{} s: {:?}", i64::from(world.now) * TICK, world.servers);
            if before.replace(world.stored) != Some(world.stored) {
                let progress = &self.schedule(world.stored).progress;
                println!("    stored is {}: {progress:?}", world.stored);
            }
        }
        panic!("{problem}, in what follows the worlds above");
    }

    /// B-DEL-4. An update that allows fewer attempts counts from the next claim on.
    fn check_claim(&self, index: u32, found: Stored, next: Stored) {
        let progress = &self.schedule(next).progress;
        let is_claimed = matches!(progress.state, State::Delivering { .. });
        let allowed = self.schedule(found).request.retry.max_attempts();
        if is_claimed && progress.attempts > allowed {
            self.fail(index, "more attempts than the caller allowed");
        }
    }

    /// B-DEL-3, B-DEL-4, B-DEL-6 and B-REC-1.
    fn check_attempt(
        &self,
        index: u32,
        world: &World,
        server: usize,
        claimed: Stored,
        attempts: u32,
    ) {
        let schedule = self.schedule(claimed);
        if schedule.fire_at() > at(world.now) {
            self.fail(index, "an attempt before its time");
        }
        if attempts > schedule.progress.attempts {
            self.fail(index, "an attempt that was not counted");
        }
        let is_once = schedule.progress.run.is_none();
        let state = &self.schedule(world.stored).progress.state;
        if is_once && matches!(state, State::Canceled { .. }) {
            self.fail(index, "an attempt after its event was canceled");
        }
        let other = &world.servers[1 - server];
        let overlaps = matches!(other, Step::Wait { until, .. } if *until > world.now);
        if overlaps || world.abandoned_until > world.now {
            self.fail(index, "two attempts at the same time");
        }
    }

    /// B-DEL-2, B-REC-2 and B-REC-6, for a write that replaces what is stored by `next`.
    fn check_write(&self, index: u32, world: &World, next: Stored) {
        let (before, after) = (self.schedule(world.stored), self.schedule(next));
        if before.progress.finished_at().is_some() && before != after {
            self.fail(index, "a change after the end");
        }
        let was_accepted = |id: &EventId| {
            let event = self.events.iter().position(|event| event == id);
            event.is_some_and(|event| world.accepted & (1 << event) != 0)
        };
        let state = &after.progress.state;
        if matches!(state, State::Delivered { .. }) && !was_accepted(&after.event_id()) {
            self.fail(
                index,
                "an event counts as delivered that no target accepted",
            );
        }
        let last_run = |schedule: &Schedule| schedule.progress.run.as_ref()?.last.clone();
        if let Some(last) = last_run(after)
            && last_run(before).as_ref() != Some(&last)
            && last.error.is_none()
            && !was_accepted(&event_at(after, last.time))
        {
            self.fail(index, "a run counts as delivered that no target accepted");
        }
        // An update has times of its own, and ends a run for its caller. A server whose
        // claim took too long puts back an earlier run, which has not ended then.
        let goes_on = before.request == after.request && before.time() <= after.time();
        let is_canceled = matches!(state, State::Canceled { .. });
        if goes_on
            && !is_canceled
            && let Some(Err(_)) = before.end_of_run(&after.progress)
            && after.progress.failed_at().is_none()
        {
            self.fail(index, "a failure that is in no list");
        }
        if let (Timing::Recurring(recurrence), Some(run)) =
            (&after.request.timing, &after.progress.run)
            && matches!(state, State::Delivered { .. } | State::Failed { .. })
        {
            let next_run = run.time.plus(PERIOD);
            let is_too_old = at(world.now) > next_run.plus(after.request.retry.max_age());
            if recurrence.end.unwrap() >= next_run && !is_too_old {
                self.fail(index, "the series ends before its last run");
            }
        }
    }

    /// B-REC-4: `next` says how the attempt went.
    fn check_end(&self, index: u32, step: Step, next: Stored) {
        let Step::StoreEnd {
            claimed, answer, ..
        } = step
        else {
            return;
        };
        let after = &self.schedule(next).progress;
        let is_right = match &after.state {
            State::Delivered { .. } => answer == Answer::Accepted,
            State::Failed { .. } => answer != Answer::Accepted,
            _ if after.is_retry() => answer == Answer::Failed,
            _ => {
                let run = self.schedule(claimed).progress.run.as_ref().unwrap();
                let last = after.run.as_ref().unwrap().last.as_ref().unwrap();
                last.time == run.time && last.error.is_none() == (answer == Answer::Accepted)
            }
        };
        if !is_right {
            self.fail(index, "the outcome of an attempt is stored wrongly");
        }
    }

    /// B-REC-4: the end of an attempt may be dropped only if its claim has run out or
    /// nobody wants the event any more.
    fn check_dropped_end(&self, index: u32, now: u8, claimed: Stored, stored: Stored) {
        let claimed_until = self.schedule(claimed).progress.due_at().unwrap();
        let state = &self.schedule(stored).progress.state;
        if !matches!(state, State::Canceled { .. }) && at(now) < claimed_until {
            self.fail(index, "the outcome of an attempt is lost");
        }
    }

    /// B-DEL-1: whatever has happened, the schedule comes to its end if nothing goes
    /// wrong from then on, and nobody has to do anything for that.
    fn check_every_world_can_end(&self) {
        let has_ended = |world: &World| {
            let progress = &self.schedule(world.stored).progress;
            progress.finished_at().is_some()
        };
        let mut can_end: Vec<bool> = self.worlds.iter().map(has_ended).collect();
        let mut has_changed = true;
        while has_changed {
            has_changed = false;
            for (from, to) in self.faultless.iter().rev() {
                if can_end[*to as usize] && !can_end[*from as usize] {
                    can_end[*from as usize] = true;
                    has_changed = true;
                }
            }
        }
        if let Some(stuck) = can_end.iter().position(|can_end| !can_end) {
            self.fail(stuck as u32, "the schedule never ends");
        }
    }
}

/// `end` has to be late enough for every schedule to end, or the search fails.
fn check(schedule: Schedule, calls: &'static [Call], last_call: u8, end: u8) {
    let search = Search::run(schedule, calls, last_call, end);
    search.check_every_world_can_end();
}

#[test]
fn no_sequence_breaks_a_promise_about_a_one_time_event() {
    let calls = &[Call::Cancel, Call::FewerRetries, Call::NewTimes];
    check(once(), calls, 4, 10);
}

#[test]
fn no_sequence_breaks_a_promise_about_a_recurring_schedule() {
    check(recurring(), &[Call::Cancel, Call::FewerRetries], 4, 9);
}

#[test]
fn no_sequence_breaks_a_promise_when_the_times_change() {
    check(recurring(), &[Call::NewTimes], 2, 10);
}

/// Without retries, because there would be too many worlds.
#[test]
fn no_sequence_breaks_a_promise_when_the_times_change_twice() {
    let mut schedule = recurring();
    schedule.request.retry.max_retries = 0;
    check(schedule, &[Call::NewTimes, Call::NewTimesAgain], 1, 9);
}
