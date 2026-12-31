//! Runs the service inside a web page, so that people can see how it works without
//! starting anything.
//!
//! `scripts/build-try-it-page.sh` compiles this to WebAssembly and puts it into one
//! HTML file together with `page/`. The servers in the page are the ones from
//! `cron-service`. The clock, the store, the targets and the network are simulated.
//!
//! The page and this crate exchange JSON. The page writes a [`world::Command`] to
//! the memory at [`input`] and calls [`run`]. It then finds a [`world::View`], or
//! an error, at [`output`].

pub mod contents;
pub mod happenings;
pub mod store;
pub mod targets;
pub mod world;

use std::cell::RefCell;

use serde::Serialize;

use world::{Command, Error, View, World};

/// What the page and this crate share. A page has only one thread.
#[derive(Default)]
struct Shared {
    input: Vec<u8>,
    output: Vec<u8>,
    world: Option<World>,
}

thread_local! {
    static SHARED: RefCell<Shared> = RefCell::default();
}

/// What the page reads after each command.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    View(View),
    Error(String),
}

/// Makes room for a command of this length, and returns where to write it.
#[expect(unsafe_code, reason = "the page calls this by its name")]
#[unsafe(no_mangle)]
pub extern "C" fn input(length: usize) -> *mut u8 {
    SHARED.with_borrow_mut(|shared| {
        shared.input = vec![0; length];
        shared.input.as_mut_ptr()
    })
}

/// Runs the command that the page has written, and returns the length of the answer.
#[expect(unsafe_code, reason = "the page calls this by its name")]
#[unsafe(no_mangle)]
pub extern "C" fn run() -> usize {
    SHARED.with_borrow_mut(|shared| {
        let answer = match shared.run() {
            Ok(view) => Answer::View(view),
            Err(error) => Answer::Error(error.to_string()),
        };
        // Everything in an answer can be written as JSON.
        shared.output = serde_json::to_vec(&answer).unwrap_or_default();
        shared.output.len()
    })
}

/// Where the answer to the last command is.
#[expect(unsafe_code, reason = "the page calls this by its name")]
#[unsafe(no_mangle)]
pub extern "C" fn output() -> *const u8 {
    SHARED.with_borrow(|shared| shared.output.as_ptr())
}

impl Shared {
    fn run(&mut self) -> Result<View, Error> {
        let command: Command = serde_json::from_slice(&self.input)?;
        let world = match &mut self.world {
            Some(world) => world,
            none => none.insert(World::new(0, 0)?),
        };
        world.run(command)?;
        world.view()
    }
}
