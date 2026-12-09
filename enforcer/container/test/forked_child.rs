// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::{mpsc, Mutex, Once};

static ABANDONED_LOCK: Mutex<()> = Mutex::new(());
static HOLD_LOCK_ONCE: Once = Once::new();

thread_local! {
    static THREAD_LOCAL_EXIT_DEADLOCK_TRIGGER: ForkedChildExitDeadlockTrigger =
        ForkedChildExitDeadlockTrigger { creator_pid: std::process::id() };
}

/// Arms the calling thread so forked children deadlock if they run thread-local destructors on
/// exit, by locking a mutex held by a background parent thread that `fork` does not copy.
pub fn install_exit_deadlock_trigger() {
    HOLD_LOCK_ONCE.call_once(|| {
        let (locked_notification_sender, locked_notification_receiver) = mpsc::sync_channel(0);
        std::thread::spawn(move || {
            let _guard = ABANDONED_LOCK.lock().unwrap();
            locked_notification_sender.send(()).unwrap();
            loop {
                std::thread::park();
            }
        });
        locked_notification_receiver.recv().unwrap();
    });
    THREAD_LOCAL_EXIT_DEADLOCK_TRIGGER.with(|_| ());
}

/// Thread-local handle whose `Drop` locks `ABANDONED_LOCK` only in forked children
/// (`std::process::id() != self.creator_pid`), leaving exit in the parent process a no-op.
struct ForkedChildExitDeadlockTrigger {
    creator_pid: u32,
}

impl Drop for ForkedChildExitDeadlockTrigger {
    fn drop(&mut self) {
        if std::process::id() != self.creator_pid {
            let _guard = ABANDONED_LOCK.lock();
        }
    }
}
