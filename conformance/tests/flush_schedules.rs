//! Deterministic flush schedules with injected transport faults.

#[path = "support/flush.rs"]
mod flush;

#[tokio::test(start_paused = true)]
async fn deterministic_flush_fault_schedules() {
    for policy in [
        0, 8, 16, 24, 32, 40, 48, 56, 64, 72, 80, 88, 96, 104, 112, 120,
    ] {
        for terminal in [6, 7, 8, 9] {
            for resolution in [4, 5, 10, 11, 12, 13] {
                flush::exercise(&[policy, terminal, resolution]).await;
                flush::exercise(&[policy, 0, terminal, 1, 3, resolution, 2]).await;
            }
        }
    }
}
