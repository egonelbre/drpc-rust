//! Seeded pool lifecycles and transport cleanup.

#[path = "support/lifecycle.rs"]
mod lifecycle;

#[tokio::test(start_paused = true)]
async fn seeded_pool_lifecycles_release_every_transport() {
    for seed in 1..=128u64 {
        let mut state = seed;
        let mut events = [0; 64];
        for event in &mut events {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *event = state as u8;
        }
        lifecycle::exercise(&events).await;
    }
}
