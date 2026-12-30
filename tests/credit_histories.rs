//! Bounded refinement test against the real synchronized credits implementation.
//! Two clients, two slots, unequal byte charges, all eight actions at each depth.
use atto_messaging::{
    credits::{Credits, Grant, Grants, Permit},
    Error,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Empty,
    Offered,
    Submitted,
    Revoked,
}

#[test]
fn every_five_step_credit_history_matches_the_reference() {
    use Phase::*;
    const DEPTH: u32 = 5;
    const BYTES: [usize; 2] = [3, 5];
    let mut transitions = 0;
    let start = Instant::now();
    for history in 0..8usize.pow(DEPTH) {
        let mut code = history;
        let credits = Credits::new(2, 8);
        let grants = Grants::default();
        let mut term = 1;
        credits.publish(Some(term));
        let mut now = start;
        let mut phase = [Empty; 2];
        let mut handles: [Option<Arc<Grant>>; 2] = [None, None];
        let mut inflight: [Option<Permit>; 2] = [None, None];
        for step in 0..DEPTH {
            let action = code % 8;
            code /= 8;
            let i = action % 2;
            match action {
                0 | 1 if phase[i] == Empty => {
                    let permit = credits.acquire(term, BYTES[i], None).unwrap();
                    handles[i] = Some(grants.hold(term, now + Duration::from_secs(1), permit));
                    phase[i] = Offered;
                }
                2 | 3 => {
                    if let Some(g) = &handles[i] {
                        let claim = g.claim(now);
                        assert_eq!(claim.is_some(), phase[i] == Offered, "{history}/{step}");
                        if claim.is_some() {
                            inflight[i] = claim;
                            phase[i] = Submitted;
                        }
                    }
                }
                4 | 5 => {
                    // Disconnect before submission or settle after submission.
                    handles[i] = None;
                    inflight[i] = None;
                    phase[i] = Empty;
                }
                6 | 7 => {
                    if action == 6 {
                        now += Duration::from_secs(1);
                    } else {
                        term += 1;
                        credits.publish(Some(term));
                        assert!(matches!(credits.acquire(term - 1, 1, None), Err(Error::Stale)));
                    }
                    grants.reap(Some(term), now);
                    for p in &mut phase {
                        if *p == Offered {
                            *p = Revoked;
                        }
                    }
                }
                _ => {}
            }
            let mut free = 8;
            let mut slots = 2;
            for j in 0..2 {
                if matches!(phase[j], Offered | Submitted) {
                    free -= BYTES[j];
                    slots -= 1;
                }
            }
            // Probes are immediately released, leaving the next transition unchanged.
            assert!(matches!(credits.acquire(term, free + 1, None), Err(Error::Full)),
                "excess bytes accepted {history}/{step}");
            if free > 0 {
                assert!(credits.acquire(term, free, None).is_ok(), "leak {history}/{step}");
            }
            let probes: Vec<_> = (0..slots).map(|_| credits.acquire(term, 1, None).unwrap()).collect();
            assert!(matches!(credits.acquire(term, 1, None), Err(Error::Full)),
                "excess slots {history}/{step}");
            drop(probes);
            transitions += 1;
        }
    }
    assert_eq!(transitions, 163840);
    println!("32768 credit histories, {transitions} checked transitions");
}
