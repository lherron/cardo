//! The main-thread service has one body, and its threads end with it.

use cardo_app::{App, Context};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

fn wait_for_stop(ctx: &Context) {
    while !ctx.stopping().wait(Duration::from_secs(1)) {}
}

#[test]
fn a_thread_the_main_thread_service_spawned_is_joined() {
    let finished = Arc::new(AtomicBool::new(false));
    let done = finished.clone();
    let app = App::new("main-joins").main_thread(move |ctx| {
        let thread = ctx.clone();
        ctx.spawn("saver", move || {
            wait_for_stop(&thread);
            // The last of its work, after the service's body has returned.
            std::thread::sleep(Duration::from_millis(300));
            done.store(true, Ordering::SeqCst);
            Ok(())
        })
        .expect("spawn");
        wait_for_stop(&ctx);
        Ok(())
    });
    let kernel = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    let exit = kernel.stop();
    assert!(
        finished.load(Ordering::SeqCst),
        "the kernel stopped before the service's thread ended"
    );
    assert_eq!(exit.0, 0);
}

#[test]
fn a_second_main_thread_service_refuses_the_start() {
    let app = App::new("main-twice")
        .main_thread(|ctx| {
            wait_for_stop(&ctx);
            Ok(())
        })
        .main_thread(|ctx| {
            wait_for_stop(&ctx);
            Ok(())
        });
    match cardo_app::test::start(app) {
        Ok(kernel) => {
            kernel.stop();
            panic!("a second main-thread service replaced the first");
        }
        Err(refused) => {
            let failure = refused.record().and_then(|record| record.failure).unwrap();
            assert_eq!(failure.code, "main_thread_conflict");
        }
    }
}
