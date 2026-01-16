use std::thread;
use std::time::Duration;

use crossbeam_channel::unbounded;
use crossbeam_ring_channel::{Select, ring_bounded, select, select_biased};

// Integration-focused tests only (public API + crossbeam-channel interop).

#[test]
fn select_recv_ring() {
    let (tx, rx) = ring_bounded::<i32>(1);
    tx.send(5).unwrap();

    let mut sel = Select::new();
    let idx = sel.recv(&rx);
    let oper = sel.select();
    assert_eq!(oper.index(), idx);
    assert_eq!(oper.recv(&rx).unwrap(), 5);
}

#[test]
fn select_recv_crossbeam() {
    let (tx, rx) = unbounded::<i32>();
    tx.send(9).unwrap();

    let mut sel = Select::new();
    let idx = sel.recv(&rx);
    let oper = sel.select();
    assert_eq!(oper.index(), idx);
    assert_eq!(oper.recv(&rx).unwrap(), 9);
}

#[test]
fn select_send_crossbeam() {
    let (tx, rx) = unbounded::<i32>();

    let mut sel = Select::new();
    let idx = sel.send(&tx);
    let oper = sel.select();
    assert_eq!(oper.index(), idx);
    assert!(oper.send(&tx, 11).is_ok());
    assert_eq!(rx.recv().unwrap(), 11);
}

#[test]
fn select_remove_ignores_removed() {
    let (s1, r1) = unbounded::<i32>();
    let (s2, r2) = unbounded::<i32>();

    let mut sel = Select::new();
    let idx1 = sel.recv(&r1);
    let idx2 = sel.recv(&r2);
    sel.remove(idx2);

    s2.send(2).unwrap();
    s1.send(1).unwrap();

    let oper = sel.select();
    assert_eq!(oper.index(), idx1);
    assert_eq!(oper.recv(&r1).unwrap(), 1);
}

#[test]
fn select_try_select_errors_when_not_ready() {
    let (_tx, rx) = ring_bounded::<i32>(1);
    let mut sel = Select::new();
    let _ = sel.recv(&rx);
    assert!(sel.try_select().is_err());
}

#[test]
fn select_macro_recv_ring() {
    let (tx, rx) = ring_bounded::<i32>(1);
    tx.send(3).unwrap();

    select! {
        recv(rx) -> msg => {
            assert_eq!(msg.unwrap(), 3);
        },
    }
}

#[test]
fn select_macro_default_executes_when_idle() {
    let (_tx, rx) = ring_bounded::<i32>(1);
    let hit = select! {
        recv(rx) -> _msg => {
            false
        },
        default => {
            true
        },
    };

    assert!(hit);
}

#[test]
fn select_timeout_times_out() {
    let (_tx, rx) = ring_bounded::<i32>(1);
    let mut sel = Select::new();
    let _ = sel.recv(&rx);
    assert!(sel.select_timeout(Duration::from_millis(20)).is_err());
}

#[test]
fn select_deadline_times_out() {
    let (_tx, rx) = ring_bounded::<i32>(1);
    let mut sel = Select::new();
    let _ = sel.recv(&rx);
    let deadline = std::time::Instant::now() + Duration::from_millis(20);
    assert!(sel.select_deadline(deadline).is_err());
}

#[test]
fn select_macro_send_crossbeam() {
    let (tx, rx) = unbounded::<i32>();

    select! {
        send(tx, 4) -> res => {
            assert!(res.is_ok());
        },
    }

    assert_eq!(rx.recv().unwrap(), 4);
}

#[test]
fn select_biased_prefers_first_ready() {
    let (s1, r1) = unbounded::<i32>();
    let (s2, r2) = unbounded::<i32>();

    s1.send(10).unwrap();
    s2.send(20).unwrap();

    let chosen = select_biased! {
        recv(r1) -> msg => {
            msg.unwrap()
        },
        recv(r2) -> msg => {
            msg.unwrap()
        },
    };

    assert_eq!(chosen, 10);
}

#[test]
fn recv_blocks_until_message() {
    let (tx, rx) = ring_bounded::<i32>(1);

    let handle = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        tx.send(8).unwrap();
    });

    assert_eq!(rx.recv().unwrap(), 8);
    handle.join().unwrap();
}
