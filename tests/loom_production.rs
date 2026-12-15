//! Zero-drift exhaustive Loom DPOR verification directly on `actors-tokio`
//! concurrency primitives (`Receptionist`, `GroupRouter`, `EventBus`) together
//! with `actor-core`'s `SharedMailbox`.
//!
//! Core `ReplyTo`, `SharedMailbox`, `SharedHeirSlot`, `SharedSourceQueue`, and
//! `SharedKillSwitch` zero-drift Loom proofs also live in `actor-core`.
//!
//! Run with:
//! ```bash
//! RUSTFLAGS="--cfg loom" cargo test --all-features --test loom_production --release
//! ```

#![cfg(loom)]
#![forbid(unsafe_code)]

use actor_core::{
    ActorId, Listing, LocalId, MailboxConfig, MailboxItem, MailboxReceiver, NodeId, RouterError,
    RoutingStrategy, ServiceKey, ShardId, SubscriptionId, Topic, shared_mailbox,
};
use actors_tokio::{ActorRef, EventBus, Receptionist};

fn actor_id(local: u64) -> ActorId {
    ActorId::new(NodeId::LOCAL, ShardId::LOCAL, LocalId(local))
}

#[test]
fn loom_prod_receptionist_register_deregister_and_close_race() {
    loom::model(|| {
        let receptionist = Receptionist::new();
        let key: ServiceKey<u32> = ServiceKey::new("workers");
        let (tx, _rx) = shared_mailbox::<u32>(actor_id(10), MailboxConfig::bounded(4));
        let actor_ref = ActorRef::new(tx.clone());
        let id = actor_ref.id();

        let rec1 = receptionist.clone();
        let k1 = key.clone();
        let r1 = actor_ref.clone();
        let t_reg = loom::thread::spawn(move || rec1.register(&k1, r1));

        let rec2 = receptionist.clone();
        let k2 = key.clone();
        let t_dereg = loom::thread::spawn(move || rec2.deregister(&k2, id));

        let reg_res = t_reg.join().unwrap();
        let dereg_res = t_dereg.join().unwrap();
        assert!(reg_res.is_ok());

        let live = receptionist.find(&key).unwrap();
        if dereg_res {
            assert_eq!(live.len(), 0);
            assert_eq!(
                tx.watcher_count(),
                0,
                "REG-1: deregistered actor must not retain an orphan WatcherId"
            );
        } else {
            assert_eq!(live.len(), 1);
            assert_eq!(tx.watcher_count(), 1);
        }
    });
}

#[test]
fn loom_prod_receptionist_subscribe_unsubscribe_no_orphan_watcher() {
    loom::model(|| {
        let receptionist = Receptionist::new();
        let key: ServiceKey<u32> = ServiceKey::new("svc");
        let (sub_tx, _sub_rx) = shared_mailbox::<Listing<actors_tokio::Recipient<u32>>>(
            actor_id(11),
            MailboxConfig::bounded(4),
        );
        let sub_ref = ActorRef::new(sub_tx.clone());

        let rec1 = receptionist.clone();
        let k1 = key.clone();
        let t_sub = loom::thread::spawn(move || rec1.subscribe(&k1, sub_ref));

        let rec2 = receptionist.clone();
        let t_unsub = loom::thread::spawn(move || rec2.unsubscribe(SubscriptionId(1)));

        let sub_id = t_sub.join().unwrap().unwrap();
        assert_eq!(sub_id, SubscriptionId(1));
        let unsub_removed = t_unsub.join().unwrap();

        if unsub_removed {
            assert_eq!(
                sub_tx.watcher_count(),
                0,
                "REG-1: unsubscribed Receptionist listener must not retain an orphan WatcherId"
            );
        } else {
            assert_eq!(sub_tx.watcher_count(), 1);
            assert!(receptionist.unsubscribe(sub_id));
            assert_eq!(sub_tx.watcher_count(), 0);
        }
    });
}

#[test]
fn loom_prod_event_bus_subscribe_unsubscribe_publish_no_orphan_watcher() {
    loom::model(|| {
        let bus = EventBus::new();
        let topic: Topic<u32> = Topic::new("events");
        let (sub_tx, _sub_rx) = shared_mailbox::<u32>(actor_id(12), MailboxConfig::bounded(4));
        let sub_ref = ActorRef::new(sub_tx.clone());

        let b1 = bus.clone();
        let t1 = topic.clone();
        let t_sub = loom::thread::spawn(move || b1.subscribe(&t1, sub_ref));

        let b2 = bus.clone();
        let t2 = topic.clone();
        let t_unsub = loom::thread::spawn(move || {
            let removed = b2.unsubscribe(SubscriptionId(1));
            let _ = b2.publish(&t2, 99u32);
            removed
        });

        let sub_id = t_sub.join().unwrap().unwrap();
        assert_eq!(sub_id, SubscriptionId(1));
        let unsub_removed = t_unsub.join().unwrap();

        if unsub_removed {
            assert_eq!(
                sub_tx.watcher_count(),
                0,
                "REG-1: unsubscribed EventBus listener must not retain an orphan WatcherId"
            );
        } else {
            assert_eq!(sub_tx.watcher_count(), 1);
            assert!(bus.unsubscribe(sub_id));
            assert_eq!(sub_tx.watcher_count(), 0);
        }
    });
}

#[test]
fn loom_prod_group_router_concurrent_register_and_try_tell() {
    loom::model(|| {
        let receptionist = Receptionist::new();
        let key: ServiceKey<u32> = ServiceKey::new("routed");
        let router = receptionist
            .group_router(&key, RoutingStrategy::RoundRobin)
            .unwrap();

        let (tx, rx) = shared_mailbox::<u32>(actor_id(20), MailboxConfig::bounded(4));
        let actor_ref = ActorRef::new(tx);

        let rec_reg = receptionist.clone();
        let k_reg = key.clone();
        let t_reg = loom::thread::spawn(move || {
            rec_reg.register(&k_reg, actor_ref).unwrap();
        });

        let r_send = router.clone();
        let t_send = loom::thread::spawn(move || r_send.try_tell(42));

        t_reg.join().unwrap();
        let send_res = t_send.join().unwrap();

        match send_res {
            Ok(()) => assert!(matches!(rx.try_recv(), Some(MailboxItem::User(42)))),
            Err(RouterError::NoRoutees) => {
                assert!(rx.try_recv().is_none());
            }
            Err(other) => panic!("unexpected router error: {other:?}"),
        }
    });
}
