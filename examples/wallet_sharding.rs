//! Multi-shard entity sharding example on Tokio `LocalSet` threads.
//!
//! Run with:
//! ```bash
//! cargo run --example wallet_sharding
//! ```

use std::{convert::Infallible, time::Duration};

use actors_tokio::prelude::*;

enum WalletMsg {
    Credit { amount: i64, reply: ReplyTo<i64> },
    GetBalance { reply: ReplyTo<i64> },
}

struct WalletActor {
    balance: i64,
}

impl Actor for WalletActor {
    type Msg = WalletMsg;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: WalletMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match msg {
            WalletMsg::Credit { amount, reply } => {
                self.balance += amount;
                let _ = reply.send(self.balance);
            }
            WalletMsg::GetBalance { reply } => {
                let _ = reply.send(self.balance);
            }
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    let system = ShardedSystem::builder(4)
        .name("wallet-shard")
        .start()
        .expect("start sharded system");

    let wallets = system
        .start_region(
            EntityConfig::default()
                .with_mailbox(MailboxConfig::bounded(64))
                .with_idle_passivation(Some(Duration::from_secs(60))),
            |_user_id: &u64| WalletActor { balance: 0 },
        )
        .await
        .expect("start wallet region");

    for user_id in 0u64..16 {
        let bal = wallets
            .ask(user_id, |reply| WalletMsg::Credit { amount: 100, reply })
            .await
            .expect("credit wallet");
        assert_eq!(bal, 100);
    }

    let final_bal = wallets
        .ask(42u64, |reply| WalletMsg::Credit { amount: 250, reply })
        .await
        .expect("credit user 42");
    assert_eq!(final_bal, 250);

    let queried = wallets
        .ask(42u64, |reply| WalletMsg::GetBalance { reply })
        .await
        .expect("query user 42");
    assert_eq!(queried, 250);

    let snapshot = system
        .observer_snapshot(8)
        .await
        .expect("capture observer snapshot");
    println!(
        "wallet_sharding completed across {} shards ({} active actors)",
        snapshot.shards.len(),
        snapshot.total_active_actors
    );

    system.shutdown().await;
}
