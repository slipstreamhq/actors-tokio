//! Tokio extensions for [`SupervisorBuilder`] and [`SupervisorHandle`] enabling
//! cross-shard [`ActorRef<M>`] supervised children alongside zero-atomic [`actor_core::LocalRef<M>`] children.

use core::future::Future;
use std::rc::Rc;

use actor_core::{
    Actor, ActorConfig, ChildRestart, DynamicChildError, DynamicChildSpec, SendDeadLetterHook,
    SignalSender, SupervisorBuilder, SupervisorHandle, shared_mailbox_with_dead_letters,
};

use crate::actor_ref::ActorRef;

/// Extension trait adding cross-shard supervised children onto [`SupervisorBuilder`].
pub trait TokioSupervisorExt {
    /// Registers a cross-shard child actor (`ActorRef<A::Msg>`) in startup order.
    fn child_shared<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;

    /// Registers a cross-shard child actor with an explicit dead-letter hook.
    fn child_shared_with_dead_letters<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;
}

impl TokioSupervisorExt for SupervisorBuilder {
    fn child_shared<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.child_shared_with_dead_letters(name, restart, config, None, factory)
    }

    fn child_shared_with_dead_letters<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> ActorRef<A::Msg>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.id_gen().next_id();
        let (tx, rx) =
            shared_mailbox_with_dead_letters::<A::Msg>(actor_id, config.mailbox, dead_letter);
        let addr = ActorRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        self.register_child_with_mailbox(
            name, actor_id, restart, config, rx, signal_tx, None, factory,
        );
        addr
    }
}

/// Extension trait adding cross-shard dynamic child spawning (`ActorRef<A::Msg>`) onto
/// [`SupervisorHandle`].
pub trait TokioSupervisorHandleExt {
    /// Dynamically starts a cross-shard child actor (`ActorRef<A::Msg>`) on a running
    /// supervisor, returning its persistent [`ActorRef`] once `on_start` succeeds.
    fn start_child_shared<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> impl Future<Output = Result<ActorRef<A::Msg>, DynamicChildError>>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;

    /// Dynamically starts a cross-shard child actor with an explicit dead-letter hook.
    fn start_child_shared_with_dead_letters<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> impl Future<Output = Result<ActorRef<A::Msg>, DynamicChildError>>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;
}

impl TokioSupervisorHandleExt for SupervisorHandle {
    async fn start_child_shared<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> Result<ActorRef<A::Msg>, DynamicChildError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.start_child_shared_with_dead_letters(name, restart, config, None, factory)
            .await
    }

    async fn start_child_shared_with_dead_letters<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> Result<ActorRef<A::Msg>, DynamicChildError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.id_gen().next_id();
        let (tx, rx) =
            shared_mailbox_with_dead_letters::<A::Msg>(actor_id, config.mailbox, dead_letter);
        let addr = ActorRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        let spec = DynamicChildSpec::with_mailbox(
            name, actor_id, restart, config, rx, signal_tx, None, factory,
        );
        self.start_custom_child(spec).await?;
        Ok(addr)
    }
}
