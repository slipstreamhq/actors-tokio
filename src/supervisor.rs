//! Tokio extensions for [`SupervisorBuilder`] and [`SupervisorHandle`] enabling
//! cross-shard `ActorRef<M>` supervised children alongside zero-atomic `LocalRef<M>` children.

use core::future::Future;

use actor_core::{
    Actor, ActorConfig, ChildRestart, DynamicChildError, SendDeadLetterHook, SharedSupervisorExt,
    SharedSupervisorHandleExt, SupervisorBuilder, SupervisorHandle,
};

use crate::{actor_ref::ActorRef, runtime::TokioAmbient};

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
        SharedSupervisorExt::<TokioAmbient>::child_shared(self, name, restart, config, factory)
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
        SharedSupervisorExt::<TokioAmbient>::child_shared_with_dead_letters(
            self,
            name,
            restart,
            config,
            dead_letter,
            factory,
        )
    }
}

/// Extension trait adding cross-shard dynamic child spawning (`ActorRef<A::Msg>`) onto
/// [`SupervisorHandle`].
pub trait TokioSupervisorHandleExt {
    /// Dynamically starts a cross-shard child actor (`ActorRef<A::Msg>`) on a running supervisor.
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
        SharedSupervisorHandleExt::<TokioAmbient>::start_child_shared(
            self, name, restart, config, factory,
        )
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
        SharedSupervisorHandleExt::<TokioAmbient>::start_child_shared_with_dead_letters(
            self,
            name,
            restart,
            config,
            dead_letter,
            factory,
        )
        .await
    }
}
