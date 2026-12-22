//! Binding operation names to Rust handlers, for the core adapter and for a
//! product's own service adapter.

use std::collections::BTreeMap;

/// A declaration's name and provider travel with its handler. The receiver,
/// context, result and refusal are chosen by the composing adapter.
pub struct OperationBinding<Receiver, Context, Result, Refusal, Declaration = ()> {
    /// The operation's full name.
    pub name: String,
    /// The provider that implements it.
    pub provider: String,
    /// Whatever the composing adapter keeps beside the handler; `()` when
    /// nothing.
    pub declaration: Declaration,
    /// Runs one call with the receiver, the context and the JSON arguments.
    pub handler: Box<
        dyn Fn(&mut Receiver, &Context, serde_json::Value) -> std::result::Result<Result, Refusal>
            + Send,
    >,
}

/// The operation name that was already bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateOperation(pub String);

/// The same keyed declarations answer dispatch and discovery.
pub struct OperationBindings<Receiver, Context, Result, Refusal, Declaration = ()> {
    entries: BTreeMap<String, OperationBinding<Receiver, Context, Result, Refusal, Declaration>>,
    order: Vec<String>,
}

impl<Receiver, Context, Result, Refusal, Declaration> Default
    for OperationBindings<Receiver, Context, Result, Refusal, Declaration>
{
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            order: Vec::new(),
        }
    }
}

impl<Receiver, Context, Result, Refusal, Declaration>
    OperationBindings<Receiver, Context, Result, Refusal, Declaration>
{
    /// Adds a binding. Refuses a name that is already bound and keeps the
    /// first.
    pub fn bind(
        &mut self,
        binding: OperationBinding<Receiver, Context, Result, Refusal, Declaration>,
    ) -> std::result::Result<(), DuplicateOperation> {
        if self.entries.contains_key(&binding.name) {
            return Err(DuplicateOperation(binding.name));
        }
        self.order.push(binding.name.clone());
        self.entries.insert(binding.name.clone(), binding);
        Ok(())
    }

    /// The binding for the operation `name`.
    pub fn get(
        &self,
        name: &str,
    ) -> Option<&OperationBinding<Receiver, Context, Result, Refusal, Declaration>> {
        self.entries.get(name)
    }

    /// Every binding, in the order they were bound.
    pub fn iter(
        &self,
    ) -> impl Iterator<Item = &OperationBinding<Receiver, Context, Result, Refusal, Declaration>>
    {
        self.order.iter().map(|name| &self.entries[name])
    }
}

/// What a product's Rust handler is given in place of the graph
/// (`docs/cardo-lattice-v1.md` §9.2): read access and new ids, and no way to
/// stage or commit. A handler changes the graph only through the edits it
/// returns, so a refusal or a panic before it returns leaves the committed
/// graph as it was.
pub struct GraphView<'a, D: cardo_core::Rules> {
    /// The owner's derived-work jobs.
    pub jobs: crate::derived::Jobs,
    graph: &'a mut cardo_core::Graph<D>,
    store: Option<&'a cardo_store::Store>,
}

impl<D: cardo_core::Rules> GraphView<'_, D> {
    /// The kernel's managed store, or `None` when it was composed without one.
    /// Writes through it are not part of the graph's commit.
    pub fn store(&self) -> Option<&cardo_store::Store> {
        self.store
    }

    /// The committed graph, for reads. Every `&self` method on `Graph` is
    /// pure: a `Stage` made from it cannot be committed without `&mut`.
    pub fn graph(&self) -> &cardo_core::Graph<D> {
        self.graph
    }

    /// The committed graph's protocol 3 fence, ready to echo as `target.fence`.
    pub fn fence_value(&self) -> serde_json::Value {
        let fence = self.graph.fence();
        serde_json::json!({"kind": "whole_graph", "graph": fence.graph_id,
            "session": fence.session, "revision": fence.revision})
    }

    /// Ids unique in the graph and never issued in this session. An id
    /// taken by a call that then refuses or panics is never issued again;
    /// it is a gap.
    pub fn provision(&mut self, count: usize, prefix: Option<&str>) -> Vec<String> {
        self.graph.provision(count, prefix)
    }
}

type ViewHandler<D> = Box<
    dyn Fn(
            &mut GraphView<'_, D>,
            &cardo_core::Context,
            serde_json::Value,
        ) -> Result<
            crate::core_adapter::OperationResult<<D as cardo_core::Rules>::Edit>,
            cardo_core::Refusal,
        > + Send,
>;

/// A product's graph-bound Rust handler: it reads through a [`GraphView`]
/// and returns edits for the runtime to stage and commit.
pub struct GraphHandler<D: cardo_core::Rules> {
    /// The operation's full name.
    pub name: String,
    /// The provider that implements it.
    pub provider: String,
    /// The function that runs one call.
    pub handler: ViewHandler<D>,
}

impl<D: cardo_core::Rules + 'static> GraphHandler<D> {
    /// Names a handler and the provider it belongs to.
    pub fn new(
        name: &str,
        provider: &str,
        handler: impl Fn(
            &mut GraphView<'_, D>,
            &cardo_core::Context,
            serde_json::Value,
        )
            -> Result<crate::core_adapter::OperationResult<D::Edit>, cardo_core::Refusal>
        + Send
        + 'static,
    ) -> Self {
        GraphHandler {
            name: name.into(),
            provider: provider.into(),
            handler: Box::new(handler),
        }
    }

    /// Binds the handler with no managed store and no derived work.
    pub fn into_binding(
        self,
    ) -> OperationBinding<
        cardo_core::Graph<D>,
        cardo_core::Context,
        crate::core_adapter::OperationResult<D::Edit>,
        cardo_core::Refusal,
    > {
        self.into_binding_with_context(None, crate::derived::Jobs::default())
    }
    /// Binds the handler with a managed store and no derived work.
    pub fn into_binding_with_store(
        self,
        store: Option<cardo_store::Store>,
    ) -> OperationBinding<
        cardo_core::Graph<D>,
        cardo_core::Context,
        crate::core_adapter::OperationResult<D::Edit>,
        cardo_core::Refusal,
    > {
        self.into_binding_with_context(store, crate::derived::Jobs::default())
    }
    /// Binds the handler with derived work and no managed store.
    pub fn into_binding_with_jobs(
        self,
        jobs: crate::derived::Jobs,
    ) -> OperationBinding<
        cardo_core::Graph<D>,
        cardo_core::Context,
        crate::core_adapter::OperationResult<D::Edit>,
        cardo_core::Refusal,
    > {
        self.into_binding_with_context(None, jobs)
    }
    /// Binds the handler with a managed store and derived work. Each call gets
    /// its own store handle, which records whether that call wrote.
    pub fn into_binding_with_context(
        self,
        store: Option<cardo_store::Store>,
        jobs: crate::derived::Jobs,
    ) -> OperationBinding<
        cardo_core::Graph<D>,
        cardo_core::Context,
        crate::core_adapter::OperationResult<D::Edit>,
        cardo_core::Refusal,
    > {
        let handler = self.handler;
        OperationBinding {
            name: self.name,
            provider: self.provider,
            declaration: (),
            handler: Box::new(move |graph, context, arguments| {
                let call_store = store.as_ref().map(cardo_store::Store::for_call);
                handler(
                    &mut GraphView {
                        graph,
                        store: call_store.as_ref(),
                        jobs: jobs.clone(),
                    },
                    context,
                    arguments,
                )
            }),
        }
    }
}
