//! One operation binding mechanism for core and product-owned service adapters.

use std::collections::BTreeMap;

/// A declaration's name and provider travel with its handler. The receiver,
/// context, result and refusal are chosen by the composing adapter.
pub struct OperationBinding<Receiver, Context, Result, Refusal, Declaration = ()> {
    pub name: String,
    pub provider: String,
    pub declaration: Declaration,
    pub handler: Box<
        dyn Fn(&mut Receiver, &Context, serde_json::Value) -> std::result::Result<Result, Refusal>
            + Send,
    >,
}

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

    pub fn get(
        &self,
        name: &str,
    ) -> Option<&OperationBinding<Receiver, Context, Result, Refusal, Declaration>> {
        self.entries.get(name)
    }

    pub fn iter(
        &self,
    ) -> impl Iterator<Item = &OperationBinding<Receiver, Context, Result, Refusal, Declaration>>
    {
        self.order.iter().map(|name| &self.entries[name])
    }
}
