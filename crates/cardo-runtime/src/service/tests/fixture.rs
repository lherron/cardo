use super::*;
use std::collections::BTreeMap;

pub(super) trait FixtureAdapter: Send + 'static {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(success_report(json!(null)))
    }

    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(success_report(command.arguments))
    }

    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(success_report(completion.result.unwrap_or(json!(null))))
    }

    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }

    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}

fn success_report(value: Value) -> AdapterDispatchReport {
    AdapterDispatchReport {
        disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
        changes: vec![],
        shutdown_persistence: None,
    }
}

impl<T: FixtureAdapter> DispatchAdapter for T {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        FixtureAdapter::apply_shutdown_policy(self, id, policy)
    }

    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        FixtureAdapter::dispatch(self, id, command)
    }

    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        FixtureAdapter::dispatch(self, id, command)
    }

    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        FixtureAdapter::complete_work(self, completion)
    }

    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }

    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        FixtureAdapter::poll_changes(self)
    }

    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }

    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        FixtureAdapter::shutdown(self)
    }
}
