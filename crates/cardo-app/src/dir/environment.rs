//! Interpreter selection, load prerequisites and handler process launch.

use super::*;

impl Dirs {
    /// Select the directory's environment without changing it. Reloads use
    /// this same hook before replacing their serving generation.
    pub(crate) fn interpreter(&self, dir: &Path) -> Result<Pin, Refused> {
        let pin = self.base_interpreter().map_err(|e| {
            Refused::one(
                dir,
                "",
                "interpreter_unavailable",
                e,
                "install cardo Python".into(),
            )
        })?;
        let name = crate::environment::name(dir).map_err(|v| Refused::new(dir, vec![v]))?;
        let records = if self.own_app(dir).is_some() && dir.join("requirements.txt").exists() {
            Some(match &self.own_requirements {
                Some(path) => path.clone(),
                None => interpreter::installed_lib(&crate::process::program())
                    .map_err(|e| {
                        Refused::one(
                            dir,
                            "requirements.txt",
                            "environment_unavailable",
                            e.to_string(),
                            "reinstall the kernel".into(),
                        )
                    })?
                    .join("own-requirements"),
            })
        } else {
            None
        };
        crate::environment::select(&self.root, &name, dir, pin, records.as_deref())
            .map_err(|v| Refused::new(dir, vec![v]))
    }

    pub(super) fn check_interpreter(&self, dir: &Path, checked: &Checked) -> Result<(), Refused> {
        let invalid = |message: String| {
            Refused::one(
                dir,
                "python",
                "interpreter_unavailable",
                message,
                "install the configured CPython at the required version".into(),
            )
        };
        let version = |value: &str| {
            let mut parts = value.split('.');
            Some((
                parts.next()?.parse::<u32>().ok()?,
                parts.next()?.parse::<u32>().ok()?,
            ))
        };
        let minimum = checked.manifest["python"]["minimum"]
            .as_str()
            .and_then(version)
            .unwrap_or((3, 11))
            .max((3, 11));
        let live = self.interpreter(dir)?.probe().map_err(|e| {
            if e.code == "containment_unavailable" {
                Refused::one(
                    dir,
                    "python",
                    &e.code,
                    e.message,
                    "allow nested jobs for the kernel".into(),
                )
            } else {
                invalid(e.to_string())
            }
        })?;
        if live["implementation"] != "CPython"
            || live["live_version"]
                .as_str()
                .and_then(version)
                .is_none_or(|v| v < minimum)
        {
            return Err(invalid(format!(
                "requires CPython {}.{} or newer",
                minimum.0, minimum.1
            )));
        }
        Ok(())
    }

    pub(super) fn check_gate(&self, dir: &Path, checked: &Checked) -> Result<(), Refused> {
        let Some(gate) = &self.options.gate else {
            return Ok(());
        };
        let candidate = crate::parts::Candidate {
            name: checked.name.clone(),
            path: dir.to_owned(),
            manifest: checked.manifest.clone(),
            derived: crate::derived::directory_contributes(dir),
        };
        match gate(&candidate) {
            crate::parts::Gate::Start => Ok(()),
            crate::parts::Gate::Wait => Err(Refused::one(
                dir,
                "",
                "waiting",
                "held by the module gate".into(),
                "".into(),
            )),
            crate::parts::Gate::Refuse(message) => Err(Refused::one(
                dir,
                "",
                "invalid_input",
                message,
                "check the kernel's module policy".into(),
            )),
        }
    }

    fn base_interpreter(&self) -> Result<Pin, String> {
        let mut pin = lock(&self.pin);
        if let Some(pin) = &*pin {
            return Ok(pin.clone());
        }
        let resolved = match &self.python {
            Python::Pin(pin) => pin.clone(),
            Python::Installed(product) => {
                if let (Ok(executable), Some(package)) = (
                    std::env::var("CARDO_PYTHON"),
                    std::env::var_os("CARDO_PYTHON_PACKAGE"),
                ) {
                    Pin::from_parts(executable, PathBuf::from(package))
                } else {
                    let lib = interpreter::installed_lib(product).map_err(|e| e.to_string())?;
                    interpreter::resolve(&lib, "CARDO_PYTHON").map_err(|e| e.to_string())?
                }
            }
        };
        *pin = Some(resolved.clone());
        Ok(resolved)
    }

    /// Starts a handler process for `dir` and loads its handlers into it,
    /// without enabling anything: the load below enables what it declares,
    /// and a reload (T-13566) can enable a fresh one beside the old.
    pub(super) fn start_process(
        &self,
        name: &str,
        dir: &Path,
        graphs: &[Value],
        checked: &Checked,
    ) -> Result<(Arc<HandlerProcess>, process::Loaded), Refused> {
        let pin = self.interpreter(dir)?;
        HandlerProcess::start(Launch {
            worker: pin.worker("cardo.handlers", &[]),
            credentials: self.credentials.clone(),
            identity: checked.module_identity(),
            name: name.into(),
            app: self.own_app(dir).map(str::to_owned),
            graphs: graphs
                .iter()
                .filter_map(|g| g["graph"].as_str().map(str::to_owned))
                .collect(),
            rules: dir.join("rules.py").is_file(),
            dir: dir.into(),
            socket: self.socket.clone(),
            ledgers: self.ledgers.config(name),
            calls: self.calls.clone(),
            limit: long_calls(dir),
            definitions: checked.definitions(),
            reserved: json!(self.options.reserved),
            sources: process::sources(dir).map_err(|failure| {
                Refused::from_failure(
                    dir,
                    failure,
                    "operations",
                    "make the handler files readable",
                )
            })?,
        })
        .map_err(|failure| {
            Refused::from_failure(dir, failure, "operations", "check the module's interpreter")
        })
    }
}
