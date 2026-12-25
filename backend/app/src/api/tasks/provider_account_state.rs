use crate::{
    api::{
        internal_csv::csv_patch_batch_update_account_states,
        model::AppState,
        source_yml_patch::{apply_runtime_source_patches, execute_source_yml_patches_locked, SourcesYmlPatch},
    },
    config_loader::auto_write_allowed,
    model::{ConfigInput, ConfigInputFlags, SourcesConfig},
    repository::{get_csv_file_path, BatchAccountStateUpdate},
};
use shared::{
    error::TuliproxError,
    model::{EventMessage, InputType, ProviderAccountEvent, ProviderAccountState},
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tuliprox_core::model::ProviderAccountObservation;

/// Accounts expiring within this window trigger an "expiring" notification.
const EXPIRING_WARNING_WINDOW_SECS: i64 = 3 * 24 * 60 * 60;

/// Result of one persistence pass.
#[derive(Default)]
pub(super) struct PersistReport {
    /// Accounts whose observation is stored in the source files.
    pub persisted: Vec<Arc<str>>,
    /// Accounts that could not be stored, with the reason.
    pub failed: Vec<(Arc<str>, String)>,
    pub first_error: Option<TuliproxError>,
}

impl PersistReport {
    fn fail(&mut self, names: impl IntoIterator<Item = Arc<str>>, err: TuliproxError) {
        let message = err.to_string();
        self.failed.extend(names.into_iter().map(|name| (name, message.clone())));
        self.first_error.get_or_insert(err);
    }
}

pub(super) async fn persist_provider_account_observations(app_state: &Arc<AppState>) {
    let pending = app_state.active_provider.pending_account_observations();
    if pending.is_empty() {
        return;
    }
    let report = persist_observations(app_state, &pending).await;
    for (name, err) in report.failed {
        log::warn!("Could not persist provider account {name}: {err}");
        let event = crate::model::NotificationEvent::new(
            shared::model::notification::EventId::new("provider.account.persistence_failed"),
            "Provider account update could not be saved",
            format!("Account {name} remains excluded when blocked; saving will be retried. {err}"),
        )
        .with_severity(shared::model::notification::Severity::Error)
        .with_dedup_key(format!("provider-account-persistence:{name}"));
        let client = app_state.http_clients.default.load();
        tuliprox_messaging::send_event(&app_state.app_config, &client, event).await;
    }
}

/// Persists a single observation; see [`persist_observations`].
#[cfg(test)]
pub(super) async fn persist_observation(
    app_state: &Arc<AppState>,
    observation: &ProviderAccountObservation,
) -> Result<bool, TuliproxError> {
    let mut report = persist_observations(app_state, std::slice::from_ref(observation)).await;
    match report.first_error.take() {
        Some(err) => Err(err),
        None => Ok(!report.persisted.is_empty()),
    }
}

/// Persists observations grouped by their source file, so each file is locked, backed up
/// and written once per pass and the provider lineup is rebuilt once per file.
pub(super) async fn persist_observations(
    app_state: &Arc<AppState>,
    observations: &[ProviderAccountObservation],
) -> PersistReport {
    let mut report = PersistReport::default();
    let sources = app_state.app_config.sources.load_full();
    let mut groups: Vec<(PathBuf, Option<String>, Vec<&ProviderAccountObservation>)> = Vec::new();
    for observation in observations {
        let Some(owner) = find_owner(&sources, &observation.name) else {
            app_state.active_provider.acknowledge_account_observation(observation);
            continue;
        };
        let path = match &owner.t_batch_url {
            Some(batch_url) => match get_csv_file_path(batch_url) {
                Ok(path) => path,
                Err(err) => {
                    report.fail([Arc::clone(&observation.name)], TuliproxError::ConfigInput(err.to_string()));
                    continue;
                }
            },
            None => PathBuf::from(&app_state.app_config.paths.load().sources_file_path),
        };
        match groups.iter_mut().find(|(group_path, _, _)| *group_path == path) {
            Some((_, _, group)) => group.push(observation),
            None => groups.push((path, owner.t_batch_url.clone(), vec![observation])),
        }
    }
    for (path, batch, group) in groups {
        persist_group(app_state, &path, batch.as_deref(), &group, &mut report).await;
    }
    report
}

fn find_owner<'a>(sources: &'a SourcesConfig, name: &str) -> Option<&'a ConfigInput> {
    sources
        .inputs
        .iter()
        .find(|input| {
            input.name.as_ref() == name || input.aliases.iter().flatten().any(|alias| alias.name.as_ref() == name)
        })
        .map(AsRef::as_ref)
}

struct ResolvedAccount<'a> {
    input: &'a ConfigInput,
    url: &'a str,
    username: Option<&'a str>,
    password: Option<&'a str>,
    exp_date: Option<i64>,
    disabled: bool,
}

/// Looks the account up again under the file lock; `None` when it vanished, moved or changed credentials.
fn resolve_account<'a>(
    sources: &'a SourcesConfig,
    observation: &ProviderAccountObservation,
    batch: Option<&str>,
) -> Option<ResolvedAccount<'a>> {
    let input = find_owner(sources, &observation.name)?;
    // `disabled` is the account's own flag, not the input's: a disabled input keeps recording its root as enabled.
    let slot = input.account_slots().find(|slot| *slot.name == observation.name)?;
    let account = ResolvedAccount {
        input,
        url: slot.url,
        username: slot.username,
        password: slot.password,
        exp_date: slot.exp_date,
        disabled: !slot.account_enabled,
    };
    let identity = shared::model::ProviderAccountIdentity::new(account.url, account.username, account.password);
    (input.t_batch_url.as_deref() == batch && identity == observation.identity).then_some(account)
}

async fn persist_group(
    app_state: &Arc<AppState>,
    path: &Path,
    batch: Option<&str>,
    group: &[&ProviderAccountObservation],
    report: &mut PersistReport,
) {
    let guard = app_state.app_config.file_locks.write_lock(path).await;
    let sources = app_state.app_config.sources.load_full();
    let mut patches = Vec::with_capacity(group.len());
    let mut csv_updates = Vec::new();
    let mut accepted = Vec::with_capacity(group.len());
    let auto_write = auto_write_allowed(&app_state.app_config, path, "provider account states");
    // Accounts of a panel cost money, their state always goes to the file.
    let mut file_patches = Vec::with_capacity(group.len());
    for &observation in group {
        let Some(account) = resolve_account(&sources, observation, batch) else {
            app_state.active_provider.acknowledge_account_observation(observation);
            continue;
        };
        // A renewal under this lock clears the pending entry; a stale ban must not be written back.
        if !app_state.active_provider.is_observation_pending(observation) {
            continue;
        }
        notify_account_transition(app_state, observation, account.username, account.exp_date, account.disabled);
        let state_patch = SourcesYmlPatch::SetObservedAccount {
            input_name: Arc::clone(&account.input.name),
            observation: observation.clone(),
        };
        let to_file = auto_write || account.input.panel_api.is_some();
        if to_file {
            file_patches.push(state_patch.clone());
        }
        patches.push(state_patch);
        if to_file && batch.is_some() {
            csv_updates.push(BatchAccountStateUpdate {
                identity: observation.identity,
                account_name: Arc::clone(&observation.name),
                username: account.username.map(ToString::to_string),
                password: account.password.map(ToString::to_string),
                url: Some(account.url.to_string()),
                exp_date: observation.exp_date,
                disable: observation.is_persistent_block(),
                max_connections: None,
                enable: false,
            });
        }
        accepted.push((observation, to_file));
    }
    if accepted.is_empty() {
        return;
    }
    // Runtime exclusions survive failed writes. Each CAS also checks the identity.
    if let Err(err) = apply_runtime_source_patches(&app_state.app_config, &patches) {
        report.fail(accepted.iter().map(|(observation, _)| Arc::clone(&observation.name)), err);
        return;
    }
    // `Some(matched)` for CSV; the CSV mutation already rebuilds the lineup when it changes the file.
    let (written, refreshed) = if file_patches.is_empty() {
        (Ok(None), false)
    } else if batch.is_some() {
        match csv_patch_batch_update_account_states(app_state, &guard, InputType::XtreamBatch, path, &csv_updates).await
        {
            Ok(receipt) => (Ok(Some(receipt.matched)), receipt.changed),
            Err(err) => (Err(err), false),
        }
    } else {
        (
            execute_source_yml_patches_locked(&app_state.app_config, path, &file_patches, &guard).await.map(|_| None),
            false,
        )
    };
    if !refreshed {
        app_state.active_provider.update_config(&app_state.app_config);
    }
    // Accounts that are only kept in memory are done, whatever happened to the file.
    let (to_file, runtime_only): (Vec<_>, Vec<_>) = accepted.into_iter().partition(|(_, to_file)| *to_file);
    for (observation, _) in runtime_only {
        app_state.active_provider.acknowledge_account_observation(observation);
        report.persisted.push(Arc::clone(&observation.name));
    }
    match written {
        Err(err) => report.fail(to_file.iter().map(|(observation, _)| Arc::clone(&observation.name)), err),
        Ok(matched) => {
            for (observation, _) in to_file {
                if matched.as_ref().is_some_and(|matched| !matched.contains(&observation.identity)) {
                    report.fail(
                        [Arc::clone(&observation.name)],
                        TuliproxError::ConfigInput(format!(
                            "Account {} is missing or changed in alias CSV",
                            observation.name
                        )),
                    );
                } else {
                    app_state.active_provider.acknowledge_account_observation(observation);
                    report.persisted.push(Arc::clone(&observation.name));
                }
            }
        }
    }
}

/// A value a provider reported for one account, taken over because its input asks for the sync.
#[derive(Debug, Clone)]
pub(super) struct ReportedAccountValue {
    pub name: Arc<str>,
    pub identity: shared::model::ProviderAccountIdentity,
    pub value: AccountValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AccountValue {
    MaxConnections(u16),
    /// New expiration of an account that expired and was disabled; it is enabled again.
    Renewal(i64),
}

impl AccountValue {
    const fn required_flag(self) -> ConfigInputFlags {
        match self {
            Self::MaxConnections(_) => ConfigInputFlags::SyncMaxConnections,
            Self::Renewal(_) => ConfigInputFlags::SyncExpDate,
        }
    }
}

/// An account that was disabled after it expired, so a renewal may enable it again. An account
/// disabled for another reason stays disabled, its stored expiration is still ahead or missing.
pub(super) fn is_renewable(slot: &shared::model::InputAccountSlotDto<'_>, now: i64) -> bool {
    !slot.account_enabled && !slot.manually_disabled && slot.exp_date.is_some_and(|expiry| expiry <= now)
}

/// Applies a reported value to the running provider pool and stores it in the file of the account.
///
/// Running streams keep their connection; a lower limit only holds back new ones. Without
/// permission to write the file on its own, only the running configuration changes. An account
/// that is gone, has other credentials or no longer asks for the sync is left alone.
pub(super) async fn persist_reported_value(
    app_state: &Arc<AppState>,
    reported: &ReportedAccountValue,
) -> Result<(), TuliproxError> {
    let sources = app_state.app_config.sources.load_full();
    let Some(owner) = find_owner(&sources, &reported.name) else { return Ok(()) };
    let batch = owner.t_batch_url.clone();
    let path = match &batch {
        Some(batch_url) => get_csv_file_path(batch_url).map_err(|err| TuliproxError::ConfigInput(err.to_string()))?,
        None => PathBuf::from(&app_state.app_config.paths.load().sources_file_path),
    };
    let guard = app_state.app_config.file_locks.write_lock(&path).await;
    // Looked up again under the lock, a save may have changed the account meanwhile.
    let sources = app_state.app_config.sources.load_full();
    let Some(input) = find_owner(&sources, &reported.name)
        .filter(|input| input.t_batch_url == batch && input.has_flag(reported.value.required_flag()))
    else {
        return Ok(());
    };
    let Some(slot) = input.account_slots().find(|slot| *slot.name == reported.name) else { return Ok(()) };
    if shared::model::ProviderAccountIdentity::new(slot.url, slot.username, slot.password) != reported.identity {
        return Ok(());
    }
    let (input_name, account_name) = (Arc::clone(&input.name), Arc::clone(&reported.name));
    let identity = reported.identity;
    let value_patch = match reported.value {
        AccountValue::MaxConnections(max_connections) => {
            SourcesYmlPatch::SetFetchedMaxConnections { input_name, account_name, identity, max_connections }
        }
        AccountValue::Renewal(exp_date) => {
            if !is_renewable(&slot, chrono::Utc::now().timestamp()) {
                return Ok(());
            }
            SourcesYmlPatch::SetRenewedAccount { input_name, account_name, identity, exp_date }
        }
    };
    apply_runtime_source_patches(&app_state.app_config, std::slice::from_ref(&value_patch))?;
    match reported.value {
        AccountValue::MaxConnections(limit) if limit != slot.max_connections => log::info!(
            "Provider account {}: max_connections changed from {} to {limit}",
            reported.name,
            slot.max_connections
        ),
        AccountValue::MaxConnections(_) => {}
        AccountValue::Renewal(_) => {
            // The pool still remembers the account as expired.
            app_state.active_provider.reset_account_health(&reported.name);
            log::info!("Provider account {} was renewed and is enabled again", reported.name);
        }
    }
    app_state.active_provider.update_config(&app_state.app_config);
    if !auto_write_allowed(&app_state.app_config, &path, "values of provider accounts") {
        return Ok(());
    }
    if batch.is_none() {
        execute_source_yml_patches_locked(&app_state.app_config, &path, &[value_patch], &guard).await?;
        return Ok(());
    }
    let update = BatchAccountStateUpdate {
        identity: reported.identity,
        account_name: Arc::clone(&reported.name),
        username: slot.username.map(ToString::to_string),
        password: slot.password.map(ToString::to_string),
        url: Some(slot.url.to_string()),
        exp_date: match reported.value {
            AccountValue::Renewal(exp_date) => Some(exp_date),
            AccountValue::MaxConnections(_) => None,
        },
        disable: false,
        max_connections: match reported.value {
            AccountValue::MaxConnections(limit) => Some(limit),
            AccountValue::Renewal(_) => None,
        },
        enable: matches!(reported.value, AccountValue::Renewal(_)),
    };
    let receipt =
        csv_patch_batch_update_account_states(app_state, &guard, InputType::XtreamBatch, &path, &[update]).await?;
    if receipt.matched.contains(&reported.identity) {
        Ok(())
    } else {
        Err(TuliproxError::ConfigInput(format!("Account {} is missing or changed in alias CSV", reported.name)))
    }
}

fn notify_account_transition(
    app_state: &AppState,
    observation: &ProviderAccountObservation,
    username: Option<&str>,
    previous_expiry: Option<i64>,
    was_disabled: bool,
) {
    let newly_blocked = observation.is_blocked() && !was_disabled;
    let expiry_changed = observation.exp_date.is_some() && observation.exp_date != previous_expiry;
    if !newly_blocked && !expiry_changed {
        return;
    }
    let expired = crate::model::is_input_expired(observation.exp_date);
    let expiring = observation
        .exp_date
        .is_some_and(|expiry| expiry <= chrono::Utc::now().timestamp() + EXPIRING_WARNING_WINDOW_SECS);
    if !observation.is_blocked() && !expiring {
        return;
    }
    let (state, summary) = if expired {
        (ProviderAccountState::Expired, "expired")
    } else if observation.is_persistent_block() {
        (ProviderAccountState::StatusChanged, "blocked")
    } else if observation.is_blocked() {
        (ProviderAccountState::StatusChanged, "temporarily unavailable")
    } else {
        (ProviderAccountState::Expiring, "expiring")
    };
    let recovery = if observation.is_persistent_block() {
        "; it stays excluded until it is renewed, its credentials change, or `account_disabled`/`enabled` is reset in the source file"
    } else {
        ""
    };
    app_state.event_manager.send_event(EventMessage::ProviderAccount(ProviderAccountEvent {
        state,
        username: username.unwrap_or_default().to_string(),
        provider: observation.name.to_string(),
        status: observation.status.map(|status| status.to_string()),
        expires_at: observation.exp_date,
        message: format!("Provider account {}: {summary}{recovery}", observation.name),
    }));
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::model::{Config, ConfigInput, SourcesConfig};
    use shared::model::ProxyUserStatus;

    pub(in crate::api::tasks) async fn fixture(
        batch: bool,
    ) -> Result<(tempfile::TempDir, Arc<AppState>, std::path::PathBuf), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(if batch { "aliases.csv" } else { "source.yml" });
        let content = if batch {
            "#name;username;password;url;enabled;exp_date\ncsv-root;user;pass;http://provider;1;\n"
        } else {
            "inputs:\n  - name: root\n    type: xtream\n    url: http://provider\n    username: user\n    password: pass\nsources: []\n"
        };
        tokio::fs::write(&path, content).await?;
        let app = crate::api::model::create_test_app_state(Config {
            backup_dir: Some(dir.path().join("backups").to_string_lossy().into_owned()),
            ..Config::default()
        });
        let input = ConfigInput {
            id: 1,
            name: Arc::from("root"),
            input_type: InputType::Xtream,
            enabled: true,
            url: "http://provider".to_string(),
            username: Some("user".to_string()),
            password: Some("pass".to_string()),
            t_batch_url: batch.then(|| path.to_string_lossy().into_owned()),
            ..ConfigInput::default()
        };
        app.app_config
            .sources
            .store(Arc::new(SourcesConfig { inputs: vec![Arc::new(input)], ..SourcesConfig::default() }));
        app.app_config.paths.rcu(|paths| {
            let mut next = (**paths).clone();
            next.sources_file_path = path.to_string_lossy().into_owned();
            next
        });
        app.app_config.file_locks.mark_internal_write_content(&path, content.as_bytes()).await;
        app.active_provider.update_config(&app.app_config);
        Ok((dir, app, path))
    }

    pub(in crate::api::tasks) fn enable_sync(app: &AppState) {
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            for input in &mut next.inputs {
                Arc::make_mut(input).options = Some(crate::model::ConfigInputOptions::from(
                    &shared::model::ConfigInputOptionsDto {
                        sync_max_connections: true,
                        sync_exp_date: true,
                        ..shared::model::ConfigInputOptionsDto::default()
                    },
                ));
            }
            next
        });
    }

    fn reported(name: &str, user: &str, pass: &str, max_connections: u16) -> ReportedAccountValue {
        ReportedAccountValue {
            name: Arc::from(name),
            identity: shared::model::ProviderAccountIdentity::new("http://provider", Some(user), Some(pass)),
            value: AccountValue::MaxConnections(max_connections),
        }
    }

    fn runtime_limits(app: &AppState) -> Vec<u16> {
        app.app_config.sources.load().inputs[0].account_slots().map(|slot| slot.max_connections).collect()
    }

    #[tokio::test]
    async fn a_reported_limit_is_applied_and_stored_per_account() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        with_alias(&app, &path, YAML_WITH_ALIAS).await?;
        enable_sync(&app);

        persist_reported_value(&app, &reported("root", "user", "pass", 3)).await?;
        persist_reported_value(&app, &reported("alias", "user2", "pass2", 5)).await?;
        assert_eq!(runtime_limits(&app), vec![3, 5]);

        persist_reported_value(&app, &reported("root", "user", "pass", 2)).await?;
        assert_eq!(runtime_limits(&app), vec![2, 5], "a lower limit is taken over too");
        let dto: shared::model::SourcesConfigDto = serde_saphyr::from_str(&tokio::fs::read_to_string(&path).await?)?;
        assert_eq!(dto.inputs[0].max_connections, 2);
        assert_eq!(dto.inputs[0].aliases.as_ref().map(|aliases| aliases[0].max_connections), Some(5));
        Ok(())
    }

    #[tokio::test]
    async fn a_reported_limit_is_stored_in_the_alias_csv() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(true).await?;
        with_alias(&app, &path, CSV_WITH_ALIAS).await?;
        enable_sync(&app);

        persist_reported_value(&app, &reported("alias", "user2", "pass2", 4)).await?;
        persist_reported_value(&app, &reported("root", "user", "pass", 2)).await?;

        assert_eq!(runtime_limits(&app), vec![2, 4]);
        let (_, aliases) =
            crate::repository::csv_read_inputs(InputType::XtreamBatch, path.to_string_lossy().as_ref()).await?;
        assert_eq!(aliases.iter().map(|alias| alias.max_connections).collect::<Vec<_>>(), vec![2, 4]);
        assert!(aliases.iter().all(|alias| alias.enabled), "only the limit changes");
        Ok(())
    }

    fn edit_accounts(app: &AppState, edit: impl Fn(&mut ConfigInput)) {
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            next.inputs.iter_mut().for_each(|input| edit(Arc::make_mut(input)));
            next
        });
        app.active_provider.update_config(&app.app_config);
    }

    fn renewal(name: &str, user: &str, pass: &str) -> ReportedAccountValue {
        ReportedAccountValue { value: AccountValue::Renewal(RENEWED), ..reported(name, user, pass, 0) }
    }

    fn account_states(app: &AppState) -> Vec<(bool, Option<i64>)> {
        let sources = app.app_config.sources.load();
        sources.inputs[0].account_slots().map(|slot| (slot.account_enabled, slot.exp_date)).collect()
    }

    /// 2100-01-01 00:00:00 UTC
    const RENEWED: i64 = 4_102_444_800;

    fn expire_and_disable(input: &mut ConfigInput) {
        input.account_disabled = true;
        input.exp_date = Some(50);
        for alias in input.aliases.iter_mut().flatten() {
            alias.enabled = false;
            alias.exp_date = Some(50);
        }
    }

    #[tokio::test]
    async fn a_renewal_enables_the_root_and_an_alias_again() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        let expired_root = "    password: pass\n    exp_date: 50\n    account_disabled: true\n";
        let expired_alias = "        password: pass2\n        exp_date: 50\n        enabled: false\n";
        let content = YAML_WITH_ALIAS
            .replace("    password: pass\n", expired_root)
            .replace("        password: pass2\n", expired_alias);
        with_alias(&app, &path, &content).await?;
        enable_sync(&app);
        edit_accounts(&app, expire_and_disable);

        persist_reported_value(&app, &renewal("alias", "user2", "pass2")).await?;
        assert_eq!(account_states(&app), vec![(false, Some(50)), (true, Some(RENEWED))]);
        persist_reported_value(&app, &renewal("root", "user", "pass")).await?;
        assert_eq!(account_states(&app), vec![(true, Some(RENEWED)), (true, Some(RENEWED))]);

        let dto: shared::model::SourcesConfigDto = serde_saphyr::from_str(&tokio::fs::read_to_string(&path).await?)?;
        assert!(!dto.inputs[0].account_disabled);
        assert_eq!(dto.inputs[0].exp_date, Some(RENEWED));
        let alias = &dto.inputs[0].aliases.as_ref().ok_or("aliases")?[0];
        assert!(alias.enabled);
        assert_eq!(alias.exp_date, Some(RENEWED));
        Ok(())
    }

    #[tokio::test]
    async fn a_renewal_enables_the_row_of_the_alias_csv() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(true).await?;
        let content = CSV_WITH_ALIAS
            .replace("alias;user2;pass2;http://provider;1;", "alias;user2;pass2;http://provider;0;1970-01-01 00:00:50");
        with_alias(&app, &path, &content).await?;
        enable_sync(&app);
        edit_accounts(&app, expire_and_disable);

        persist_reported_value(&app, &renewal("alias", "user2", "pass2")).await?;

        let (_, aliases) =
            crate::repository::csv_read_inputs(InputType::XtreamBatch, path.to_string_lossy().as_ref()).await?;
        let alias = aliases.iter().find(|alias| *alias.name == *"alias").ok_or("alias row")?;
        assert!(alias.enabled);
        assert_eq!(alias.exp_date, Some(RENEWED));
        Ok(())
    }

    #[tokio::test]
    async fn a_renewal_leaves_other_disabled_accounts_alone() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        with_alias(&app, &path, YAML_WITH_ALIAS).await?;
        enable_sync(&app);
        let before = tokio::fs::read_to_string(&path).await?;
        for (exp_date, reason) in
            [(Some(RENEWED - 1), None), (None, None), (Some(50), Some(shared::model::AccountDisableReason::Manual))]
        {
            edit_accounts(&app, |input| {
                for alias in input.aliases.iter_mut().flatten() {
                    alias.enabled = false;
                    alias.exp_date = exp_date;
                    alias.account_disabled_reason = reason;
                }
            });
            persist_reported_value(&app, &renewal("alias", "user2", "pass2")).await?;
            assert_eq!(account_states(&app)[1], (false, exp_date));
        }
        assert_eq!(tokio::fs::read_to_string(&path).await?, before);
        Ok(())
    }

    #[tokio::test]
    async fn a_reported_limit_needs_the_option_and_the_same_credentials() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        let before = (runtime_limits(&app), tokio::fs::read_to_string(&path).await?);

        persist_reported_value(&app, &reported("root", "user", "pass", 7)).await?;
        assert_eq!((runtime_limits(&app), tokio::fs::read_to_string(&path).await?), before, "option is off");

        enable_sync(&app);
        persist_reported_value(&app, &reported("root", "user", "old", 7)).await?;
        persist_reported_value(&app, &reported("gone", "user", "pass", 7)).await?;
        assert_eq!((runtime_limits(&app), tokio::fs::read_to_string(&path).await?), before);
        Ok(())
    }

    #[tokio::test]
    async fn a_reported_limit_stays_out_of_the_file_without_auto_write() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        enable_sync(&app);
        app.app_config.config.rcu(|config| {
            let mut next = (**config).clone();
            next.config_auto_write_disabled = true;
            next
        });
        let before = tokio::fs::read_to_string(&path).await?;

        persist_reported_value(&app, &reported("root", "user", "pass", 6)).await?;

        assert_eq!(runtime_limits(&app), vec![6]);
        assert_eq!(tokio::fs::read_to_string(&path).await?, before);
        Ok(())
    }

    fn banned() -> ProviderAccountObservation {
        ProviderAccountObservation {
            name: Arc::from("root"),
            identity: shared::model::ProviderAccountIdentity::new("http://provider", Some("user"), Some("pass")),
            status: Some(ProxyUserStatus::Banned),
            exp_date: None,
        }
    }

    const CSV_WITH_ALIAS: &str = "#name;username;password;url;enabled;exp_date\n\
csv-root;user;pass;http://provider;1;\n\
alias;user2;pass2;http://provider;1;\n";

    const YAML_WITH_ALIAS: &str = "inputs:\n  - name: root\n    type: xtream\n    url: http://provider\n    username: user\n    password: pass\n    aliases:\n      - name: alias\n        url: http://provider\n        username: user2\n        password: pass2\nsources: []\n";

    /// Writes `content` as the synchronized file state and adds the matching runtime alias.
    async fn with_alias(app: &Arc<AppState>, path: &Path, content: &str) -> Result<(), Box<dyn std::error::Error>> {
        tokio::fs::write(path, content).await?;
        app.app_config.file_locks.mark_internal_write_content(path, content.as_bytes()).await;
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            if let Some(input) = next.inputs.first_mut() {
                Arc::make_mut(input).aliases = Some(vec![crate::model::ConfigInputAlias {
                    id: 2,
                    name: Arc::from("alias"),
                    url: "http://provider".to_string(),
                    username: Some("user2".to_string()),
                    password: Some("pass2".to_string()),
                    priority: 0,
                    max_connections: 0,
                    exp_date: None,
                    enabled: true,
                    stalker: None,
                    account_disabled_reason: None,
                }]);
            }
            next
        });
        app.active_provider.update_config(&app.app_config);
        Ok(())
    }

    fn banned_alias() -> ProviderAccountObservation {
        ProviderAccountObservation {
            name: Arc::from("alias"),
            identity: shared::model::ProviderAccountIdentity::new("http://provider", Some("user2"), Some("pass2")),
            status: Some(ProxyUserStatus::Banned),
            exp_date: None,
        }
    }

    /// Whether every account in the source file is stored as usable, as a restart would load it.
    async fn stored_accounts_enabled(path: &Path, batch: bool) -> Result<bool, Box<dyn std::error::Error>> {
        if batch {
            let (_, aliases) =
                crate::repository::csv_read_inputs(InputType::XtreamBatch, path.to_string_lossy().as_ref()).await?;
            Ok(aliases.iter().all(|alias| alias.enabled))
        } else {
            let dto: shared::model::SourcesConfigDto = serde_saphyr::from_str(&tokio::fs::read_to_string(path).await?)?;
            Ok(dto
                .inputs
                .iter()
                .all(|input| !input.account_disabled && input.aliases.iter().flatten().all(|alias| alias.enabled)))
        }
    }

    fn runtime_alias_enabled(app: &AppState) -> bool {
        app.app_config.sources.load().inputs[0].aliases.iter().flatten().any(|alias| alias.enabled)
    }

    /// Panel renewal through the production entry point for the given file type.
    async fn renew(
        app: &Arc<AppState>,
        path: &Path,
        batch: bool,
        account: &str,
        credentials: (&str, &str),
    ) -> Result<(), TuliproxError> {
        if batch {
            let guard = app.app_config.file_locks.write_lock(path).await;
            crate::api::internal_csv::csv_patch_batch_update_exp_date(
                app,
                &guard,
                InputType::XtreamBatch,
                path,
                &Arc::from(account),
                credentials.0,
                credentials.1,
                2_000_000_000,
            )
            .await
        } else {
            crate::api::source_yml_patch::execute_account_source_patches(
                app,
                path,
                &[SourcesYmlPatch::UpdatePanelAccountExpiry {
                    input_name: Arc::from("root"),
                    account_name: Arc::from(account),
                    exp_date: 2_000_000_000,
                }],
            )
            .await
            .map(|_| ())
        }
    }

    fn disable_auto_write(app: &AppState) {
        let mut config = (**app.app_config.config.load()).clone();
        config.config_auto_write_disabled = true;
        app.app_config.config.store(Arc::new(config));
    }

    #[tokio::test]
    async fn disabled_auto_write_saves_account_states_only_for_panel_inputs() -> Result<(), Box<dyn std::error::Error>>
    {
        for (batch, panel) in [(false, false), (false, true), (true, false), (true, true)] {
            let (_dir, app, path) = fixture(batch).await?;
            disable_auto_write(&app);
            app.app_config.sources.rcu(|sources| {
                let mut next = (**sources).clone();
                if let Some(input) = next.inputs.first_mut() {
                    Arc::make_mut(input).panel_api =
                        panel.then(|| crate::model::PanelApiConfig::from(&shared::model::PanelApiConfigDto::default()));
                }
                next
            });
            let original = tokio::fs::read_to_string(&path).await?;

            let observation = banned();
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
            assert!(persist_observation(&app, &observation).await?, "batch={batch} panel={panel}");

            assert!(app.app_config.sources.load().inputs[0].account_disabled, "batch={batch} panel={panel}");
            let unchanged = tokio::fs::read_to_string(&path).await? == original;
            assert_eq!(unchanged, !panel, "batch={batch} panel={panel}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_panel_save_does_not_keep_runtime_only_accounts_pending() -> Result<(), Box<dyn std::error::Error>>
    {
        let (_dir, app, path) = fixture(false).await?;
        disable_auto_write(&app);
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            let mut other = (*next.inputs[0]).clone();
            other.id = 2;
            other.name = Arc::from("other");
            other.username = Some("user2".to_string());
            other.password = Some("pass2".to_string());
            Arc::make_mut(&mut next.inputs[0]).panel_api =
                Some(crate::model::PanelApiConfig::from(&shared::model::PanelApiConfigDto::default()));
            next.inputs.push(Arc::new(other));
            next
        });
        app.active_provider.update_config(&app.app_config);
        tokio::fs::write(&path, "inputs: [").await?;

        let other = ProviderAccountObservation { name: Arc::from("other"), ..banned_alias() };
        let observations = [banned(), other];
        for observation in &observations {
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
        }
        let report = persist_observations(&app, &observations).await;

        assert_eq!(report.failed.iter().map(|(name, _)| name.to_string()).collect::<Vec<_>>(), ["root"]);
        assert!(app.active_provider.is_observation_pending(&observations[0]));
        assert!(!app.active_provider.is_observation_pending(&observations[1]));
        assert!(app.app_config.sources.load().inputs.iter().all(|input| input.account_disabled));
        Ok(())
    }

    #[tokio::test]
    async fn disabled_auto_write_still_saves_accounts_bought_or_renewed_at_the_panel(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for batch in [false, true] {
            let (_dir, app, path) = fixture(batch).await?;
            disable_auto_write(&app);

            if batch {
                let guard = app.app_config.file_locks.write_lock(&path).await;
                crate::api::internal_csv::csv_patch_batch_append(
                    &app,
                    &guard,
                    &path,
                    InputType::XtreamBatch,
                    "added",
                    "http://provider",
                    "user3",
                    "pass3",
                    None,
                )
                .await?;
            } else {
                crate::api::source_yml_patch::execute_account_source_patches(
                    &app,
                    &path,
                    &[SourcesYmlPatch::AddAlias {
                        input_name: Arc::from("root"),
                        alias_name: Arc::from("added"),
                        base_url: "http://provider".to_string(),
                        username: "user3".to_string(),
                        password: "pass3".to_string(),
                        exp_date: None,
                    }],
                )
                .await?;
            }
            let content = tokio::fs::read_to_string(&path).await?;
            assert!(content.contains("user3") && content.contains("pass3"), "batch={batch}: {content}");
            let renewed_date = |content: &str| content.contains("2000000000") || content.contains("2033-05-18");
            assert!(!renewed_date(&content), "batch={batch}: {content}");

            renew(&app, &path, batch, "added", ("user3", "pass3")).await?;
            let content = tokio::fs::read_to_string(&path).await?;
            assert!(renewed_date(&content), "batch={batch}: {content}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn queued_ban_does_not_override_same_credential_renewal() -> Result<(), Box<dyn std::error::Error>> {
        for batch in [false, true] {
            let (_dir, app, path) = fixture(batch).await?;
            let observation = banned();
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
            // Hold the file lock while both futures enqueue on the fair RwLock so renewal
            // deterministically takes the lock first and the queued ban waits behind it.
            let blocker = app.app_config.file_locks.write_lock(&path).await;
            let mut renewal = Box::pin(renew(&app, &path, batch, "root", ("user", "pass")));
            assert!(futures::poll!(&mut renewal).is_pending());
            let mut waiting = Box::pin(persist_observation(&app, &observation));
            assert!(futures::poll!(&mut waiting).is_pending());
            drop(blocker);
            assert!(futures::poll!(&mut waiting).is_pending());
            renewal.await?;
            assert!(!waiting.await?, "stale ban was persisted (batch={batch})");
            assert!(!app.app_config.sources.load().inputs[0].account_disabled);
            assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
            assert!(stored_accounts_enabled(&path, batch).await?, "batch={batch}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn renewal_lifts_persisted_root_ban() -> Result<(), Box<dyn std::error::Error>> {
        for batch in [false, true] {
            let (_dir, app, path) = fixture(batch).await?;
            let observation = banned();
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
            assert!(persist_observation(&app, &observation).await?);
            assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_none());
            let account = if batch { "csv-root" } else { "root" };
            renew(&app, &path, batch, account, ("user", "pass")).await?;
            assert!(!app.app_config.sources.load().inputs[0].account_disabled, "batch={batch}");
            assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some(), "batch={batch}");
            assert!(stored_accounts_enabled(&path, batch).await?, "batch={batch}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn renewal_lifts_persisted_alias_ban() -> Result<(), Box<dyn std::error::Error>> {
        for batch in [false, true] {
            let (_dir, app, path) = fixture(batch).await?;
            with_alias(&app, &path, if batch { CSV_WITH_ALIAS } else { YAML_WITH_ALIAS }).await?;
            let observation = banned_alias();
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
            assert!(persist_observation(&app, &observation).await?);
            assert!(!runtime_alias_enabled(&app));
            renew(&app, &path, batch, "alias", ("user2", "pass2")).await?;
            assert!(runtime_alias_enabled(&app), "batch={batch}");
            assert!(!app.active_provider.is_observation_pending(&observation));
            // The file reflects the renewal too, so a restart keeps the alias available.
            assert!(stored_accounts_enabled(&path, batch).await?, "batch={batch}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn csv_renewal_keeps_manually_disabled_alias() -> Result<(), Box<dyn std::error::Error>> {
        use shared::model::AccountDisableReason;
        let (_dir, app, path) = fixture(true).await?;
        let content = "#name;username;password;url;enabled;exp_date;account_disabled_reason\n\
csv-root;user;pass;http://provider;1;;\n\
alias;user2;pass2;http://provider;0;;manual\n";
        tokio::fs::write(&path, content).await?;
        app.app_config.file_locks.mark_internal_write_content(&path, content.as_bytes()).await;
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            if let Some(input) = next.inputs.first_mut() {
                Arc::make_mut(input).aliases = Some(vec![crate::model::ConfigInputAlias {
                    id: 2,
                    name: Arc::from("alias"),
                    url: "http://provider".to_string(),
                    username: Some("user2".to_string()),
                    password: Some("pass2".to_string()),
                    priority: 0,
                    max_connections: 0,
                    exp_date: None,
                    enabled: false,
                    account_disabled_reason: Some(AccountDisableReason::Manual),
                    stalker: None,
                }]);
            }
            next
        });
        app.active_provider.update_config(&app.app_config);

        renew(&app, &path, true, "alias", ("user2", "pass2")).await?;

        let (_, aliases) =
            crate::repository::csv_read_inputs(InputType::XtreamBatch, path.to_string_lossy().as_ref()).await?;
        let alias = aliases.iter().find(|alias| alias.name.as_ref() == "alias").ok_or("stored alias")?;
        assert!(!alias.enabled);
        assert_eq!(alias.account_disabled_reason, Some(AccountDisableReason::Manual));
        assert_eq!(alias.exp_date, Some(2_000_000_000));
        let runtime = app.app_config.sources.load();
        let runtime_alias = runtime.inputs[0]
            .aliases
            .iter()
            .flatten()
            .find(|alias| alias.name.as_ref() == "alias")
            .ok_or("runtime alias")?;
        assert!(!runtime_alias.enabled);
        assert_eq!(runtime_alias.account_disabled_reason, Some(AccountDisableReason::Manual));
        Ok(())
    }

    #[tokio::test]
    async fn login_response_keeps_identity_from_before_the_request() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, _path) = fixture(false).await?;
        let input = app.app_config.sources.load().inputs[0].clone();
        let source = crate::model::InputSource::for_input(input.as_ref(), None)?;
        let (name, identity) =
            crate::iptv::xtream::login_account_identity(&app.app_config, &source, "user").ok_or("no account")?;
        // The provider URL changes while the login request is in flight.
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            if let Some(input) = next.inputs.first_mut() {
                Arc::make_mut(input).url = "http://new-provider".to_string();
            }
            next
        });
        app.active_provider.update_config(&app.app_config);
        let stale =
            ProviderAccountObservation { name, identity, status: Some(ProxyUserStatus::Banned), exp_date: None };
        assert!(app.active_provider.observe_account(stale).is_none());
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn pending_status_is_excluded_at_runtime_but_not_persisted() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        let pending = ProviderAccountObservation { status: Some(ProxyUserStatus::Pending), ..banned() };
        let queued = app.active_provider.observe_account(pending).ok_or("observation not queued")?;
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_none());
        persist_observation(&app, &queued).await?;
        assert!(!tokio::fs::read_to_string(&path).await?.contains("account_disabled"));
        assert!(!app.app_config.sources.load().inputs[0].account_disabled);
        app.active_provider
            .observe_account(ProviderAccountObservation { status: Some(ProxyUserStatus::Active), ..banned() });
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn observations_for_one_csv_are_written_once() -> Result<(), Box<dyn std::error::Error>> {
        let (dir, app, path) = fixture(true).await?;
        with_alias(&app, &path, CSV_WITH_ALIAS).await?;
        let observations = [banned(), banned_alias()];
        for observation in &observations {
            app.active_provider.observe_account(observation.clone()).ok_or("observation not queued")?;
        }
        let report = persist_observations(&app, &observations).await;
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert_eq!(report.persisted.len(), 2);
        assert_eq!(std::fs::read_dir(dir.path().join("backups"))?.count(), 1);
        let (_, aliases) =
            crate::repository::csv_read_inputs(InputType::XtreamBatch, path.to_string_lossy().as_ref()).await?;
        assert!(aliases.iter().all(|alias| !alias.enabled));
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_none());
        assert!(app.active_provider.pending_account_observations().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn incomplete_response_persists_ban_before_restart() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        app.active_provider.observe_account(banned());
        app.active_provider.observe_account(ProviderAccountObservation {
            status: None,
            exp_date: Some(i64::MAX),
            ..banned()
        });
        persist_provider_account_observations(&app).await;
        let dto: shared::model::SourcesConfigDto = serde_saphyr::from_str(&tokio::fs::read_to_string(&path).await?)?;
        assert!(dto.inputs[0].account_disabled);
        let config = ConfigInput::from(&dto.inputs[0]);
        app.app_config
            .sources
            .store(Arc::new(SourcesConfig { inputs: vec![Arc::new(config)], ..SourcesConfig::default() }));
        let restarted = crate::api::model::ActiveProviderManager::new(&app.app_config, &app.event_manager);
        assert!(restarted.get_next_provider(&Arc::from("root")).is_none());
        assert!(app.active_provider.pending_account_observations().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn failed_ban_write_survives_noop_csv_sort_and_explicit_renewal() -> Result<(), Box<dyn std::error::Error>> {
        let (dir, app, path) = fixture(true).await?;
        let blocked = dir.path().join("blocked");
        tokio::fs::write(&blocked, "not a directory").await?;
        app.app_config.config.rcu(|config| {
            let mut next = (**config).clone();
            next.backup_dir = Some(blocked.to_string_lossy().into_owned());
            next
        });
        let observation = banned();
        app.active_provider.observe_account(observation.clone());
        assert!(persist_observation(&app, &observation).await.is_err());
        app.app_config.config.rcu(|config| {
            let mut next = (**config).clone();
            next.backup_dir = Some(dir.path().join("backups").to_string_lossy().into_owned());
            next
        });
        let guard = app.app_config.file_locks.write_lock(&path).await;
        assert!(
            !crate::api::internal_csv::csv_patch_batch_sort_by_exp_date(
                &app,
                &guard,
                InputType::XtreamBatch,
                &path,
                crate::repository::AliasExpDateSortOrder::NewestFirst
            )
            .await?
        );
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_none());
        assert_eq!(app.active_provider.pending_account_observations().len(), 1);
        crate::api::internal_csv::csv_patch_batch_update_exp_date(
            &app,
            &guard,
            InputType::XtreamBatch,
            &path,
            &Arc::from("root"),
            "user",
            "pass",
            2_000_000_000,
        )
        .await?;
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
        assert!(app.active_provider.pending_account_observations().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn queued_ban_does_not_disable_renewed_credentials() -> Result<(), Box<dyn std::error::Error>> {
        for batch in [false, true] {
            let (_dir, app, path) = fixture(batch).await?;
            let observation = banned();
            app.active_provider.observe_account(observation.clone());
            let guard = app.app_config.file_locks.write_lock(&path).await;
            let mut waiting = Box::pin(persist_observation(&app, &observation));
            assert!(futures::poll!(&mut waiting).is_pending());
            if batch {
                crate::api::internal_csv::csv_patch_batch_update_credentials(
                    &app,
                    &guard,
                    InputType::XtreamBatch,
                    &path,
                    &Arc::from("root"),
                    "user",
                    "pass",
                    "user",
                    "renewed",
                    Some(2_000_000_000),
                )
                .await?;
            } else {
                execute_source_yml_patches_locked(
                    &app.app_config,
                    &path,
                    &[SourcesYmlPatch::UpdateRootCredentials {
                        input_name: Arc::from("root"),
                        username: "user".to_string(),
                        password: "renewed".to_string(),
                        exp_date: Some(2_000_000_000),
                    }],
                    &guard,
                )
                .await?;
                app.active_provider.update_config(&app.app_config);
            }
            drop(guard);
            assert!(!waiting.await?);
            let sources = app.app_config.sources.load();
            assert_eq!(sources.inputs[0].password.as_deref(), Some("renewed"));
            assert!(!sources.inputs[0].account_disabled);
            assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetched_renewal_unblocks_root_expired_at_load() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, _path) = fixture(false).await?;
        app.app_config.sources.rcu(|sources| {
            let mut next = (**sources).clone();
            if let Some(input) = next.inputs.first_mut() {
                Arc::make_mut(input).exp_date = Some(1);
            }
            next
        });
        app.active_provider.update_config(&app.app_config);
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_none());
        let renewed = ProviderAccountObservation { status: None, exp_date: Some(i64::MAX), ..banned() };
        let queued = app.active_provider.observe_account(renewed).ok_or("observation not queued")?;
        assert!(persist_observation(&app, &queued).await?);
        let sources = app.app_config.sources.load();
        assert_eq!(sources.inputs[0].exp_date, Some(i64::MAX));
        assert!(!sources.inputs[0].account_disabled);
        assert!(app.active_provider.get_next_provider(&Arc::from("root")).is_some());
        Ok(())
    }

    #[tokio::test]
    async fn external_yaml_edit_is_not_marked_as_internal() -> Result<(), Box<dyn std::error::Error>> {
        let (_dir, app, path) = fixture(false).await?;
        let external = tokio::fs::read_to_string(&path)
            .await?
            .replace("    password: pass", "    password: pass\n    persist: external");
        tokio::fs::write(&path, external).await?;
        execute_source_yml_patches_locked(
            &app.app_config,
            &path,
            &[SourcesYmlPatch::SetAccountDisabled { input_name: Arc::from("root"), account_name: Arc::from("root") }],
            &app.app_config.file_locks.write_lock(&path).await,
        )
        .await?;
        assert!(tokio::fs::read_to_string(&path).await?.contains("persist: external"));
        assert!(!app.app_config.file_locks.is_internal_write_revision(&path).await);
        Ok(())
    }
}
