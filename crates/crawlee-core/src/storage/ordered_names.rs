//! Names that come from a creation order, and the record of who owns them (`claimOrderedName` and
//! its helpers, internal in Crawlee for JS).
//!
//! Crawlers, and components created without an id, name their storages and records by creation
//! order. A restarted program that creates them in a different order, e.g. because it skips a
//! crawler that has already finished, would have them open each other's. So each such name is
//! recorded with a description of its owner in the `CRAWLEE_PERSISTENCE_OWNERS` record of the
//! default key-value store, and a mismatch is an error.

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use indexmap::IndexMap;
use parking_lot::Mutex;

use crate::errors::{StorageError, StorageResult};
use crate::services::Services;
use crate::storage::backend::StorageIdentifier;
use crate::transaction::with_direct_storage_access;

/// The record of the owners, by name.
pub const OWNERS_KEY: &str = "CRAWLEE_PERSISTENCE_OWNERS";

const ID_HINT: &str = "Give each crawler, and each component you create yourself, a unique `id` option.";

/// The recorded owner of each name, in the order they were claimed.
pub type RecordedOwners = IndexMap<String, String>;

type Describe = dyn Fn() -> String + Send + Sync;

/// The names claimed in this process. A recorded name that is missing here was claimed before a
/// restart.
static CLAIMED_NAMES: Mutex<Option<HashSet<String>>> = Mutex::new(None);
/// What claims ordered names in this process, until it is dropped.
static LIVE_OWNERS: Mutex<Vec<Weak<Describe>>> = Mutex::new(Vec::new());
/// The warnings logged so far (`warningOnce`).
static WARNED: Mutex<Option<HashSet<String>>> = Mutex::new(None);
/// Serializes the claims, so that claims made at once don't drop each other's entries.
static CLAIMS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Something that claims ordered names, under the description it is recorded with
/// (`registerOrderedOwner`). It counts as alive until the last clone is dropped, so that a twin of
/// it is recognized before it has claimed anything: whatever claims the names holds on to it, and
/// the description must not hold on to that in turn.
#[derive(Clone)]
pub struct OrderedOwner(Arc<Describe>);

impl OrderedOwner {
    pub fn new(describe: impl Fn() -> String + Send + Sync + 'static) -> Self {
        let describe: Arc<Describe> = Arc::new(describe);
        let mut owners = LIVE_OWNERS.lock();
        owners.retain(|owner| owner.strong_count() > 0);
        owners.push(Arc::downgrade(&describe));
        OrderedOwner(describe)
    }

    /// The description, as it is now: the routes of a crawler, say, may be added later.
    pub fn describe(&self) -> String {
        (self.0)()
    }
}

impl std::fmt::Debug for OrderedOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("OrderedOwner").field(&self.describe()).finish()
    }
}

/// Whether more than one live owner has this description.
fn has_live_twin(owner: &str) -> bool {
    // Described without the lock, as a description runs the code of its owner.
    let owners: Vec<Arc<Describe>> = LIVE_OWNERS.lock().iter().filter_map(Weak::upgrade).collect();
    owners.iter().filter(|describe| describe() == owner).nth(1).is_some()
}

/// Records `owner` for a storage or record name that comes from a creation order, and returns the
/// name. `name` picks it from the names recorded so far. Warns if `owner` holds another name too,
/// as the two cannot be told apart then.
///
/// Fails if the name is recorded for another owner, or if it is new while `owner` is recorded for a
/// name nothing in this process has claimed and nothing else alive in this process could claim under
/// the same description.
pub async fn claim_ordered_name(
    services: &Services,
    owner: &str,
    name: impl FnOnce(&RecordedOwners) -> String,
) -> StorageResult<String> {
    let store = services.open_key_value_store(&StorageIdentifier::Default).await?;
    let _claiming = CLAIMS.lock().await;
    // Outside any transaction: a rolled back entry would let another owner take the name after a
    // restart.
    with_direct_storage_access(async {
        let mut owners: RecordedOwners = store.get_value(OWNERS_KEY).await?.unwrap_or_default();
        let name = name(&owners);
        let recorded = owners.get(&name);
        let lookalikes: Vec<&String> =
            owners.iter().filter(|(key, value)| **key != name && *value == owner).map(|(key, _)| key).collect();

        let conflict = match recorded {
            Some(recorded) if recorded == owner => None,
            Some(recorded) => Some(format!("'{name}' belongs to the {recorded}, not to this {owner}")),
            // Without a live twin, an unclaimed name of the same owner means its creation order
            // changed. With one, the twin may simply not have claimed it yet: they cannot be told
            // apart, which the warning below covers.
            None => {
                let previous = {
                    let claimed = CLAIMED_NAMES.lock();
                    let is_claimed = |key: &str| claimed.as_ref().is_some_and(|claimed| claimed.contains(key));
                    lookalikes.iter().find(|key| !is_claimed(key)).copied()
                };
                previous
                    .filter(|_| !has_live_twin(owner))
                    .map(|previous| format!("this {owner} would use a new '{name}' instead of its own '{previous}'"))
            }
        };
        if let Some(conflict) = conflict {
            return Err(StorageError::InvalidArgument(format!(
                "Crawlee names some storages and records by creation order, and the creation order, or the class or \
                 routes of a crawler without an id, changed since they were created, e.g. after a restart: {conflict}. \
                 {ID_HINT} On storage left by a previous run, a newly given `id` starts from scratch. To drop the \
                 recorded owners and start over, delete the `{OWNERS_KEY}` record from the default key-value store."
            )));
        }

        if !lookalikes.is_empty() {
            // Once per crawler rather than per record: every owner a crawler has reads
            // `<record> of <crawler>`.
            let owner = owner.split_once(" of ").map_or(owner, |(_, crawler)| crawler);
            if WARNED.lock().get_or_insert_default().insert(owner.to_owned()) {
                tracing::warn!(
                    "There is more than one {owner}, and Crawlee names their storages and records by creation order, \
                     so it cannot tell them apart if a restart creates them in a different order. {ID_HINT}"
                );
            }
        }

        CLAIMED_NAMES.lock().get_or_insert_default().insert(name.clone());
        if recorded.is_none() {
            owners.insert(name.clone(), owner.to_owned());
            store.set_value(OWNERS_KEY, &owners).await?;
        }
        Ok(name)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn claim(services: &Services, owner: &str, name: &str) -> Result<String, String> {
        claim_ordered_name(services, owner, |_| name.to_owned()).await.map_err(|err| err.to_string())
    }

    /// Forgets the names claimed in this process, which makes what follows a restart.
    fn restart(names: &[&str]) {
        CLAIMED_NAMES.lock().get_or_insert_default().retain(|name| !names.contains(&name.as_str()));
    }

    #[tokio::test]
    async fn refuses_a_name_recorded_for_another_owner() {
        let services = Services::in_memory();
        claim(&services, "listing", "other-owner-0").await.unwrap();
        restart(&["other-owner-0"]);
        let err = claim(&services, "detail", "other-owner-0").await.unwrap_err();
        assert!(err.contains("'other-owner-0' belongs to the listing, not to this detail. Give each"), "{err}");
        claim(&services, "listing", "other-owner-0").await.unwrap();
    }

    #[tokio::test]
    async fn refuses_a_new_name_while_the_old_one_is_unclaimed() {
        let services = Services::in_memory();
        claim(&services, "moved listing", "moved-0").await.unwrap();
        restart(&["moved-0"]);
        let err = claim(&services, "moved listing", "moved-1").await.unwrap_err();
        assert!(err.contains("this moved listing would use a new 'moved-1' instead of its own 'moved-0'"), "{err}");

        // One live owner is the claimer itself; with two, the other may not have claimed it yet.
        let _claimer = OrderedOwner::new(|| "moved listing".to_owned());
        claim(&services, "moved listing", "moved-1").await.unwrap_err();
        let twin = OrderedOwner::new(|| "moved listing".to_owned());
        drop(twin.clone());
        claim(&services, "moved listing", "moved-1").await.unwrap();
        drop(twin);
        assert!(!has_live_twin("moved listing"));
    }

    /// A name claimed in this process is not one of before a restart.
    #[tokio::test]
    async fn owners_with_the_same_description_get_names_of_their_own() {
        let services = Services::in_memory();
        claim(&services, "state of lookalike", "lookalike-0").await.unwrap();
        assert!(!WARNED.lock().get_or_insert_default().contains("lookalike"));
        claim(&services, "state of lookalike", "lookalike-1").await.unwrap();
        assert!(WARNED.lock().get_or_insert_default().contains("lookalike"), "warned about");

        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let owners: RecordedOwners = store.get_value(OWNERS_KEY).await.unwrap().unwrap();
        assert_eq!(owners.keys().collect::<Vec<_>>(), ["lookalike-0", "lookalike-1"]);
    }

    /// The claims made at once all end up in the record, also when a transaction is rolled back.
    #[tokio::test]
    async fn claims_are_serialized_and_outlive_a_rolled_back_transaction() {
        use crate::transaction::{StorageTransactionOptions, with_storage_transaction};

        let services = Services::in_memory();
        let in_transaction = services.clone();
        with_storage_transaction::<(), _, _>(
            |_| async move {
                let names: Vec<String> = (0..10).map(|n| format!("at-once-{n}")).collect();
                let claims = names.iter().map(|name| claim(&in_transaction, name, name));
                futures::future::join_all(claims).await;
                anyhow::bail!("rolled back")
            },
            StorageTransactionOptions::default(),
        )
        .await
        .unwrap_err();
        let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        assert_eq!(store.get_value::<RecordedOwners>(OWNERS_KEY).await.unwrap().unwrap().len(), 10);
    }
}
